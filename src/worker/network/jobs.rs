// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use std::{collections::HashMap, sync::Arc};
use tokio::sync::Semaphore;

use futures_util::{
    future::BoxFuture,
    stream::{self, BoxStream, SelectAll},
    FutureExt, StreamExt,
};
use serde_json::{Map, Value};

use super::wire::{job_response, job_update, JobStatus};
use crate::worker::{JobEvent, JobEventKind, JobEvents, WorkerBus, WorkerError};

const MAX_IN_FLIGHT: usize = 64;

// The wire identifier belongs to the requester. Different workers and requesters
// may use the same identifier; none of them may cancel another tuple's job.
#[derive(Clone, Eq, Hash, PartialEq)]
pub(super) struct Address {
    pub source: String,
    pub target: String,
    pub job_id: String,
}

impl Address {
    fn response(&self, status: JobStatus, body: Option<Map<String, Value>>) -> Option<Vec<u8>> {
        job_response(&self.target, &self.source, &self.job_id, status, body).ok()
    }

    fn error(&self, detail: impl Into<String>) -> Option<Vec<u8>> {
        let body = Map::from_iter([("error".into(), Value::String(detail.into()))]);
        self.response(JobStatus::Error, Some(body))
    }

    fn finish(&self, result: Result<Value, WorkerError>) -> Option<Vec<u8>> {
        match result {
            Ok(Value::Object(map)) => self.response(JobStatus::Completed, Some(map)),
            Ok(Value::Null) => self.response(JobStatus::Completed, None),
            Ok(_) => None,
            Err(WorkerError::JobCancelled(_) | WorkerError::Cancelled) => {
                self.response(JobStatus::Cancelled, None)
            }
            // The requester receives the failure itself, without the local prefix.
            Err(WorkerError::Job(failure)) => self.error(failure.to_string()),
            Err(error) => self.error(error.to_string()),
        }
    }
}

enum Publication {
    Update(Vec<u8>),
    Final(Address, Vec<u8>),
}

struct Publications {
    address: Address,
    events: JobEvents,
    completion: BoxFuture<'static, Vec<u8>>,
    final_response: Option<Vec<u8>>,
}

impl Publications {
    fn update(&self, event: JobEvent) -> Option<Vec<u8>> {
        let urgent = match event.kind {
            JobEventKind::Update => false,
            JobEventKind::UrgentUpdate => true,
            _ => return None,
        };
        let body = match event.data {
            Value::Null => None,
            Value::Object(map) => Some(map),
            _ => return None,
        };
        job_update(
            &self.address.target,
            &self.address.source,
            &self.address.job_id,
            urgent,
            body,
        )
        .ok()
    }

    // Close the event senders as soon as the handler ends, then publish the
    // admitted updates before its final, even if a detached clone retains JobRequest.
    fn stream(self) -> BoxStream<'static, Publication> {
        stream::unfold(Some(self), |state| async move {
            let mut job = state?;
            loop {
                tokio::select! {
                    biased;
                    response = &mut job.completion, if job.final_response.is_none() => {
                        job.final_response = Some(response);
                        job.events.close();
                    }
                    event = job.events.recv() => match event {
                        Some(event) => if let Some(update) = job.update(event) {
                            return Some((Publication::Update(update), Some(job)));
                        },
                        None => {
                            let bytes = match job.final_response {
                                Some(bytes) => bytes,
                                None => job.completion.await,
                            };
                            return Some((Publication::Final(job.address, bytes), None));
                        }
                    }
                }
            }
        })
        .boxed()
    }
}

struct Active {
    id: u64,
    requests: Arc<Semaphore>,
}

#[derive(Default)]
pub(super) struct RemoteJobs {
    active: HashMap<Address, Active>,
    pending: SelectAll<BoxStream<'static, Publication>>,
}

impl RemoteJobs {
    pub fn is_empty(&self) -> bool {
        self.pending.is_empty()
    }

    // An immediate response is needed only for rejected requests. At most one
    // native job is started for each tuple while it is in flight.
    pub fn start(
        &mut self,
        bus: &WorkerBus,
        address: Address,
        name: Option<&str>,
        payload: Option<Map<String, Value>>,
    ) -> Option<Vec<u8>> {
        if self.active.contains_key(&address) {
            return None;
        }
        if self.active.len() >= MAX_IN_FLIGHT {
            return address.error("remote job capacity reached");
        }
        let Some(name) = name else {
            return address.error("a named job handler is required");
        };
        // Preflight a bounded terminal envelope, even for an unusually large
        // correlation ID. This also covers a handler returning unsafe or oversized data.
        let fallback = address
            .error("job response must fit 64 KiB and contain an ordinary JSON object or null")?;
        let payload = payload.map_or(Value::Null, Value::Object);
        let requests = Arc::new(Semaphore::new(0));
        let run = match bus.start_observed_job(&address.target, name, payload, requests.clone()) {
            Ok(started) => started,
            Err(error) => return address.error(error.to_string()).or(Some(fallback)),
        };
        self.active.insert(
            address.clone(),
            Active {
                id: run.group.id,
                requests,
            },
        );
        let request_address = address.clone();
        let mut drained = run.drained;
        let completion = async move {
            let result = run.group.wait().await.and_then(|mut group| {
                group
                    .responses
                    .remove(&request_address.target)
                    .unwrap_or_else(|| {
                        Err(WorkerError::Unavailable(request_address.target.clone()))
                    })
            });
            let _ = drained.changed().await;
            request_address.finish(result).unwrap_or(fallback)
        }
        .boxed();
        self.pending.push(
            Publications {
                address,
                events: run.events,
                completion,
                final_response: None,
            }
            .stream(),
        );
        None
    }

    pub fn cancel(&self, bus: &WorkerBus, address: &Address) {
        if let Some(job) = self.active.get(address) {
            bus.request_cancel_job(job.id);
        }
    }

    pub fn request_update(&self, address: &Address) {
        if let Some(job) = self.active.get(address) {
            // Cap unanswered requests from the wire. Only this listener adds
            // remote permits; the native handler consumes them independently.
            if !job.requests.is_closed() && job.requests.available_permits() < 64 {
                job.requests.add_permits(1);
            }
        }
    }

    pub async fn next(&mut self) -> Option<Vec<u8>> {
        match self.pending.next().await? {
            Publication::Update(bytes) => Some(bytes),
            Publication::Final(address, bytes) => {
                self.active.remove(&address);
                Some(bytes)
            }
        }
    }

    pub async fn drain(&mut self, bus: &WorkerBus) -> Vec<Vec<u8>> {
        for job in self.active.values() {
            bus.request_cancel_job(job.id);
        }
        let mut finals = Vec::with_capacity(self.active.len());
        while let Some(output) = self.pending.next().await {
            if let Publication::Final(address, bytes) = output {
                self.active.remove(&address);
                finals.push(bytes);
            }
        }
        finals
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{pipeline::ChannelPipeline, worker::WorkerOptions};
    use serde_json::json;

    #[tokio::test]
    async fn early_requests_and_pre_final_updates_keep_their_job_and_priority() {
        let bus = WorkerBus::default();
        let (keep, mut finished) = tokio::sync::mpsc::channel(1);
        let mut options = WorkerOptions::default();
        options.jobs.insert("progress", move |job| {
            let keep = keep.clone();
            async move {
                assert!(job.update_requested().await);
                job.emit(JobEventKind::Update, json!({"n": 1})).await;
                job.emit(JobEventKind::StreamData, json!({"not": "progress"}))
                    .await;
                job.emit(JobEventKind::Update, json!(13)).await;
                job.emit(
                    JobEventKind::Update,
                    json!({"nested":{"__type__":"app.Type","__data__":{}}}),
                )
                .await;
                job.emit(JobEventKind::UrgentUpdate, Value::Null).await;
                // Even an application retaining JobRequest must not hold final publication open.
                keep.send(job).await.unwrap();
                Ok(Value::Null)
            }
        });
        let mut worker = bus
            .start("server", ChannelPipeline::new(vec![]), options)
            .unwrap();
        worker.wait_ready().await.unwrap();
        let address = Address {
            source: "client".into(),
            target: "server".into(),
            job_id: "opaque".into(),
        };
        let mut jobs = RemoteJobs::default();
        assert!(jobs
            .start(&bus, address.clone(), Some("progress"), None)
            .is_none());
        let other = Address {
            source: "other".into(),
            ..address.clone()
        };
        jobs.request_update(&other);
        assert_eq!(jobs.active[&address].requests.available_permits(), 0);
        for _ in 0..70 {
            jobs.request_update(&address);
        }
        assert_eq!(jobs.active[&address].requests.available_permits(), 64);
        let _retained = finished.recv().await.unwrap();
        for (kind, data) in [
            ("BusJobUpdateUrgentMessage", Value::Null),
            ("BusJobUpdateMessage", json!({"n": 1})),
            ("BusJobResponseMessage", Value::Null),
        ] {
            let bytes = tokio::time::timeout(std::time::Duration::from_secs(2), jobs.next())
                .await
                .unwrap()
                .unwrap();
            let message: Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(message["__type__"], format!("pipecat.bus.messages.{kind}"));
            assert_eq!(message["__data__"]["job_id"], "opaque");
            assert_eq!(message["__data__"]["source"], "server");
            assert_eq!(message["__data__"]["target"], "client");
            if kind.contains("Update") {
                assert_eq!(message["__data__"]["update"], data);
            }
        }
        assert!(jobs.next().await.is_none());
        bus.end("server").await.unwrap();
        worker.join().await.unwrap();
    }

    #[tokio::test]
    async fn unsafe_or_oversized_results_return_correlated_errors() {
        let bus = WorkerBus::default();
        let mut options = WorkerOptions::default();
        for (name, result) in [
            (
                "typed",
                json!({"nested": [{"__type__": "pkg.Class", "__data__": {}}]}),
            ),
            ("large", json!({"text": "x".repeat(65536)})),
            ("scalar", json!(13)),
        ] {
            options
                .jobs
                .insert(name, move |_| std::future::ready(Ok(result.clone())));
        }
        let mut worker = bus
            .start("server", ChannelPipeline::new(vec![]), options)
            .unwrap();
        worker.wait_ready().await.unwrap();
        let mut jobs = RemoteJobs::default();
        for name in ["typed", "large", "scalar"] {
            let address = Address {
                source: "client".into(),
                target: "server".into(),
                job_id: name.into(),
            };
            assert!(jobs.start(&bus, address, Some(name), None).is_none());
            let response: Value = serde_json::from_slice(&jobs.next().await.unwrap()).unwrap();
            let data = &response["__data__"];
            assert_eq!(data["job_id"], name);
            assert_eq!(data["source"], "server");
            assert_eq!(data["target"], "client");
            assert_eq!(data["status"]["__data__"], "ERROR");
            assert!(data["response"]["error"].is_string());
        }
        bus.end("server").await.unwrap();
        worker.join().await.unwrap();
    }
}
