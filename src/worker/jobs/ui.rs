// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use std::{
    collections::BTreeSet,
    sync::{Arc, Mutex},
    time::{SystemTime, UNIX_EPOCH},
};

use serde_json::{json, Value};
use tokio::sync::{mpsc, OwnedSemaphorePermit, Semaphore};

use super::{JobEventKind, JobGroup, JobGroupOptions, RunningJobGroup, WorkerBus, WorkerError};
use crate::{
    frames::RtviUiCancelJobGroupFrame,
    session::websocket::{RtviUiJobGroup, RtviUiJobStatus},
};

const PROGRESS_CAPACITY: usize = 64;

/// Client notifications and cancellation for one native job group. Move only
/// the handle for the group the client owns into its session. Dropping the
/// handle cancels outstanding work in that group.
pub struct RtviUiJobHandle {
    group: RunningJobGroup,
    bus: WorkerBus,
    messages: mpsc::UnboundedReceiver<Message>,
}

impl RtviUiJobHandle {
    pub fn id(&self) -> u64 {
        self.group.id
    }

    /// Forward a client cancellation only for this handle's cancellable group.
    pub fn request_cancel(&self, request: &RtviUiCancelJobGroupFrame) -> bool {
        request.job_id == self.group.id.to_string() && self.bus.request_cancel_job(self.group.id)
    }

    /// Read the next notification in emission order. Each group's final
    /// notification follows every worker's terminal notification.
    pub async fn recv(&mut self) -> Option<RtviUiJobGroup> {
        let message = self.messages.recv().await?;
        if matches!(message.event, RtviUiJobGroup::GroupCompleted { .. }) {
            self.messages.close();
        }
        Some(message.event)
    }

    /// Discard remaining UI notifications and await the ordinary job result.
    pub async fn wait(self) -> Result<JobGroup, WorkerError> {
        let Self {
            group, messages, ..
        } = self;
        drop(messages);
        group.wait().await
    }
}

impl WorkerBus {
    /// Start a native job group and report its lifecycle as RTVI UI events.
    /// Drain the returned handle to forward updates to a client. Outstanding
    /// progress is bounded independently of structural lifecycle events.
    pub fn start_ui_job_group(
        &self,
        targets: &[&str],
        name: &str,
        payload: Value,
        options: JobGroupOptions,
        label: Option<String>,
    ) -> Result<RtviUiJobHandle, WorkerError> {
        let (output, messages) = mpsc::unbounded_channel();
        let group = self.start_group(
            targets,
            name,
            payload,
            options,
            None,
            Some(UiAdmission { output, label }),
        )?;
        Ok(RtviUiJobHandle {
            group,
            bus: self.clone(),
            messages,
        })
    }
}

struct Message {
    event: RtviUiJobGroup,
    _progress: Option<OwnedSemaphorePermit>,
}

pub(super) struct UiAdmission {
    output: mpsc::UnboundedSender<Message>,
    label: Option<String>,
}

impl UiAdmission {
    pub fn start(
        self,
        id: u64,
        targets: &[&str],
        pending: BTreeSet<String>,
        cancellable: bool,
    ) -> Arc<UiReporter> {
        let reporter = Arc::new(UiReporter {
            job_id: id.to_string(),
            output: self.output,
            pending: Mutex::new(pending),
            progress: Arc::new(Semaphore::new(PROGRESS_CAPACITY)),
        });
        reporter.send(RtviUiJobGroup::GroupStarted {
            job_id: reporter.job_id.clone(),
            workers: Some(targets.iter().map(|name| (*name).to_owned()).collect()),
            label: self.label,
            cancellable,
            at: now_ms(),
        });
        reporter
    }
}

#[derive(Debug)]
pub(super) struct UiReporter {
    job_id: String,
    output: mpsc::UnboundedSender<Message>,
    pending: Mutex<BTreeSet<String>>,
    progress: Arc<Semaphore>,
}

impl UiReporter {
    pub async fn update(&self, worker: &str, kind: JobEventKind, data: &Value) {
        match kind {
            JobEventKind::Update | JobEventKind::UrgentUpdate => {}
            JobEventKind::StreamEnd => {
                self.terminal(worker, RtviUiJobStatus::Completed, Some(data.clone()));
                return;
            }
            _ => return,
        }
        if !self.pending.lock().unwrap().contains(worker) {
            return;
        }
        let permit = tokio::select! {
            _ = self.output.closed() => return,
            permit = self.progress.clone().acquire_owned() => permit,
        };
        let Ok(permit) = permit else { return };
        // Serialize the worker's update with its terminal notification. A
        // cloned request can outlive the worker's result or cancellation.
        let pending = self.pending.lock().unwrap();
        if pending.contains(worker) {
            let _ = self.output.send(Message {
                event: RtviUiJobGroup::JobUpdate {
                    job_id: self.job_id.clone(),
                    worker_name: worker.into(),
                    data: (!data.is_null()).then(|| data.clone()),
                    at: now_ms(),
                },
                _progress: Some(permit),
            });
        }
    }

    pub fn response(&self, worker: &str, result: &Result<Value, WorkerError>) {
        match result {
            Ok(value) => self.terminal(
                worker,
                RtviUiJobStatus::Completed,
                (!value.is_null()).then(|| value.clone()),
            ),
            Err(WorkerError::Cancelled | WorkerError::JobCancelled(_)) => {
                self.terminal(worker, RtviUiJobStatus::Cancelled, None)
            }
            Err(error) => self.terminal(
                worker,
                RtviUiJobStatus::Error,
                Some(json!({"error": error.to_string()})),
            ),
        }
    }

    pub fn finish(&self) {
        let pending = std::mem::take(&mut *self.pending.lock().unwrap());
        self.progress.close();
        for worker in pending {
            self.send_terminal(worker, RtviUiJobStatus::Cancelled, None);
        }
        self.send(RtviUiJobGroup::GroupCompleted {
            job_id: self.job_id.clone(),
            at: now_ms(),
        });
    }

    fn terminal(&self, worker: &str, status: RtviUiJobStatus, response: Option<Value>) {
        let mut pending = self.pending.lock().unwrap();
        if let Some(worker) = pending.take(worker) {
            self.send_terminal(worker, status, response);
        }
    }

    fn send_terminal(&self, worker_name: String, status: RtviUiJobStatus, response: Option<Value>) {
        self.send(RtviUiJobGroup::JobCompleted {
            job_id: self.job_id.clone(),
            worker_name,
            status,
            response,
            at: now_ms(),
        });
    }

    fn send(&self, event: RtviUiJobGroup) {
        let _ = self.output.send(Message {
            event,
            _progress: None,
        });
    }
}

fn now_ms() -> i64 {
    let elapsed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    elapsed.as_millis().try_into().unwrap_or(i64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{frames::FrameFields, pipeline::ChannelPipeline, worker::WorkerOptions};
    use std::{future::pending, time::Duration};
    use tokio::{
        sync::{oneshot, Notify},
        time::timeout,
    };

    #[tokio::test]
    async fn ui_reports_the_failed_worker_and_keeps_the_earlier_terminal_status() {
        timeout(Duration::from_secs(5), async {
            let bus = WorkerBus::default();
            let gate = Arc::new(Notify::new());
            let mut good = WorkerOptions::default();
            good.jobs.insert("render", |request| async move {
                request.emit(JobEventKind::Update, json!({"ready": true})).await;
                request.emit(JobEventKind::StreamEnd, json!({"source": "stream"})).await;
                request.emit(JobEventKind::Update, json!({"late": true})).await;
                Ok(json!({"source": "response"}))
            });
            let mut failed = WorkerOptions::default();
            let failure = gate.clone();
            failed.jobs.insert("render", move |_| {
                let failure = failure.clone();
                async move {
                    failure.notified().await;
                    Err("render failed".into())
                }
            });
            let mut slow = WorkerOptions::default();
            slow.jobs.insert("render", |_| pending());
            let workers = [("good", good), ("failed", failed), ("slow", slow)]
                .into_iter()
                .map(|(name, options)| (name, bus.start(name, ChannelPipeline::new(vec![]), options).unwrap()))
                .collect::<Vec<_>>();
            let mut group = bus.start_ui_job_group(
                &["good", "failed", "slow"], "render", Value::Null, JobGroupOptions::default(), Some("render".into()),
            ).unwrap();
            assert!(matches!(group.recv().await, Some(RtviUiJobGroup::GroupStarted { label: Some(label), .. }) if label == "render"));
            assert!(matches!(group.recv().await, Some(RtviUiJobGroup::JobUpdate { data: Some(data), .. }) if data == json!({"ready": true})));
            assert!(matches!(group.recv().await, Some(RtviUiJobGroup::JobCompleted { worker_name, status, response: Some(response), .. }) if worker_name == "good" && status == RtviUiJobStatus::Completed && response == json!({"source": "stream"})));
            gate.notify_one();
            assert!(matches!(group.recv().await, Some(RtviUiJobGroup::JobCompleted { worker_name, status, .. }) if worker_name == "failed" && status == RtviUiJobStatus::Error));
            assert!(matches!(group.recv().await, Some(RtviUiJobGroup::JobCompleted { worker_name, status, .. }) if worker_name == "slow" && status == RtviUiJobStatus::Cancelled));
            assert!(matches!(group.recv().await, Some(RtviUiJobGroup::GroupCompleted { .. })));
            assert_eq!(group.recv().await, None);
            assert!(matches!(group.wait().await, Err(WorkerError::Job(_))));
            for (name, worker) in workers {
                bus.end(name).await.unwrap();
                worker.join().await.unwrap();
            }
        }).await.expect("UI job group did not terminate");
    }

    #[tokio::test]
    async fn full_ui_progress_queue_does_not_block_cancelled_terminals() {
        timeout(Duration::from_secs(5), async {
            let bus = WorkerBus::default();
            let mut options = WorkerOptions::default();
            let (full, filled) = oneshot::channel();
            let full = Mutex::new(Some(full));
            options.jobs.insert("fill", move |request| {
                let full = full.lock().unwrap().take().unwrap();
                async move {
                    for index in 0..PROGRESS_CAPACITY {
                        request.emit(JobEventKind::Update, json!(index)).await;
                    }
                    full.send(request).unwrap();
                    pending().await
                }
            });
            let worker = bus.start("producer", ChannelPipeline::new(vec![]), options).unwrap();
            let mut group = bus.start_ui_job_group(
                &["producer"], "fill", Value::Null, JobGroupOptions::default(), None,
            ).unwrap();
            let request = filled.await.unwrap();
            let late = request.emit(JobEventKind::Update, json!("overflow"));
            tokio::pin!(late);
            tokio::select! {
                biased;
                _ = &mut late => panic!("progress did not wait for a slot"),
                _ = std::future::ready(()) => {}
            }
            let id = group.id();
            assert!(group.request_cancel(&RtviUiCancelJobGroupFrame {
                fields: FrameFields::new(), msg_id: "cancel".into(), job_id: id.to_string(), reason: None,
            }));
            late.await;
            assert!(matches!(group.recv().await, Some(RtviUiJobGroup::GroupStarted { .. })));
            for index in 0..PROGRESS_CAPACITY {
                assert!(matches!(group.recv().await, Some(RtviUiJobGroup::JobUpdate { data: Some(data), .. }) if data == json!(index)));
            }
            assert!(matches!(group.recv().await, Some(RtviUiJobGroup::JobCompleted { status, .. }) if status == RtviUiJobStatus::Cancelled));
            assert!(matches!(group.recv().await, Some(RtviUiJobGroup::GroupCompleted { .. })));
            assert_eq!(group.recv().await, None);
            assert_eq!(group.wait().await.unwrap_err(), WorkerError::JobCancelled(id));
            bus.end("producer").await.unwrap();
            worker.join().await.unwrap();
        }).await.expect("UI job cancellation did not finish");
    }
}
