// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use super::BackendError;
#[cfg(any(feature = "redis-bus", feature = "pgmq-bus"))]
use crate::worker::{
    network_progress::JobUpdates,
    network_requester::{JobResponse, RequestedJobs},
    network_wire::JobStatus,
};
use crate::worker::{JobEventKind, JobEvents, WorkerBus};
use futures_util::{future::BoxFuture, FutureExt};
use serde_json::{json, Value};
use std::{io, time::Duration};
use tokio_util::sync::CancellationToken;

#[derive(Clone)]
pub(super) enum Route {
    Local(WorkerBus),
    #[cfg(any(feature = "redis-bus", feature = "pgmq-bus"))]
    Network {
        jobs: RequestedJobs,
        source: String,
    },
}

pub(super) enum Updates {
    Local(JobEvents),
    #[cfg(any(feature = "redis-bus", feature = "pgmq-bus"))]
    Network(JobUpdates),
}

impl Updates {
    pub(super) async fn recv(&mut self) -> Result<Option<Value>, BackendError> {
        match self {
            Self::Local(events) => {
                while let Some(event) = events.recv().await {
                    if matches!(
                        event.kind,
                        JobEventKind::Update | JobEventKind::UrgentUpdate
                    ) {
                        return Ok(Some(event.data));
                    }
                }
                Ok(None)
            }
            #[cfg(any(feature = "redis-bus", feature = "pgmq-bus"))]
            Self::Network(events) => {
                let data = events.recv().await;
                if events.dropped() != 0 {
                    return Err(io::Error::other("backend progress subscription overflowed").into());
                }
                Ok(data.map(|event| event.update.map(Value::Object).unwrap_or(Value::Null)))
            }
        }
    }
}

pub(super) struct AttachJob {
    pub updates: Updates,
    pub end: BoxFuture<'static, Result<(), BackendError>>,
    pub cancel: CancellationToken,
}

impl Route {
    pub(super) async fn attach(&self, target: &str) -> Result<AttachJob, BackendError> {
        match self {
            Self::Local(bus) => {
                bus.wait_for_worker(target).await?;
                let run = bus.start_observed_job(target, "attach", Value::Null)?;
                let cancel = run.group.cancellation();
                let events = run.events;
                let target = target.to_owned();
                let end = async move {
                    let result = run.group.wait().await;
                    let mut drained = run.drained;
                    while drained.changed().await.is_ok() {}
                    result?
                        .responses
                        .remove(&target)
                        .ok_or_else(|| io::Error::other("missing attachment result"))??;
                    Ok(())
                }
                .boxed();
                Ok(AttachJob {
                    updates: Updates::Local(events),
                    end,
                    cancel,
                })
            }
            #[cfg(any(feature = "redis-bus", feature = "pgmq-bus"))]
            Self::Network { jobs, source } => {
                let (job, events) = jobs
                    .start_job_with_updates(source, target, "attach", None, None, 64)
                    .await?;
                let cancel = job.cancellation();
                let end = async move {
                    response(job.wait().await?)?;
                    Ok(())
                }
                .boxed();
                Ok(AttachJob {
                    updates: Updates::Network(events),
                    end,
                    cancel,
                })
            }
        }
    }

    pub(super) async fn message(
        &self,
        target: &str,
        request: &str,
        timeout: Option<Duration>,
    ) -> Result<Value, BackendError> {
        let payload = json!({"request":request});
        match self {
            Self::Local(bus) => Ok(bus.job(target, "message", payload, timeout).await?),
            #[cfg(any(feature = "redis-bus", feature = "pgmq-bus"))]
            Self::Network { jobs, source } => {
                let Value::Object(fields) = payload else {
                    unreachable!()
                };
                response(
                    jobs.start_job(source, target, "message", Some(fields), timeout)
                        .await?
                        .wait()
                        .await?,
                )
            }
        }
    }
}

#[cfg(any(feature = "redis-bus", feature = "pgmq-bus"))]
fn response(reply: JobResponse) -> Result<Value, BackendError> {
    let payload = reply.response.map(Value::Object).unwrap_or(Value::Null);
    if reply.status == JobStatus::Completed {
        return Ok(payload);
    }
    let reason = payload
        .get("error")
        .and_then(Value::as_str)
        .unwrap_or("no reason supplied");
    Err(io::Error::other(format!("backend job {:?}: {reason}", reply.status)).into())
}
