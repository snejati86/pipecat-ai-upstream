// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! Backend attachments whose `attach` and `message` jobs run on another runner.

use std::{sync::Arc, time::Duration};

use async_trait::async_trait;
use futures_util::{stream, FutureExt, StreamExt};
use serde_json::{Map, Value};

use super::requester::{JobResponse, NetworkJobOptions, RequestedJobs};
use crate::worker::backend::{AttachJob, BackendError, BackendSession, Route};
use crate::worker::JobStatus;

struct NetworkRoute {
    jobs: RequestedJobs,
    source: String,
}

pub(super) async fn attach(
    jobs: RequestedJobs,
    source: &str,
    target: &str,
    timeout: Option<Duration>,
) -> Result<BackendSession, BackendError> {
    let route = NetworkRoute {
        jobs,
        source: source.into(),
    };
    BackendSession::open(Arc::new(route), target, timeout).await
}

#[async_trait]
impl Route for NetworkRoute {
    async fn attach(&self, target: &str) -> Result<AttachJob, BackendError> {
        let (job, events) = self
            .jobs
            .start_job_with_updates(&self.source, target, "attach", NetworkJobOptions::default())
            .await?;
        let cancel = job.cancellation();
        // A lost update would desynchronise the frontend, so an overflowing
        // subscription ends the stream with an error.
        let updates = stream::unfold(Some(events), |subscription| async move {
            let mut events = subscription?;
            let update = events.recv().await;
            if events.dropped() != 0 {
                return Some((Err(BackendError::ProgressOverflow), None));
            }
            let data = update?.update.map_or(Value::Null, Value::Object);
            Some((Ok(data), Some(events)))
        })
        .boxed();
        let end = async move { completed(job.wait().await?).map(drop) }.boxed();
        Ok(AttachJob {
            updates,
            end,
            cancel,
        })
    }

    async fn message(
        &self,
        target: &str,
        request: &str,
        timeout: Option<Duration>,
    ) -> Result<Value, BackendError> {
        let options = NetworkJobOptions {
            payload: Some(Map::from_iter([("request".into(), request.into())])),
            timeout,
            ..Default::default()
        };
        let job = self
            .jobs
            .start_job(&self.source, target, "message", options)
            .await?;
        completed(job.wait().await?)
    }
}

/// The result of a completed job, or the reason the backend gave for any other status.
fn completed(reply: JobResponse) -> Result<Value, BackendError> {
    if reply.status == JobStatus::Completed {
        return Ok(reply.response.map_or(Value::Null, Value::Object));
    }
    let reason = reply
        .response
        .as_ref()
        .and_then(|response| response.get("error"))
        .and_then(Value::as_str)
        .unwrap_or("no reason supplied")
        .to_owned();
    Err(BackendError::Rejected {
        status: reply.status,
        reason,
    })
}
