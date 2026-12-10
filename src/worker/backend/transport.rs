// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use std::{sync::Arc, time::Duration};

use async_trait::async_trait;
use futures_util::{
    future::BoxFuture,
    stream::{self, BoxStream},
    FutureExt, StreamExt,
};
use serde_json::{json, Value};
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;

use super::BackendError;
use crate::worker::{JobEventKind, JobGroupOptions, WorkerBus};

/// A running `attach` job as the session sees it.
pub(in crate::worker) struct AttachJob {
    /// The backend's updates in publication order.
    pub updates: BoxStream<'static, Result<Value, BackendError>>,
    /// Resolves when the attachment ends, after `updates` has closed.
    pub end: BoxFuture<'static, Result<(), BackendError>>,
    pub cancel: CancellationToken,
}

/// How a frontend reaches its backend's `attach` and `message` jobs.
#[async_trait]
pub(in crate::worker) trait Route: Send + Sync {
    async fn attach(&self, target: &str) -> Result<AttachJob, BackendError>;

    /// Run one `message` job and return its result.
    async fn message(
        &self,
        target: &str,
        request: &str,
        timeout: Option<Duration>,
    ) -> Result<Value, BackendError>;
}

/// A backend on the frontend's own bus.
pub(super) struct LocalRoute(pub WorkerBus);

#[async_trait]
impl Route for LocalRoute {
    async fn attach(&self, target: &str) -> Result<AttachJob, BackendError> {
        let bus = &self.0;
        bus.wait_for_worker(target).await?;
        // A local frontend never asks its backend for a fresh update.
        let update_requests = Arc::new(Semaphore::new(0));
        let run = bus.start_observed_job(target, "attach", Value::Null, update_requests)?;
        let cancel = run.group.cancellation();
        let updates = stream::unfold(run.events, |mut events| async move {
            loop {
                let event = events.recv().await?;
                if matches!(
                    event.kind,
                    JobEventKind::Update | JobEventKind::UrgentUpdate
                ) {
                    return Some((Ok(event.data), events));
                }
            }
        })
        .boxed();
        let target = target.to_owned();
        let end = async move {
            let result = run.group.wait().await;
            let mut drained = run.drained;
            while drained.changed().await.is_ok() {}
            result?
                .responses
                .remove(&target)
                .ok_or(BackendError::MissingResult)??;
            Ok(())
        }
        .boxed();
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
        let options = JobGroupOptions {
            timeout,
            ..Default::default()
        };
        Ok(self
            .0
            .job(target, "message", json!({ "request": request }), options)
            .await?)
    }
}
