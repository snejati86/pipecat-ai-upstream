// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! Frontend sessions for Pipecat's attached backend worker protocol.

mod native;
mod transport;
mod updates;

pub use native::{backend_jobs, BackendRequest};
pub(in crate::worker) use transport::{AttachJob, Route};
pub use updates::{BackendActivity, BackendCapabilities, BackendEvent, ToolPhase};

use std::{sync::Arc, time::Duration};

use futures_util::{stream::BoxStream, StreamExt};
use serde_json::Value;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::worker::{BusError, JobStatus, WorkerBus, WorkerError};
use transport::LocalRoute;
use updates::{MessageAck, Update};

/// Why a backend attachment, or a message sent over it, failed.
#[derive(Debug, thiserror::Error)]
pub enum BackendError {
    #[error(transparent)]
    Worker(#[from] WorkerError),
    #[error(transparent)]
    Bus(#[from] BusError),
    /// The attachment ended before the message was acknowledged.
    #[error("backend attachment ended")]
    Detached,
    #[error("backend attachment timed out")]
    AttachTimeout,
    #[error("backend ended or sent events before acknowledging attachment")]
    Unacknowledged,
    #[error("undecodable backend update: {0}")]
    Decode(#[from] serde_json::Error),
    #[error("backend progress subscription overflowed")]
    ProgressOverflow,
    /// A remote backend answered a job with a status other than completed.
    #[error("backend job {status:?}: {reason}")]
    Rejected { status: JobStatus, reason: String },
    #[error("missing attachment result")]
    MissingResult,
    #[error("backend attachment monitor failed: {0}")]
    Monitor(#[from] tokio::task::JoinError),
}

/// Clone this sender to steer the backend while another task reads events.
#[derive(Clone)]
pub struct BackendSender {
    route: Arc<dyn Route>,
    target: String,
    timeout: Option<Duration>,
    ended: CancellationToken,
}

impl BackendSender {
    /// Send an independent, short `message` job and await its acknowledgement.
    pub async fn send(&self, request: &str) -> Result<BackendActivity, BackendError> {
        let acknowledgement = tokio::select! {
            biased;
            _ = self.ended.cancelled() => return Err(BackendError::Detached),
            result = self.route.message(&self.target, request, self.timeout) => result?,
        };
        Ok(MessageAck::decode(acknowledgement)?)
    }
}

/// A frontend attached to one backend. The handshake and each message have an
/// optional deadline. Once attached the event stream stays open until the
/// backend finishes or the frontend detaches. Dropping the session cancels it.
pub struct BackendSession {
    sender: BackendSender,
    capabilities: BackendCapabilities,
    updates: Option<BoxStream<'static, Result<Value, BackendError>>>,
    cancel: CancellationToken,
    monitor: Option<JoinHandle<Result<(), BackendError>>>,
}

impl WorkerBus {
    /// Open a backend session on this bus. Waits for target readiness and the
    /// backend's `attached` update before allowing a message to be sent.
    pub async fn attach_backend(
        &self,
        target: &str,
        timeout: Option<Duration>,
    ) -> Result<BackendSession, BackendError> {
        BackendSession::open(Arc::new(LocalRoute(self.clone())), target, timeout).await
    }
}

impl BackendSession {
    pub(in crate::worker) async fn open(
        route: Arc<dyn Route>,
        target: &str,
        timeout: Option<Duration>,
    ) -> Result<Self, BackendError> {
        let handshake = async {
            let AttachJob {
                updates,
                end,
                cancel,
            } = route.attach(target).await?;
            let ended = CancellationToken::new();
            let terminal = ended.clone();
            let monitor = tokio::spawn(async move {
                let result = end.await;
                terminal.cancel();
                result
            });
            let mut session = Self {
                sender: BackendSender {
                    route,
                    target: target.into(),
                    timeout,
                    ended,
                },
                capabilities: BackendCapabilities::default(),
                updates: Some(updates),
                cancel,
                monitor: Some(monitor),
            };
            match session.update().await? {
                Some(Update::Attached(capabilities)) => session.capabilities = capabilities,
                _ => return Err(BackendError::Unacknowledged),
            }
            Ok(session)
        };
        match timeout {
            Some(duration) => tokio::time::timeout(duration, handshake)
                .await
                .map_err(|_| BackendError::AttachTimeout)?,
            None => handshake.await,
        }
    }

    pub fn capabilities(&self) -> &BackendCapabilities {
        &self.capabilities
    }

    pub fn sender(&self) -> BackendSender {
        self.sender.clone()
    }

    /// Read the next backend update. A normal final response ends iteration.
    /// A rejected attachment or transport loss is returned as an error.
    pub async fn next_event(&mut self) -> Result<Option<BackendEvent>, BackendError> {
        loop {
            match self.update().await {
                Ok(Some(Update::Attached(capabilities))) => self.capabilities = capabilities,
                Ok(Some(Update::Event(event))) => return Ok(Some(event)),
                Ok(None) => return Ok(None),
                Err(error) => {
                    self.updates.take();
                    self.cancel.cancel();
                    self.sender.ended.cancel();
                    return Err(error);
                }
            }
        }
    }

    async fn update(&mut self) -> Result<Option<Update>, BackendError> {
        let (Some(monitor), Some(updates)) = (self.monitor.as_mut(), self.updates.as_mut()) else {
            return Ok(None);
        };
        loop {
            // Drain admitted progress ahead of a final already received, even
            // when the backend completed before the application polled it.
            let final_result = tokio::select! {
                biased;
                next = updates.next() => match next.transpose()? {
                    Some(value) => {
                        if let Some(event) = updates::decode(value)? {
                            return Ok(Some(event));
                        }
                        continue;
                    }
                    None => (&mut *monitor).await,
                },
                result = &mut *monitor => result,
            };
            self.monitor.take();
            final_result??;
            return Ok(None);
        }
    }

    /// Cancel the attachment and reap the local job driver. On distributed
    /// buses the cancellation is published; remote cleanup runs on the peer.
    pub async fn close(mut self) -> Result<(), BackendError> {
        self.sender.ended.cancel();
        self.cancel.cancel();
        let Some(monitor) = self.monitor.take() else {
            return Ok(());
        };
        match monitor.await? {
            // The attachment ends by the cancellation requested above.
            Err(
                BackendError::Worker(WorkerError::JobCancelled(_))
                | BackendError::Bus(BusError::Cancelled),
            ) => Ok(()),
            result => result,
        }
    }
}

impl Drop for BackendSession {
    fn drop(&mut self) {
        self.sender.ended.cancel();
        self.cancel.cancel();
    }
}
