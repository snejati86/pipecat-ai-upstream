// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! Frontend sessions for Pipecat's attached backend worker protocol.

mod native;
pub use native::{backend_jobs, BackendRequest};
mod transport;
mod updates;
use crate::worker::{WorkerBus, WorkerError};
use std::{collections::BTreeMap, io, time::Duration};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use transport::{AttachJob, Route, Updates};
use updates::Update;
pub use updates::{BackendEvent, ToolPhase};

pub type BackendError = Box<dyn std::error::Error + Send + Sync>;

/// Work the backend had in hand when it accepted a message.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BackendActivity {
    Idle,
    Working,
}

/// Clone this sender to steer the backend while another task reads events.
#[derive(Clone)]
pub struct BackendSender {
    route: Route,
    target: String,
    timeout: Option<Duration>,
    ended: CancellationToken,
}

impl BackendSender {
    /// Send an independent, short `message` job and await its acknowledgement.
    pub async fn send(&self, request: &str) -> Result<BackendActivity, BackendError> {
        let result = tokio::select! {
            biased;
            _ = self.ended.cancelled() => {
                return Err(io::Error::new(io::ErrorKind::NotConnected, "backend attachment ended").into());
            }
            result = self.route.message(&self.target, request, self.timeout) => result?,
        };
        match result.get("backend").and_then(|value| value.as_str()) {
            None | Some("idle") => Ok(BackendActivity::Idle),
            Some("working") => Ok(BackendActivity::Working),
            Some(_) => {
                Err(io::Error::new(io::ErrorKind::InvalidData, "unknown backend activity").into())
            }
        }
    }
}

/// A frontend attached to one backend. The handshake and each message have an
/// optional deadline. Once attached the event stream stays open until the
/// backend finishes or the frontend detaches. Dropping the session cancels it.
pub struct BackendSession {
    sender: BackendSender,
    capabilities: BTreeMap<String, bool>,
    updates: Option<Updates>,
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
        BackendSession::open(Route::Local(self.clone()), target, timeout).await
    }
}

impl BackendSession {
    #[cfg(any(feature = "redis-bus", feature = "pgmq-bus"))]
    pub(super) async fn network(
        jobs: super::network_requester::RequestedJobs,
        source: &str,
        target: &str,
        timeout: Option<Duration>,
    ) -> Result<Self, BackendError> {
        Self::open(
            Route::Network {
                jobs,
                source: source.into(),
            },
            target,
            timeout,
        )
        .await
    }

    async fn open(
        route: Route,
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
                capabilities: BTreeMap::new(),
                updates: Some(updates),
                cancel,
                monitor: Some(monitor),
            };
            match session.update().await? {
                Some(Update::Attached(capabilities)) => session.capabilities = capabilities,
                _ => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "backend ended or sent events before acknowledging attachment",
                    )
                    .into())
                }
            }
            Ok(session)
        };
        match timeout {
            Some(duration) => tokio::time::timeout(duration, handshake)
                .await
                .map_err(|_| {
                    io::Error::new(io::ErrorKind::TimedOut, "backend attachment timed out")
                })?,
            None => handshake.await,
        }
    }

    pub fn capabilities(&self) -> &BTreeMap<String, bool> {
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
                Ok(Some(Update::Attached(caps))) => self.capabilities = caps,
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
                next = updates.recv() => match next? {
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
        if let Some(monitor) = self.monitor.take() {
            match monitor.await? {
                Err(error)
                    if error
                        .downcast_ref::<WorkerError>()
                        .is_some_and(|e| matches!(e, WorkerError::JobCancelled(_)))
                        || error
                            .downcast_ref::<io::Error>()
                            .is_some_and(|e| e.kind() == io::ErrorKind::Interrupted) => {}
                result => result?,
            }
        }
        Ok(())
    }
}

impl Drop for BackendSession {
    fn drop(&mut self) {
        self.sender.ended.cancel();
        self.cancel.cancel();
    }
}
