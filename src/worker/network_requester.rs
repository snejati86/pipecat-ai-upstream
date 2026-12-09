// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    future::pending,
    io,
    sync::{Arc, Mutex},
    time::Duration,
};

use async_trait::async_trait;
use serde_json::{Map, Value};
use tokio::{
    sync::{mpsc, oneshot, watch, OwnedSemaphorePermit, Semaphore},
    task::JoinSet,
    time::Instant,
};
use tokio_util::sync::CancellationToken;

use super::network_progress::{JobUpdate, JobUpdates, UpdateSender};
use super::network_wire::JobStatus;
use super::{network_jobs::Address, network_wire as wire, WorkerBus};
use crate::{utils::helpers::generate_unique_id, worker::Command};

pub type JobError = Box<dyn std::error::Error + Send + Sync>;
pub(super) type RemoteWorkers = BTreeMap<String, BTreeSet<String>>;
pub(super) type AdvertisedWorkers = BTreeMap<String, mpsc::WeakSender<Command>>;

#[async_trait]
pub(super) trait JobPublisher: Send + Sync {
    async fn publish(&self, payload: Vec<u8>) -> Result<(), JobError>;
}

fn disconnected() -> io::Error {
    io::Error::new(io::ErrorKind::NotConnected, "worker bus subscription ended")
}

type UpdateRequest = oneshot::Sender<Result<(), JobError>>;

/// One normal final response from the addressed worker. All four Pipecat
/// terminal statuses retain their original optional response object.
#[derive(Debug, PartialEq, Eq)]
pub struct JobResponse {
    pub status: JobStatus,
    pub response: Option<Map<String, Value>>,
}

/// A single addressed remote job. Cancellation and dropping the handle both
/// attempt to notify the remote worker. Local cancellation resolves with Interrupted.
#[must_use = "dropping a remote job handle cancels the job"]
#[derive(Debug)]
pub struct NetworkJob {
    requests: mpsc::Sender<UpdateRequest>,
    id: String,
    cancel: CancellationToken,
    result: oneshot::Receiver<Result<JobResponse, JobError>>,
}

impl NetworkJob {
    pub(super) fn cancellation(&self) -> CancellationToken {
        self.cancel.clone()
    }

    pub fn id(&self) -> &str {
        &self.id
    }

    pub fn cancel(&self) {
        self.cancel.cancel();
    }

    /// Ask the serving worker for a current update. A successful return means
    /// the broker accepted the addressed request. Subscribe with start_job_with_updates
    /// to receive the worker's asynchronously published progress.
    pub async fn request_update(&self) -> Result<(), JobError> {
        if self.cancel.is_cancelled() || !self.result.is_empty() {
            return Err(job_ended().into());
        }
        let (reply, received) = oneshot::channel();
        self.requests.send(reply).await.map_err(|_| job_ended())?;
        received.await.map_err(|_| job_ended())?
    }

    pub async fn wait(mut self) -> Result<JobResponse, JobError> {
        (&mut self.result).await.map_err(|_| disconnected())?
    }
}

impl Drop for NetworkJob {
    fn drop(&mut self) {
        self.cancel();
    }
}

impl RequestedJobs {
    /// Wait for one distinct remote worker, then publish a named request from a
    /// ready local worker. The timeout includes discovery, publication, and the
    /// final response. A returned handle confirms the broker accepted the request.
    /// Up to 64 outgoing jobs including discovery waits can be active per adapter.
    pub(super) async fn start_job(
        &self,
        source: &str,
        target: &str,
        name: &str,
        payload: Option<Map<String, Value>>,
        timeout: Option<Duration>,
    ) -> Result<NetworkJob, JobError> {
        self.dispatch_job(source, target, name, payload, timeout, None)
            .await
    }

    /// Start a remote job with an independent progress subscription. Capacity
    /// (1 through 64) applies per lane. Retrieve a count of discarded updates
    /// with JobUpdates::dropped when consumption falls behind.
    pub(super) async fn start_job_with_updates(
        &self,
        source: &str,
        target: &str,
        name: &str,
        payload: Option<Map<String, Value>>,
        timeout: Option<Duration>,
        capacity: usize,
    ) -> Result<(NetworkJob, JobUpdates), JobError> {
        let (sender, updates) = UpdateSender::channel(capacity)?;
        let job = self
            .dispatch_job(source, target, name, payload, timeout, Some(sender))
            .await?;
        Ok((job, updates))
    }

    async fn dispatch_job(
        &self,
        source: &str,
        target: &str,
        name: &str,
        payload: Option<Map<String, Value>>,
        timeout: Option<Duration>,
        updates: Option<UpdateSender>,
    ) -> Result<NetworkJob, JobError> {
        let deadline = timeout
            .map(|duration| {
                Instant::now().checked_add(duration).ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "job timeout overflows the clock",
                    )
                })
            })
            .transpose()?;
        let source_route = self.local.route(source)?;
        if !source_route.ready || self.local.route(target).is_ok() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "a remote job requires a ready local source and a remote target",
            )
            .into());
        }
        let address = Address {
            source: source.into(),
            target: target.into(),
            job_id: generate_unique_id(&self.local.runner),
        };
        let request = wire::job_request(source, target, &address.job_id, name, payload)?;
        // Every admitted request must fit its corresponding cancellation envelope.
        wire::job_cancel(source, target, &address.job_id, "requester disconnected")?;
        let permit = self.capacity.clone().try_acquire_owned().map_err(|_| {
            io::Error::new(io::ErrorKind::WouldBlock, "outgoing job capacity reached")
        })?;
        let cancelled = CancellationToken::new();
        let signals = Signals {
            caller: cancelled.clone(),
            adapter: self.closed.clone(),
            owner: source_route.commands,
            deadline,
        };
        let mut advertised = self.advertised.clone();
        let ready = async {
            let mut remote = self.remote.clone();
            tokio::select! {
                ready = remote.wait_for(|runners| runners.values().any(|names| names.contains(target))) => {
                    drop(ready.map_err(|_| disconnected())?);
                }
                _ = self.local.wait_for_worker(target) => {
                    return Err(io::Error::new(io::ErrorKind::InvalidInput, "target is local").into());
                }
            }
            // Remote Rust workers admit registered sources. Wait for an accepted
            // snapshot containing this exact source's mailbox.
            advertised
                .wait_for(|workers| {
                    workers
                        .get(source)
                        .and_then(mpsc::WeakSender::upgrade)
                        .is_some_and(|published| published.same_channel(&signals.owner))
                })
                .await
                .map_err(|_| disconnected())?;
            Ok::<(), JobError>(())
        };
        tokio::select! {
            biased;
            reason = signals.interrupted() => return Err(reason.error().into()),
            result = ready => result?,
        }
        self.remote.has_changed().map_err(|_| disconnected())?;
        let owners = self
            .remote
            .borrow()
            .values()
            .filter(|workers| workers.contains(target))
            .count();
        if owners != 1 || self.local.route(target).is_ok() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "target must be advertised by exactly one remote runner",
            )
            .into());
        }
        let (accepted, ack) = oneshot::channel();
        let (final_result, result) = oneshot::channel();
        let (request_updates, requests) = mpsc::channel(8);
        let handle = NetworkJob {
            requests: request_updates,
            id: address.job_id.clone(),
            cancel: cancelled,
            result,
        };
        let job = Dispatch {
            requests,
            address,
            request,
            signals,
            accepted,
            final_result,
            publisher: self.publisher.clone(),
            _permit: permit,
        };
        self.start(job, updates)?;
        ack.await.map_err(|_| disconnected())??;
        Ok(handle)
    }
}

#[derive(Clone, Copy)]
enum Interruption {
    Timeout,
    Cancel,
    Disconnected,
    OwnerStopped,
}

impl Interruption {
    fn error(self) -> io::Error {
        match self {
            Self::Timeout => io::Error::new(io::ErrorKind::TimedOut, "remote job timed out"),
            Self::Cancel => io::Error::new(io::ErrorKind::Interrupted, "remote job cancelled"),
            Self::Disconnected => disconnected(),
            Self::OwnerStopped => {
                io::Error::new(io::ErrorKind::NotConnected, "source worker stopped")
            }
        }
    }

    fn reason(self) -> &'static str {
        match self {
            Self::Timeout => "timeout",
            Self::Cancel => "cancelled",
            Self::Disconnected => "requester disconnected",
            Self::OwnerStopped => "source worker stopped",
        }
    }
}

struct Signals {
    caller: CancellationToken,
    adapter: CancellationToken,
    owner: mpsc::Sender<Command>,
    deadline: Option<Instant>,
}

impl Signals {
    async fn interrupted(&self) -> Interruption {
        if self.deadline.is_some_and(|when| when <= Instant::now()) {
            return Interruption::Timeout;
        }
        let deadline = async {
            match self.deadline {
                Some(when) => tokio::time::sleep_until(when).await,
                None => pending().await,
            }
        };
        tokio::select! {
            biased;
            _ = self.adapter.cancelled() => Interruption::Disconnected,
            _ = self.owner.closed() => Interruption::OwnerStopped,
            _ = self.caller.cancelled() => Interruption::Cancel,
            _ = deadline => Interruption::Timeout,
        }
    }
}

struct Dispatch {
    requests: mpsc::Receiver<UpdateRequest>,
    address: Address,
    request: Vec<u8>,
    signals: Signals,
    accepted: oneshot::Sender<Result<(), JobError>>,
    final_result: oneshot::Sender<Result<JobResponse, JobError>>,
    publisher: Arc<dyn JobPublisher>,
    _permit: OwnedSemaphorePermit,
}

impl Dispatch {
    async fn run(mut self, response: oneshot::Receiver<JobResponse>, ended: CancellationToken) {
        let sent: Result<(), (JobError, &str)> = tokio::select! {
            biased;
            why = self.signals.interrupted() => Err((why.error().into(), why.reason())),
            result = self.publisher.publish(self.request) => {
                result.map_err(|error| (error, "request not sent"))
            }
        };
        if let Err((error, reason)) = sent {
            // The socket can fail during publication. Retire the local
            // waiter before attempting cancellation on the ordered connection.
            let _ = self.accepted.send(Err(error));
            self.address.cancel(self.publisher.as_ref(), reason).await;
            return;
        }
        let _ = self.accepted.send(Ok(()));
        let requests = async {
            loop {
                let reply = tokio::select! {
                    biased;
                    _ = ended.cancelled() => break,
                    next = self.requests.recv() => match next { Some(reply) => reply, None => break },
                };
                if reply.is_closed() {
                    continue;
                }
                let payload = wire::job_update_request(
                    &self.address.source,
                    &self.address.target,
                    &self.address.job_id,
                );
                let result = match payload {
                    Ok(bytes) => {
                        let publication = self.publisher.publish(bytes);
                        tokio::pin!(publication);
                        tokio::select! {
                            result = &mut publication => result,
                            _ = ended.cancelled() => {
                                // A fast peer may already have completed. Give the broker a
                                // bounded opportunity to acknowledge the in-flight update.
                                match tokio::time::timeout(Duration::from_secs(3), publication).await {
                                    Ok(result) => result,
                                    Err(_) => Err(job_ended().into()),
                                }
                            }
                        }
                    }
                    Err(error) => Err(error.into()),
                };
                let _ = reply.send(result);
            }
        };
        let complete = async {
            tokio::select! {
                biased;
                why = self.signals.interrupted() => {
                    ended.cancel();
                    let _ = self.final_result.send(Err(why.error().into()));
                    self.address.cancel(self.publisher.as_ref(), why.reason()).await;
                }
                result = response => {
                    ended.cancel();
                    let _ = self.final_result.send(result.map_err(|_| disconnected().into()));
                }
            }
        };
        // The peer can finish in response to a progress request before the
        // publication reply reaches us. Acknowledge that in-flight publication;
        // stop accepting further requests as soon as the job ends.
        tokio::join!(requests, complete);
    }
}

impl Address {
    async fn cancel(&self, publisher: &dyn JobPublisher, reason: &str) {
        if let Ok(cancel) = wire::job_cancel(&self.source, &self.target, &self.job_id, reason) {
            // Socket loss can prevent delivery. A local timeout or cancellation
            // never waits for the peer to acknowledge cleanup.
            let _ = tokio::time::timeout(Duration::from_secs(3), publisher.publish(cancel)).await;
        }
    }
}

fn job_ended() -> io::Error {
    io::Error::new(io::ErrorKind::NotConnected, "remote job has ended")
}

struct Reply {
    ended: CancellationToken,
    final_response: oneshot::Sender<JobResponse>,
    updates: Option<UpdateSender>,
}

#[derive(Default)]
struct Routes {
    replies: HashMap<Address, Reply>,
    tasks: JoinSet<()>,
}

#[derive(Clone)]
pub(super) struct RequestedJobs {
    local: WorkerBus,
    remote: watch::Receiver<RemoteWorkers>,
    advertised: watch::Receiver<AdvertisedWorkers>,
    publisher: Arc<dyn JobPublisher>,
    routes: Arc<Mutex<Routes>>,
    closed: CancellationToken,
    capacity: Arc<Semaphore>,
}

impl RequestedJobs {
    pub fn new(
        local: WorkerBus,
        remote: watch::Receiver<RemoteWorkers>,
        advertised: watch::Receiver<AdvertisedWorkers>,
        publisher: Arc<dyn JobPublisher>,
        stop: &CancellationToken,
    ) -> Self {
        Self {
            local,
            remote,
            advertised,
            publisher,
            routes: Arc::default(),
            closed: stop.child_token(),
            capacity: Arc::new(Semaphore::new(64)),
        }
    }

    fn start(&self, job: Dispatch, updates: Option<UpdateSender>) -> io::Result<()> {
        let mut routes = self.routes.lock().unwrap();
        if self.closed.is_cancelled() {
            return Err(disconnected());
        }
        while routes.tasks.try_join_next().is_some() {}
        let address = job.address.clone();
        let (reply, response) = oneshot::channel();
        let ended = CancellationToken::new();
        routes.replies.insert(
            address.clone(),
            Reply {
                ended: ended.clone(),
                final_response: reply,
                updates,
            },
        );
        let registry = self.routes.clone();
        routes.tasks.spawn(async move {
            job.run(response, ended).await;
            registry.lock().unwrap().replies.remove(&address);
        });
        Ok(())
    }

    /// Consume requester-side publications; return other bus messages for the listener.
    pub(super) fn receive_reply(&self, message: wire::Message) -> Option<wire::Message> {
        match message {
            wire::Message::JobUpdate {
                source,
                target,
                job_id,
                urgent,
                update,
            } => {
                self.update(
                    &Address {
                        source: target,
                        target: source,
                        job_id,
                    },
                    JobUpdate { urgent, update },
                );
            }
            wire::Message::JobResponse {
                source,
                target,
                job_id,
                status,
                response,
            } => {
                // Reverse the response's addresses to match the original request.
                self.complete(
                    Address {
                        source: target,
                        target: source,
                        job_id,
                    },
                    JobResponse { status, response },
                );
            }
            other => return Some(other),
        }
        None
    }

    fn complete(&self, address: Address, response: JobResponse) {
        if let Some(reply) = self.routes.lock().unwrap().replies.remove(&address) {
            reply.ended.cancel();
            let _ = reply.final_response.send(response);
        }
    }

    fn update(&self, address: &Address, update: JobUpdate) {
        if let Some(sender) = self
            .routes
            .lock()
            .unwrap()
            .replies
            .get(address)
            .and_then(|reply| reply.updates.as_ref())
        {
            sender.send(update);
        }
    }

    pub async fn shutdown(&self) {
        let mut tasks = {
            let mut routes = self.routes.lock().unwrap();
            self.closed.cancel();
            std::mem::take(&mut routes.tasks)
        };
        while tasks.join_next().await.is_some() {}
        self.routes.lock().unwrap().replies.clear();
    }
}
