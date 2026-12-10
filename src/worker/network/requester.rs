// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    future::pending,
    sync::{Arc, Mutex},
    time::Duration,
};

use serde_json::{Map, Value};
use tokio::{
    sync::{mpsc, oneshot, watch, OwnedSemaphorePermit, Semaphore},
    task::JoinSet,
    time::Instant,
};
use tokio_util::sync::CancellationToken;

use super::bus::Transport;
use super::jobs::Address;
use super::progress::{JobUpdate, JobUpdates, UpdateSender};
use super::wire::{self, JobStatus};
use crate::utils::helpers::generate_unique_id;
use crate::worker::{BusError, Command, WorkerBus};

/// The workers each remote runner last advertised.
pub(super) type RemoteWorkers = BTreeMap<String, BTreeSet<String>>;
/// The local workers in the registry peers received last, by mailbox.
pub(super) type AdvertisedWorkers = BTreeMap<String, mpsc::WeakSender<Command>>;

type UpdateRequest = oneshot::Sender<Result<(), BusError>>;

/// How to run one remote job.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NetworkJobOptions {
    /// The request's arguments: an ordinary JSON object, or nothing.
    pub payload: Option<Map<String, Value>>,
    /// Time allowed for discovery, publication and the final response.
    pub timeout: Option<Duration>,
    /// Updates each progress lane holds for a job started with a
    /// subscription: 1 through 64.
    pub update_capacity: usize,
}

impl Default for NetworkJobOptions {
    fn default() -> Self {
        Self {
            payload: None,
            timeout: None,
            update_capacity: 64,
        }
    }
}

/// One normal final response from the addressed worker. All four Pipecat
/// terminal statuses retain their original optional response object.
#[derive(Debug, PartialEq, Eq)]
pub struct JobResponse {
    pub status: JobStatus,
    pub response: Option<Map<String, Value>>,
}

/// A single addressed remote job. Cancellation and dropping the handle both
/// attempt to notify the remote worker. Local cancellation resolves with
/// [`BusError::Cancelled`].
#[must_use = "dropping a remote job handle cancels the job"]
#[derive(Debug)]
pub struct NetworkJob {
    requests: mpsc::Sender<UpdateRequest>,
    id: String,
    cancel: CancellationToken,
    result: oneshot::Receiver<Result<JobResponse, BusError>>,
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
    pub async fn request_update(&self) -> Result<(), BusError> {
        if self.cancel.is_cancelled() || !self.result.is_empty() {
            return Err(BusError::JobEnded);
        }
        let (reply, received) = oneshot::channel();
        self.requests
            .send(reply)
            .await
            .map_err(|_| BusError::JobEnded)?;
        received.await.map_err(|_| BusError::JobEnded)?
    }

    pub async fn wait(mut self) -> Result<JobResponse, BusError> {
        (&mut self.result)
            .await
            .map_err(|_| BusError::Disconnected)?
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
        options: NetworkJobOptions,
    ) -> Result<NetworkJob, BusError> {
        self.dispatch_job(source, target, name, options, None).await
    }

    /// Start a remote job with an independent progress subscription. The
    /// update capacity applies per lane. Retrieve a count of discarded updates
    /// with JobUpdates::dropped when consumption falls behind.
    pub(super) async fn start_job_with_updates(
        &self,
        source: &str,
        target: &str,
        name: &str,
        options: NetworkJobOptions,
    ) -> Result<(NetworkJob, JobUpdates), BusError> {
        let (sender, updates) = UpdateSender::channel(options.update_capacity)?;
        let job = self
            .dispatch_job(source, target, name, options, Some(sender))
            .await?;
        Ok((job, updates))
    }

    async fn dispatch_job(
        &self,
        source: &str,
        target: &str,
        name: &str,
        options: NetworkJobOptions,
        updates: Option<UpdateSender>,
    ) -> Result<NetworkJob, BusError> {
        let deadline = options
            .timeout
            .map(|duration| {
                Instant::now()
                    .checked_add(duration)
                    .ok_or(BusError::InvalidTimeout)
            })
            .transpose()?;
        let source_route = self.local.route(source)?;
        if !source_route.ready {
            return Err(BusError::SourceNotReady(source.into()));
        }
        if self.local.route(target).is_ok() {
            return Err(BusError::LocalTarget(target.into()));
        }
        let address = Address {
            source: source.into(),
            target: target.into(),
            job_id: generate_unique_id(&self.local.runner),
        };
        let request = wire::job_request(source, target, &address.job_id, name, options.payload)?;
        // Every admitted request must fit its corresponding cancellation envelope.
        wire::job_cancel(source, target, &address.job_id, "requester disconnected")?;
        let permit = self
            .capacity
            .clone()
            .try_acquire_owned()
            .map_err(|_| BusError::AtCapacity)?;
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
                    drop(ready.map_err(|_| BusError::Disconnected)?);
                }
                _ = self.local.wait_for_worker(target) => {
                    return Err(BusError::LocalTarget(target.into()));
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
                .map_err(|_| BusError::Disconnected)?;
            Ok::<(), BusError>(())
        };
        tokio::select! {
            biased;
            reason = signals.interrupted() => return Err(reason.into()),
            result = ready => result?,
        }
        self.remote
            .has_changed()
            .map_err(|_| BusError::Disconnected)?;
        if self.local.route(target).is_ok() {
            return Err(BusError::LocalTarget(target.into()));
        }
        let runners = self
            .remote
            .borrow()
            .values()
            .filter(|workers| workers.contains(target))
            .count();
        if runners != 1 {
            return Err(BusError::AmbiguousTarget {
                target: target.into(),
                runners,
            });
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
        ack.await.map_err(|_| BusError::Disconnected)??;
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

impl From<Interruption> for BusError {
    fn from(interruption: Interruption) -> Self {
        match interruption {
            Interruption::Timeout => Self::JobTimeout,
            Interruption::Cancel => Self::Cancelled,
            Interruption::Disconnected => Self::Disconnected,
            Interruption::OwnerStopped => Self::SourceStopped,
        }
    }
}

impl Interruption {
    /// The text sent to the remote worker with the cancellation.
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
    accepted: oneshot::Sender<Result<(), BusError>>,
    final_result: oneshot::Sender<Result<JobResponse, BusError>>,
    publisher: Arc<dyn Transport>,
    _permit: OwnedSemaphorePermit,
}

impl Dispatch {
    async fn run(mut self, response: oneshot::Receiver<JobResponse>, ended: CancellationToken) {
        let sent: Result<(), (BusError, &str)> = tokio::select! {
            biased;
            why = self.signals.interrupted() => Err((why.into(), why.reason())),
            result = self.publisher.publish(&self.request) => {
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
                        let publication = self.publisher.publish(&bytes);
                        tokio::pin!(publication);
                        tokio::select! {
                            result = &mut publication => result,
                            _ = ended.cancelled() => {
                                // A fast peer may already have completed. Give the broker a
                                // bounded opportunity to acknowledge the in-flight update.
                                match tokio::time::timeout(Duration::from_secs(3), publication).await {
                                    Ok(result) => result,
                                    Err(_) => Err(BusError::JobEnded),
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
                    let _ = self.final_result.send(Err(why.into()));
                    self.address.cancel(self.publisher.as_ref(), why.reason()).await;
                }
                result = response => {
                    ended.cancel();
                    let _ = self.final_result.send(result.map_err(|_| BusError::Disconnected));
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
    async fn cancel(&self, publisher: &dyn Transport, reason: &str) {
        if let Ok(cancel) = wire::job_cancel(&self.source, &self.target, &self.job_id, reason) {
            // Socket loss can prevent delivery. A local timeout or cancellation
            // never waits for the peer to acknowledge cleanup.
            let _ = tokio::time::timeout(Duration::from_secs(3), publisher.publish(&cancel)).await;
        }
    }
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
    publisher: Arc<dyn Transport>,
    routes: Arc<Mutex<Routes>>,
    closed: CancellationToken,
    capacity: Arc<Semaphore>,
}

impl RequestedJobs {
    pub fn new(
        local: WorkerBus,
        remote: watch::Receiver<RemoteWorkers>,
        advertised: watch::Receiver<AdvertisedWorkers>,
        publisher: Arc<dyn Transport>,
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

    fn start(&self, job: Dispatch, updates: Option<UpdateSender>) -> Result<(), BusError> {
        let mut routes = self.routes.lock().unwrap();
        if self.closed.is_cancelled() {
            return Err(BusError::Disconnected);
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
