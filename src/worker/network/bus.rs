// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! The part of a network worker bus that does not depend on its broker.

use std::{collections::BTreeMap, sync::Arc, time::Duration};

use async_trait::async_trait;
use tokio::{
    sync::{mpsc, watch, Mutex},
    task::JoinHandle,
};
use tokio_util::sync::CancellationToken;

use super::jobs::{Address, RemoteJobs};
use super::progress::JobUpdates;
use super::requester::{
    AdvertisedWorkers, NetworkJob, NetworkJobOptions, RemoteWorkers, RequestedJobs,
};
use super::wire;
use crate::frames::{FrameEnum, TextFrame};
use crate::processors::FrameDirection;
use crate::worker::backend::{BackendError, BackendSession};
use crate::worker::{BusError, Command, WorkerBus, WorkerReadyData};

/// What a local worker must have done before it may address a remote one.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum SourceAdmission {
    /// The source is registered on the local bus.
    Registered,
    /// The source is ready and peers have been sent a registry naming it.
    Advertised,
}

/// The broker operations a [`NetworkBus`] needs.
#[async_trait]
pub trait Transport: Send + Sync + 'static {
    /// Hand one encoded envelope to the broker for every other runner.
    async fn publish(&self, payload: &[u8]) -> Result<(), BusError>;

    fn source_admission(&self) -> SourceAdmission;

    /// Tell peers that `runner` has left, once its listener has ended.
    async fn withdraw(&self, runner: &str) -> Result<(), BusError>;
}

/// One runner's connection to its broker and the registry it last published.
pub(super) struct Link<T> {
    pub(super) local: WorkerBus,
    pub(super) transport: Arc<T>,
    /// Held across a registry publication so that the recorded registry is
    /// always the one peers received last.
    advertised: Mutex<watch::Sender<AdvertisedWorkers>>,
}

impl<T: Transport> Link<T> {
    /// Publish the ready local workers and record their mailboxes.
    pub(super) async fn advertise(&self) -> Result<(), BusError> {
        let advertised = self.advertised.lock().await;
        let (workers, mailboxes): (Vec<_>, AdvertisedWorkers) = self
            .local
            .directory
            .lock()
            .unwrap()
            .routes
            .iter()
            .filter(|(_, route)| route.ready)
            .map(|(name, route)| {
                (
                    (name.clone(), route.activation.borrow().is_active()),
                    (name.clone(), route.commands.downgrade()),
                )
            })
            .unzip();
        self.transport
            .publish(&wire::snapshot(&self.local.runner, workers)?)
            .await?;
        advertised.send_replace(mailboxes);
        Ok(())
    }

    async fn has_advertised(&self, worker: &str, mailbox: &mpsc::Sender<Command>) -> bool {
        self.advertised
            .lock()
            .await
            .borrow()
            .get(worker)
            .and_then(mpsc::WeakSender::upgrade)
            .is_some_and(|advertised| advertised.same_channel(mailbox))
    }
}

/// The handles an application-facing bus keeps while its listener runs.
pub(super) struct Endpoint<T> {
    pub(super) link: Arc<Link<T>>,
    requested: RequestedJobs,
    remote: watch::Receiver<RemoteWorkers>,
}

/// Create the two halves of a bus: the handles for callers and the state its
/// listener drives. Cancelling `stop` fails the outgoing jobs.
pub(super) fn open<T: Transport>(
    local: WorkerBus,
    transport: T,
    stop: &CancellationToken,
) -> (Endpoint<T>, Session<T>) {
    let (published, advertised) = watch::channel(BTreeMap::new());
    let (updates, remote) = watch::channel(BTreeMap::new());
    let transport = Arc::new(transport);
    let link = Arc::new(Link {
        local: local.clone(),
        transport: transport.clone(),
        advertised: Mutex::new(published),
    });
    let requested = RequestedJobs::new(local, remote.clone(), advertised, transport, stop);
    let session = Session {
        link: link.clone(),
        remote: updates,
        jobs: RemoteJobs::default(),
        requested: requested.clone(),
    };
    let endpoint = Endpoint {
        link,
        requested,
        remote,
    };
    (endpoint, session)
}

/// What the listener still has to do with a received message.
pub(super) enum Inbound {
    Handled,
    /// Deliver a frame to the mailbox that owned `target` when it arrived.
    Frame {
        target: String,
        mailbox: mpsc::Sender<Command>,
        frame: Box<FrameEnum>,
        direction: FrameDirection,
    },
    /// Publish this immediate answer to a job request.
    Reply(Vec<u8>),
}

/// The listener's view of a bus: known peers and the jobs running for them.
pub(super) struct Session<T> {
    pub link: Arc<Link<T>>,
    remote: watch::Sender<RemoteWorkers>,
    pub jobs: RemoteJobs,
    requested: RequestedJobs,
}

impl<T: Transport> Session<T> {
    fn is_remote(&self, name: &str) -> bool {
        self.link.local.route(name).is_err()
            && self
                .remote
                .borrow()
                .values()
                .any(|workers| workers.contains(name))
    }

    fn is_peer(&self, runner: &str) -> bool {
        runner != self.link.local.runner.as_ref()
    }

    /// Apply one decoded message. A runner seen for the first time is sent the
    /// local registry before requesters learn of its workers, so that it
    /// already knows the sources of the requests that follow.
    pub async fn receive(&mut self, message: wire::Message) -> Result<Inbound, BusError> {
        let Some(message) = self.requested.receive_reply(message) else {
            return Ok(Inbound::Handled);
        };
        let local = &self.link.local;
        match message {
            wire::Message::Snapshot { runner, workers } if self.is_peer(&runner) => {
                let introduce = self
                    .remote
                    .borrow()
                    .get(&runner)
                    .is_none_or(|previous| previous.is_empty() && !workers.is_empty());
                if introduce {
                    self.link.advertise().await?;
                }
                self.remote.send_if_modified(|known| {
                    let workers = workers.into_iter().collect();
                    if known.get(&runner) == Some(&workers) {
                        return false;
                    }
                    known.insert(runner, workers);
                    true
                });
            }
            wire::Message::Ready { runner, worker } if self.is_peer(&runner) => {
                let introduce = !self.remote.borrow().contains_key(&runner);
                if introduce {
                    self.link.advertise().await?;
                }
                self.remote
                    .send_if_modified(|known| known.entry(runner).or_default().insert(worker));
            }
            // A broker may echo this runner's own publications, and an imported
            // frame is never forwarded to another runner.
            wire::Message::Frame {
                source,
                target,
                frame,
                direction,
            } if self.is_remote(&source) => {
                if let Ok(route) = local.route(&target) {
                    return Ok(Inbound::Frame {
                        target,
                        mailbox: route.commands,
                        frame,
                        direction,
                    });
                }
            }
            wire::Message::JobRequest {
                source,
                target,
                job_id,
                job_name,
                payload,
            } if self.is_remote(&source)
                && local
                    .route(&target)
                    .is_ok_and(|route| route.ready && route.activation.borrow().is_active()) =>
            {
                let address = Address {
                    source,
                    target,
                    job_id,
                };
                if let Some(rejection) =
                    self.jobs
                        .start(local, address, job_name.as_deref(), payload)
                {
                    return Ok(Inbound::Reply(rejection));
                }
            }
            wire::Message::JobUpdateRequest {
                source,
                target,
                job_id,
            } => self.jobs.request_update(&Address {
                source,
                target,
                job_id,
            }),
            // The reason is informational. Only the tuple of an admitted
            // request is matched, even after its runner has withdrawn.
            wire::Message::JobCancel {
                source,
                target,
                job_id,
                reason,
            } => {
                tracing::debug!(%source, %target, %job_id, ?reason, "remote job cancellation");
                self.jobs.cancel(
                    local,
                    &Address {
                        source,
                        target,
                        job_id,
                    },
                );
            }
            _ => {}
        }
        Ok(Inbound::Handled)
    }

    /// Forget every peer, fail the outgoing jobs and cancel the imported ones.
    /// Returns the final responses that remain to be published.
    pub async fn close(self) -> Vec<Vec<u8>> {
        let Self {
            link,
            remote,
            mut jobs,
            requested,
        } = self;
        remote.send_replace(RemoteWorkers::new());
        // Waiters for a remote worker learn at once that the bus has stopped.
        drop(remote);
        let (finals, ()) = tokio::join!(jobs.drain(&link.local), requested.shutdown());
        finals
    }
}

/// A local [`WorkerBus`] joined to the runners that share a broker with it.
///
/// Every runner on one channel needs a distinct runner name and distinct
/// worker names. Dropping the bus stops its listener without waiting for it.
pub struct NetworkBus<T: Transport> {
    endpoint: Endpoint<T>,
    stop: CancellationToken,
    listener: Option<JoinHandle<Result<(), BusError>>>,
}

impl<T: Transport> NetworkBus<T> {
    pub(super) fn new(
        endpoint: Endpoint<T>,
        stop: CancellationToken,
        listener: JoinHandle<Result<(), BusError>>,
    ) -> Self {
        Self {
            endpoint,
            stop,
            listener: Some(listener),
        }
    }

    pub fn local(&self) -> &WorkerBus {
        &self.endpoint.link.local
    }

    /// Current local registrations and the most recent advertisements by remote runners.
    pub fn ready_workers(&self) -> Vec<WorkerReadyData> {
        let mut ready = self.local().ready_workers();
        let remote = &self.endpoint.remote;
        if remote.has_changed().is_ok() {
            for (runner, workers) in remote.borrow().iter() {
                ready.extend(workers.iter().map(|name| WorkerReadyData {
                    worker_name: name.clone(),
                    runner: runner.clone(),
                }));
            }
        }
        ready
    }

    /// Wait for a registration on either side. Readiness is independent of activation.
    pub async fn wait_for_worker(&self, name: &str) -> Result<WorkerReadyData, BusError> {
        let mut remote = self.endpoint.remote.clone();
        let local = self.local().wait_for_worker(name);
        tokio::pin!(local);
        loop {
            if let Some(ready) = self
                .local()
                .ready_workers()
                .into_iter()
                .find(|worker| worker.worker_name == name)
            {
                return Ok(ready);
            }
            remote.has_changed().map_err(|_| BusError::Disconnected)?;
            if let Some((runner, _)) = remote
                .borrow_and_update()
                .iter()
                .find(|(_, workers)| workers.contains(name))
            {
                return Ok(WorkerReadyData {
                    worker_name: name.to_owned(),
                    runner: runner.clone(),
                });
            }
            tokio::select! {
                ready = &mut local => return Ok(ready?),
                changed = remote.changed() => changed.map_err(|_| BusError::Disconnected)?,
            }
        }
    }

    /// Deliver one text frame to a local worker or publish it to a discovered
    /// remote worker. See [`queue_frame`](Self::queue_frame).
    pub async fn queue_text(
        &self,
        source: &str,
        target: &str,
        frame: TextFrame,
        direction: FrameDirection,
    ) -> Result<(), BusError> {
        self.queue_frame(source, target, frame.into(), direction)
            .await
    }

    /// Route locally or publish an addressed TextFrame, LLMTextFrame, or
    /// LLMFullResponseStart/EndFrame to a discovered remote worker. Success
    /// means the broker accepted the message, not that a remote pipeline
    /// consumed it.
    pub async fn queue_frame(
        &self,
        source: &str,
        target: &str,
        frame: FrameEnum,
        direction: FrameDirection,
    ) -> Result<(), BusError> {
        let link = &self.endpoint.link;
        let local = &link.local;
        let admission = link.transport.source_admission();
        let registration = local.route(source)?;
        if admission == SourceAdmission::Advertised && !registration.ready {
            return Err(BusError::SourceNotReady(source.into()));
        }
        if local.route(target).is_ok() {
            return Ok(local.queue_frame(target, frame, direction).await?);
        }
        let remote = &self.endpoint.remote;
        remote.has_changed().map_err(|_| BusError::Disconnected)?;
        let runners = remote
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
        if admission == SourceAdmission::Advertised {
            if !link.has_advertised(source, &registration.commands).await {
                link.advertise().await?;
            }
            if !local
                .route(source)?
                .commands
                .same_channel(&registration.commands)
            {
                return Err(BusError::SourceReplaced(source.into()));
            }
        }
        link.transport
            .publish(&wire::frame(source, target, &frame, direction)?)
            .await
    }

    /// Publish a named request from a ready local source and await one distinct remote
    /// target. The timeout includes discovery, publication and the final response.
    /// Each bus admits up to 64 outgoing jobs, including discovery waits.
    pub async fn start_job(
        &self,
        source: &str,
        target: &str,
        name: &str,
        options: NetworkJobOptions,
    ) -> Result<NetworkJob, BusError> {
        self.endpoint
            .requested
            .start_job(source, target, name, options)
            .await
    }

    /// Start a named job and subscribe to its ordinary and urgent progress.
    /// Each progress lane holds `options.update_capacity` updates.
    pub async fn start_job_with_updates(
        &self,
        source: &str,
        target: &str,
        name: &str,
        options: NetworkJobOptions,
    ) -> Result<(NetworkJob, JobUpdates), BusError> {
        self.endpoint
            .requested
            .start_job_with_updates(source, target, name, options)
            .await
    }

    /// Attach this local frontend to a remote Pipecat backend worker. The deadline
    /// covers the handshake and each short message, independently of session lifetime.
    pub async fn attach_backend(
        &self,
        source: &str,
        target: &str,
        timeout: Option<Duration>,
    ) -> Result<BackendSession, BackendError> {
        super::backend::attach(self.endpoint.requested.clone(), source, target, timeout).await
    }

    /// Stop listening and wait for the listener's cleanup: imported jobs are
    /// cancelled and their final responses published, outgoing jobs fail, and
    /// peers are told that this runner has left.
    pub async fn shutdown(mut self) -> Result<(), BusError> {
        self.stop.cancel();
        let result = self.listener.take().expect("owned listener").await?;
        let link = &self.endpoint.link;
        link.transport.withdraw(&link.local.runner).await?;
        result
    }
}

impl<T: Transport> Drop for NetworkBus<T> {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pipeline::ChannelPipeline;
    use crate::worker::{WorkerError, WorkerOptions};
    use serde_json::Value;

    /// A broker that only remembers what it was asked to publish.
    struct Recorder {
        admission: SourceAdmission,
        published: std::sync::Mutex<Vec<Vec<u8>>>,
    }

    #[async_trait]
    impl Transport for Recorder {
        async fn publish(&self, payload: &[u8]) -> Result<(), BusError> {
            self.published.lock().unwrap().push(payload.to_vec());
            Ok(())
        }

        fn source_admission(&self) -> SourceAdmission {
            self.admission
        }

        async fn withdraw(&self, _runner: &str) -> Result<(), BusError> {
            Ok(())
        }
    }

    impl Recorder {
        /// The message classes published since the last call, in order.
        fn take_kinds(&self) -> Vec<String> {
            std::mem::take(&mut *self.published.lock().unwrap())
                .iter()
                .map(|raw| {
                    let envelope: Value = serde_json::from_slice(raw).unwrap();
                    let class = envelope["__type__"].as_str().unwrap();
                    class.rsplit('.').next().unwrap().to_owned()
                })
                .collect()
        }
    }

    fn text(source: &str, target: &str) -> wire::Message {
        let frame = TextFrame::new("hello").into();
        let raw = wire::frame(source, target, &frame, FrameDirection::Downstream).unwrap();
        wire::decode(&raw).unwrap()
    }

    fn snapshot(runner: &str, workers: &[&str]) -> wire::Message {
        let workers = workers.iter().map(|name| ((*name).to_owned(), true));
        wire::decode(&wire::snapshot(runner, workers.collect()).unwrap()).unwrap()
    }

    #[tokio::test]
    async fn frames_follow_discovery_and_each_transports_source_admission() {
        for admission in [SourceAdmission::Registered, SourceAdmission::Advertised] {
            let local = WorkerBus::new("here");
            let start = |name: &'static str| {
                let options = WorkerOptions::default();
                local.start(name, ChannelPipeline::new(vec![]), options)
            };
            let mut source = start("source").unwrap();
            source.wait_ready().await.unwrap();
            let stop = CancellationToken::new();
            let recorder = Recorder {
                admission,
                published: Default::default(),
            };
            let (endpoint, mut session) = open(local.clone(), recorder, &stop);
            let broker = endpoint.link.transport.clone();
            let bus = NetworkBus::new(endpoint, stop, tokio::spawn(async { Ok(()) }));
            let send = |from: &'static str, to: &'static str| {
                bus.queue_text(from, to, TextFrame::new("hi"), FrameDirection::Downstream)
            };

            assert!(matches!(
                send("ghost", "far").await,
                Err(BusError::Worker(WorkerError::Unavailable(name))) if name == "ghost"
            ));
            assert!(matches!(
                send("source", "far").await,
                Err(BusError::AmbiguousTarget { target, runners: 0 }) if target == "far"
            ));
            assert!(broker.take_kinds().is_empty());

            // A new runner is introduced to the local registry exactly once,
            // and this runner's own echoed snapshot adds nothing.
            for _ in 0..2 {
                let received = session.receive(snapshot("there", &["far"])).await;
                assert!(matches!(received, Ok(Inbound::Handled)));
            }
            let echoed = session.receive(snapshot("here", &["source"])).await;
            assert!(matches!(echoed, Ok(Inbound::Handled)));
            assert_eq!(broker.take_kinds(), ["BusWorkerRegistryMessage"]);
            assert_eq!(bus.wait_for_worker("far").await.unwrap().runner, "there");
            let mut ready = bus.ready_workers();
            ready.sort_by(|a, b| a.worker_name.cmp(&b.worker_name));
            let ready: Vec<_> = ready
                .iter()
                .map(|worker| (worker.worker_name.as_str(), worker.runner.as_str()))
                .collect();
            assert_eq!(ready, [("far", "there"), ("source", "here")]);

            send("source", "far").await.unwrap();
            assert_eq!(broker.take_kinds(), ["BusFrameMessage"]);

            // A worker that became ready after the last registry was published
            // is announced before its first frame only where peers require it.
            let mut late = start("late").unwrap();
            late.wait_ready().await.unwrap();
            send("late", "far").await.unwrap();
            let expected: &[&str] = match admission {
                SourceAdmission::Registered => &["BusFrameMessage"],
                SourceAdmission::Advertised => &["BusWorkerRegistryMessage", "BusFrameMessage"],
            };
            assert_eq!(broker.take_kinds(), expected);
            send("late", "far").await.unwrap();
            assert_eq!(broker.take_kinds(), ["BusFrameMessage"]);

            // Only a frame from a known remote worker reaches a local mailbox.
            let delivered = session.receive(text("far", "source")).await;
            assert!(matches!(
                delivered,
                Ok(Inbound::Frame { ref target, .. }) if target == "source"
            ));
            for (from, to) in [
                ("source", "late"),
                ("stranger", "source"),
                ("far", "nobody"),
            ] {
                let ignored = session.receive(text(from, to)).await;
                assert!(matches!(ignored, Ok(Inbound::Handled)), "{from} to {to}");
            }

            assert!(session.close().await.is_empty());
            assert!(matches!(
                bus.wait_for_worker("nobody").await,
                Err(BusError::Disconnected)
            ));
            assert!(matches!(
                send("source", "far").await,
                Err(BusError::Disconnected)
            ));
            assert_eq!(bus.ready_workers().len(), 2);
            bus.shutdown().await.unwrap();
            for (name, worker) in [("source", source), ("late", late)] {
                local.end(name).await.unwrap();
                worker.join().await.unwrap();
            }
        }
    }
}
