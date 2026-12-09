// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! Pipecat 1.18 Redis pub/sub worker discovery, addressed text and LLM responses, and
//! named jobs. Each adapter supports 64 incoming and 64 outgoing jobs.
//! The requester supplies the timeout and sends addressed cancellation.
//! Named jobs support solicited and unsolicited ordinary or urgent progress.
//! An imported job keeps up to 64 unanswered update requests.
//! Incoming frames retain wire order across full local mailboxes. Up to 64
//! frames can await delivery; further arrivals are rejected and logged.
//! Every runner on a shared channel must use a distinct runner and worker name.
//! Use a trusted channel/Redis ACL and TLS for remote endpoints. Redis pub/sub
//! has no replay; peer loss without a final snapshot can leave stale names.

use super::{network_jobs as jobs, network_wire as wire};

pub use super::network_progress::{JobUpdate as RedisJobUpdate, JobUpdates as RedisJobUpdates};
use super::network_requester::{AdvertisedWorkers, JobPublisher, RemoteWorkers, RequestedJobs};
pub use super::network_requester::{JobResponse as RedisJobResponse, NetworkJob as RedisJob};
pub use wire::JobStatus as RedisJobStatus;

use jobs::{Address, RemoteJobs};

use std::{
    collections::{BTreeMap, VecDeque},
    io,
    sync::Arc,
    time::Duration,
};

use futures_util::{future::BoxFuture, FutureExt, StreamExt};
use redis::{
    aio::{MultiplexedConnection, PubSub},
    AsyncCommands,
};
use tokio::{
    sync::{mpsc, watch},
    task::JoinHandle,
    time::timeout,
};
use tokio_util::sync::CancellationToken;

use super::{Command, WorkerBus, WorkerReadyData};
use crate::pipeline::DirectedFrame;
use crate::{
    frames::{FrameEnum, TextFrame},
    processors::FrameDirection,
};

pub type RedisWorkerError = Box<dyn std::error::Error + Send + Sync>;
struct ChannelPublisher {
    connection: MultiplexedConnection,
    channel: String,
}

#[async_trait::async_trait]
impl JobPublisher for ChannelPublisher {
    async fn publish(&self, payload: Vec<u8>) -> Result<(), RedisWorkerError> {
        let _: usize = self
            .connection
            .clone()
            .publish(&self.channel, payload)
            .await?;
        Ok(())
    }
}

fn disconnected() -> io::Error {
    io::Error::new(
        io::ErrorKind::NotConnected,
        "Redis worker subscription ended",
    )
}

/// Hosts an existing local bus on a Redis channel. It subscribes before
/// advertising local readiness and reconciles remote runner snapshots.
pub struct RedisWorkerBus {
    local: WorkerBus,
    channel: String,
    connection: MultiplexedConnection,
    remote: watch::Receiver<RemoteWorkers>,
    stop: CancellationToken,
    listener: Option<JoinHandle<Result<(), RedisWorkerError>>>,
    requested: RequestedJobs,
}

impl RedisWorkerBus {
    /// Attach this local frontend to a remote Pipecat backend worker. The deadline
    /// covers the handshake and each short message, independently of session lifetime.
    pub async fn attach_backend(
        &self,
        source: &str,
        target: &str,
        timeout: Option<Duration>,
    ) -> Result<super::backend::BackendSession, super::backend::BackendError> {
        super::backend::BackendSession::network(self.requested.clone(), source, target, timeout)
            .await
    }

    /// Connect and subscribe. Both redis:// and certificate-verified rediss://
    /// URLs are supported by the native TLS client.
    pub async fn connect(
        local: WorkerBus,
        url: &str,
        channel: &str,
    ) -> Result<Self, RedisWorkerError> {
        if channel.is_empty() || local.runner.is_empty() {
            return Err("runner and Redis channel must be nonempty".into());
        }
        let client = redis::Client::open(url)?;
        let (connection, mut subscriber) = timeout(Duration::from_secs(10), async {
            let mut subscriber = client.get_async_pubsub().await?;
            subscriber.subscribe(channel).await?;
            let connection = client.get_multiplexed_async_connection().await?;
            Ok::<_, redis::RedisError>((connection, subscriber))
        })
        .await??;
        let mut publisher = connection.clone();
        let changes = local.registry_changes.subscribe();
        let (published, advertised) = watch::channel(BTreeMap::new());
        publish_registry(&mut publisher, channel, &local, &published).await?;
        let (updates, remote) = watch::channel(BTreeMap::new());
        let stop = CancellationToken::new();
        let cancelled = stop.clone();
        let local_bus = local.clone();
        let topic = channel.to_owned();
        let requested = RequestedJobs::new(
            local.clone(),
            remote.clone(),
            advertised,
            Arc::new(ChannelPublisher {
                connection: connection.clone(),
                channel: channel.into(),
            }),
            &stop,
        );
        let outgoing = requested.clone();
        let listener = tokio::spawn(async move {
            let mut service = Listener {
                bus: &local_bus,
                channel: &topic,
                publisher: &mut publisher,
                updates: &updates,
                published: &published,
                stop: &cancelled,
                jobs: RemoteJobs::default(),
                requested: &outgoing,
                frames: FrameQueue::default(),
            };
            let result = service.listen(&mut subscriber, changes).await;
            updates.send_replace(BTreeMap::new());
            let (responses, ()) = tokio::join!(service.jobs.drain(&local_bus), outgoing.shutdown());
            if result.is_ok() {
                let finish = async {
                    for response in responses {
                        let _: usize = service.publisher.publish(&topic, response).await?;
                    }
                    subscriber.unsubscribe(&topic).await
                };
                let (published, frames) = tokio::join!(
                    timeout(Duration::from_secs(3), finish),
                    timeout(Duration::from_secs(3), service.frames.drain()),
                );
                published??;
                frames.map_err(|_| {
                    io::Error::new(
                        io::ErrorKind::TimedOut,
                        "local frame mailbox did not drain before shutdown",
                    )
                })?;
            }
            result
        });
        Ok(Self {
            local,
            channel: channel.into(),
            connection,
            remote,
            stop,
            listener: Some(listener),
            requested,
        })
    }

    pub fn local(&self) -> &WorkerBus {
        &self.local
    }

    /// Current local registrations and the most recent advertisements by remote runners.
    pub fn ready_workers(&self) -> Vec<WorkerReadyData> {
        let mut result = self.local.ready_workers();
        if self.remote.has_changed().is_ok() {
            for (runner, workers) in self.remote.borrow().iter() {
                result.extend(workers.iter().map(|name| WorkerReadyData {
                    worker_name: name.clone(),
                    runner: runner.clone(),
                }));
            }
        }
        result
    }

    /// Wait for a registration on either side. Readiness is independent of activation.
    pub async fn wait_for_worker(&self, name: &str) -> Result<WorkerReadyData, RedisWorkerError> {
        let mut remote = self.remote.clone();
        let local = self.local.wait_for_worker(name);
        tokio::pin!(local);
        loop {
            if self
                .local
                .directory
                .lock()
                .unwrap()
                .routes
                .get(name)
                .is_some_and(|r| r.ready)
            {
                return Ok(WorkerReadyData {
                    runner: self.local.runner.to_string(),
                    worker_name: name.to_owned(),
                });
            }
            remote.has_changed().map_err(|_| disconnected())?;
            if let Some((runner, _)) = remote
                .borrow_and_update()
                .iter()
                .find(|(_, workers)| workers.contains(name))
            {
                return Ok(WorkerReadyData {
                    worker_name: name.into(),
                    runner: runner.clone(),
                });
            }
            tokio::select! {
                result=&mut local=>return Ok(result?),
                result=remote.changed()=>result.map_err(|_|disconnected())?,
            }
        }
    }

    /// Deliver one text frame to a local worker or publish it to a discovered
    /// remote worker. A successful PUBLISH confirms Redis accepted the message;
    /// pub/sub does not acknowledge consumption by a remote pipeline.
    pub async fn queue_text(
        &self,
        source: &str,
        target: &str,
        frame: TextFrame,
        direction: FrameDirection,
    ) -> Result<(), RedisWorkerError> {
        self.queue_frame(source, target, frame.into(), direction)
            .await
    }

    /// Route locally or publish an addressed TextFrame, LLMTextFrame, or
    /// LLMFullResponseStart/EndFrame to a discovered remote worker.
    pub async fn queue_frame(
        &self,
        source: &str,
        target: &str,
        frame: FrameEnum,
        direction: FrameDirection,
    ) -> Result<(), RedisWorkerError> {
        if self.local.route(source).is_err() {
            return Err(format!("unknown local source worker: {source}").into());
        }
        if self.local.route(target).is_ok() {
            return Ok(self.local.queue_frame(target, frame, direction).await?);
        }
        self.remote.has_changed().map_err(|_| disconnected())?;
        let owners = self
            .remote
            .borrow()
            .values()
            .filter(|workers| workers.contains(target))
            .count();
        if owners != 1 {
            return Err(
                format!("expected one remote runner advertising {target}; found {owners}").into(),
            );
        }
        let data = wire::frame(source, target, &frame, direction)?;
        let _: usize = self.connection.clone().publish(&self.channel, data).await?;
        Ok(())
    }

    /// Publish a named request from a ready local source and await one distinct remote
    /// target. The timeout includes discovery, publication and the final response.
    /// Each adapter admits up to 64 outgoing jobs, including discovery waits.
    pub async fn start_job(
        &self,
        source: &str,
        target: &str,
        name: &str,
        payload: Option<serde_json::Map<String, serde_json::Value>>,
        timeout: Option<Duration>,
    ) -> Result<RedisJob, RedisWorkerError> {
        self.requested
            .start_job(source, target, name, payload, timeout)
            .await
    }

    /// Start a named job and subscribe to ordinary and urgent progress. Each
    /// progress lane holds 1 to 64 updates as specified by capacity.
    pub async fn start_job_with_updates(
        &self,
        source: &str,
        target: &str,
        name: &str,
        payload: Option<serde_json::Map<String, serde_json::Value>>,
        timeout: Option<Duration>,
        capacity: usize,
    ) -> Result<(RedisJob, RedisJobUpdates), RedisWorkerError> {
        self.requested
            .start_job_with_updates(source, target, name, payload, timeout, capacity)
            .await
    }

    /// Cancel and reap imported jobs, publish their final responses, unsubscribe,
    /// advertise an empty snapshot, and release both Redis connections. Allow up
    /// to three seconds for queued frames to enter local mailboxes on graceful shutdown.
    /// Rust peers reconcile removals; Python 1.18 retains already registered names.
    /// Dropping the handle stops listening without awaiting delivery of a final snapshot.
    pub async fn shutdown(mut self) -> Result<(), RedisWorkerError> {
        self.stop.cancel();
        let result = self.listener.take().expect("owned listener").await?;
        let payload = wire::snapshot(&self.local.runner, vec![])?;
        let _: usize = timeout(
            Duration::from_secs(3),
            self.connection.publish(&self.channel, payload),
        )
        .await??;
        result
    }
}

impl Drop for RedisWorkerBus {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

async fn publish_registry(
    connection: &mut MultiplexedConnection,
    channel: &str,
    bus: &WorkerBus,
    published: &watch::Sender<AdvertisedWorkers>,
) -> Result<(), RedisWorkerError> {
    let (workers, advertised): (Vec<_>, AdvertisedWorkers) = bus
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
    let payload = wire::snapshot(&bus.runner, workers)?;
    let _: usize = connection.publish(channel, payload).await?;
    published.send_replace(advertised);
    Ok(())
}

struct Listener<'a> {
    bus: &'a WorkerBus,
    channel: &'a str,
    publisher: &'a mut MultiplexedConnection,
    updates: &'a watch::Sender<RemoteWorkers>,
    published: &'a watch::Sender<AdvertisedWorkers>,
    stop: &'a CancellationToken,
    jobs: RemoteJobs,
    requested: &'a RequestedJobs,
    frames: FrameQueue,
}

impl Listener<'_> {
    async fn listen(
        &mut self,
        subscriber: &mut PubSub,
        mut changes: watch::Receiver<()>,
    ) -> Result<(), RedisWorkerError> {
        let mut messages = subscriber.on_message();
        loop {
            let message = tokio::select! {
                () = self.frames.advance(), if !self.frames.pending.is_empty() => continue,
                _ = self.stop.cancelled() => return Ok(()),
                Some(response) = self.jobs.next(), if !self.jobs.is_empty() => {
                    // Finish an accepted PUBLISH before honoring graceful shutdown.
                    let _: usize = self.publisher.publish(self.channel, response).await?;
                    continue;
                }
                change = changes.changed() => {
                    change?;
                    publish_registry(self.publisher, self.channel, self.bus, self.published).await?;
                    continue;
                }
                message = messages.next() => message.ok_or_else(disconnected)?,
            };
            if let Some(message) = wire::decode(message.get_payload_bytes()) {
                self.handle(message).await?;
            }
        }
    }

    fn is_remote_source(&self, source: &str) -> bool {
        self.bus.route(source).is_err()
            && self
                .updates
                .borrow()
                .values()
                .any(|workers| workers.contains(source))
    }

    async fn handle(&mut self, message: wire::Message) -> Result<(), RedisWorkerError> {
        let Some(message) = self.requested.receive_reply(message) else {
            return Ok(());
        };
        match message {
            wire::Message::Snapshot { runner, workers }
                if runner.as_str() != self.bus.runner.as_ref() =>
            {
                let announce = self
                    .updates
                    .borrow()
                    .get(&runner)
                    .is_none_or(|previous| previous.is_empty() && !workers.is_empty());
                if announce {
                    publish_registry(self.publisher, self.channel, self.bus, self.published)
                        .await?;
                }
                self.updates.send_if_modified(|known| {
                    let workers = workers.into_iter().collect();
                    if known.get(&runner) == Some(&workers) {
                        return false;
                    }
                    known.insert(runner, workers);
                    true
                });
            }
            wire::Message::Ready { runner, worker }
                if runner.as_str() != self.bus.runner.as_ref() =>
            {
                let announce = !self.updates.borrow().contains_key(&runner);
                if announce {
                    publish_registry(self.publisher, self.channel, self.bus, self.published)
                        .await?;
                }
                self.updates
                    .send_if_modified(|known| known.entry(runner).or_default().insert(worker));
            }
            wire::Message::Frame {
                source,
                target,
                frame,
                direction,
            } => {
                // Ignore Redis' echo of our publications and never forward imported frames.
                if self.is_remote_source(&source) {
                    if let Ok(route) = self.bus.route(&target) {
                        self.frames.push(
                            &target,
                            route.commands,
                            DirectedFrame {
                                frame: *frame,
                                direction,
                            },
                        );
                    }
                }
            }
            wire::Message::JobRequest {
                source,
                target,
                job_id,
                job_name,
                payload,
            } => {
                let active = self
                    .bus
                    .route(&target)
                    .is_ok_and(|route| route.ready && route.activation.borrow().is_active());
                if active && self.is_remote_source(&source) {
                    let address = Address {
                        source,
                        target,
                        job_id,
                    };
                    if let Some(response) =
                        self.jobs
                            .start(self.bus, address, job_name.as_deref(), payload)
                    {
                        let _: usize = self.publisher.publish(self.channel, response).await?;
                    }
                }
            }
            wire::Message::JobUpdateRequest {
                source,
                target,
                job_id,
            } => {
                self.jobs.request_update(&Address {
                    source,
                    target,
                    job_id,
                });
            }
            wire::Message::JobCancel {
                source,
                target,
                job_id,
                reason: _reason,
            } => {
                // A 1.18 cancellation reason is informational. Match only an
                // admitted request, even if its runner has since withdrawn.
                self.jobs.cancel(
                    self.bus,
                    &Address {
                        source,
                        target,
                        job_id,
                    },
                );
            }
            _ => {}
        }
        Ok(())
    }
}

// Only the first future is polled, preserving arrival order. A full local
// mailbox must not suspend discovery, cancellation, or broker-loss detection.
#[derive(Default)]
struct FrameQueue {
    pending: VecDeque<BoxFuture<'static, ()>>,
}

impl FrameQueue {
    const LIMIT: usize = 64;

    fn push(&mut self, target: &str, commands: mpsc::Sender<Command>, frame: DirectedFrame) {
        let command = Command::Frame(frame);
        let command = if self.pending.is_empty() {
            match commands.try_send(command) {
                Ok(()) | Err(mpsc::error::TrySendError::Closed(_)) => return,
                Err(mpsc::error::TrySendError::Full(command)) => command,
            }
        } else {
            command
        };
        if self.pending.len() >= Self::LIMIT {
            tracing::warn!(
                target_worker = target,
                "Redis worker frame queue full; dropping incoming frame"
            );
            return;
        }
        self.pending.push_back(
            async move {
                let _ = commands.send(command).await;
            }
            .boxed(),
        );
    }

    async fn advance(&mut self) {
        if let Some(first) = self.pending.front_mut() {
            first.await;
            self.pending.pop_front();
        }
    }

    async fn drain(&mut self) {
        while !self.pending.is_empty() {
            self.advance().await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::frames::frame_enum::FrameEnum;

    #[tokio::test]
    async fn admitted_text_waits_in_wire_order_with_a_fixed_capacity() {
        let (sender, mut inbox) = mpsc::channel(1);
        let mut queue = FrameQueue::default();
        // First frame enters the native mailbox. The next 64 await its
        // receiver and the last arrival exceeds the admission limit.
        for n in 0..FrameQueue::LIMIT + 2 {
            let frame = DirectedFrame {
                frame: TextFrame::new(n.to_string()).into(),
                direction: FrameDirection::Downstream,
            };
            queue.push("native", sender.clone(), frame);
        }
        assert_eq!(queue.pending.len(), FrameQueue::LIMIT);
        drop(sender);
        tokio::join!(queue.drain(), async {
            for n in 0..=FrameQueue::LIMIT {
                let Some(Command::Frame(DirectedFrame {
                    frame: FrameEnum::Text(frame),
                    ..
                })) = inbox.recv().await
                else {
                    panic!("expected queued text");
                };
                assert_eq!(frame.text, n.to_string());
            }
            assert!(inbox.recv().await.is_none());
        });
    }
}
