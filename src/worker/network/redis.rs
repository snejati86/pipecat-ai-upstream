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

use std::{collections::VecDeque, time::Duration};

use async_trait::async_trait;
use futures_util::{future::BoxFuture, FutureExt, StreamExt};
use redis::{
    aio::{MultiplexedConnection, PubSub},
    AsyncCommands,
};
use tokio::{
    sync::{mpsc, watch},
    time::timeout,
};
use tokio_util::sync::CancellationToken;

use super::bus::{open, Inbound, NetworkBus, Session, SourceAdmission, Transport};
use super::wire;
use crate::pipeline::DirectedFrame;
use crate::worker::{BusError, Command, WorkerBus};

pub type RedisWorkerError = BusError;
pub type RedisJob = super::NetworkJob;
pub type RedisJobResponse = super::NetworkJobResponse;
pub type RedisJobStatus = crate::worker::JobStatus;
pub type RedisJobUpdate = super::NetworkJobUpdate;
pub type RedisJobUpdates = super::NetworkJobUpdates;

/// Hosts an existing local bus on a Redis channel. It subscribes before
/// advertising local readiness and reconciles remote runner snapshots.
///
/// A source only has to be registered locally to address a remote worker.
/// Shutting down allows up to three seconds for queued frames to enter local
/// mailboxes, then advertises an empty snapshot and releases both Redis
/// connections. Rust peers reconcile removals; Python 1.18 retains already
/// registered names. Dropping the handle stops listening without publishing
/// that final snapshot.
pub type RedisWorkerBus = NetworkBus<RedisTransport>;

/// PUBLISH on one channel of a multiplexed Redis connection.
pub struct RedisTransport {
    connection: MultiplexedConnection,
    channel: String,
}

#[async_trait]
impl Transport for RedisTransport {
    async fn publish(&self, payload: &[u8]) -> Result<(), BusError> {
        let _: usize = self
            .connection
            .clone()
            .publish(&self.channel, payload)
            .await?;
        Ok(())
    }

    fn source_admission(&self) -> SourceAdmission {
        SourceAdmission::Registered
    }

    async fn withdraw(&self, runner: &str) -> Result<(), BusError> {
        let payload = wire::snapshot(runner, vec![])?;
        timeout(Duration::from_secs(3), self.publish(&payload))
            .await
            .map_err(|_| BusError::Timeout("final Redis registry snapshot"))?
    }
}

impl NetworkBus<RedisTransport> {
    /// Connect and subscribe. Both redis:// and certificate-verified rediss://
    /// URLs are supported by the native TLS client.
    pub async fn connect(local: WorkerBus, url: &str, channel: &str) -> Result<Self, BusError> {
        if local.runner.is_empty() {
            return Err(BusError::EmptyName("runner"));
        }
        if channel.is_empty() {
            return Err(BusError::EmptyName("Redis channel"));
        }
        let client = redis::Client::open(url)?;
        let (connection, subscriber) = timeout(Duration::from_secs(10), async {
            let mut subscriber = client.get_async_pubsub().await?;
            subscriber.subscribe(channel).await?;
            let connection = client.get_multiplexed_async_connection().await?;
            Ok::<_, redis::RedisError>((connection, subscriber))
        })
        .await
        .map_err(|_| BusError::Timeout("Redis connection"))??;
        let changes = local.registry_changes.subscribe();
        let stop = CancellationToken::new();
        let transport = RedisTransport {
            connection,
            channel: channel.into(),
        };
        let (endpoint, session) = open(local, transport, &stop);
        endpoint.link.advertise().await?;
        let listener = tokio::spawn(
            Listener {
                session,
                frames: FrameQueue::default(),
                stop: stop.clone(),
            }
            .run(subscriber, changes),
        );
        Ok(Self::new(endpoint, stop, listener))
    }
}

struct Listener {
    session: Session<RedisTransport>,
    frames: FrameQueue,
    stop: CancellationToken,
}

impl Listener {
    /// Listen until stopped or disconnected. After a graceful stop, publish
    /// the final responses of imported jobs, unsubscribe, and deliver the
    /// frames that were already admitted.
    async fn run(
        mut self,
        mut subscriber: PubSub,
        changes: watch::Receiver<()>,
    ) -> Result<(), BusError> {
        let result = self.listen(&mut subscriber, changes).await;
        let Self {
            session,
            mut frames,
            ..
        } = self;
        let link = session.link.clone();
        let responses = session.close().await;
        if result.is_ok() {
            let finish = async {
                for response in responses {
                    link.transport.publish(&response).await?;
                }
                subscriber.unsubscribe(&link.transport.channel).await?;
                Ok::<(), BusError>(())
            };
            let (published, delivered) = tokio::join!(
                timeout(Duration::from_secs(3), finish),
                timeout(Duration::from_secs(3), frames.drain()),
            );
            published.map_err(|_| BusError::Timeout("publishing final job responses"))??;
            delivered.map_err(|_| BusError::Timeout("draining the local frame mailbox"))?;
        }
        result
    }

    async fn listen(
        &mut self,
        subscriber: &mut PubSub,
        mut changes: watch::Receiver<()>,
    ) -> Result<(), BusError> {
        let mut messages = subscriber.on_message();
        loop {
            let message = tokio::select! {
                () = self.frames.advance(), if !self.frames.pending.is_empty() => continue,
                _ = self.stop.cancelled() => return Ok(()),
                Some(response) = self.session.jobs.next(), if !self.session.jobs.is_empty() => {
                    // Finish an accepted PUBLISH before honoring graceful shutdown.
                    self.session.link.transport.publish(&response).await?;
                    continue;
                }
                change = changes.changed() => {
                    change.map_err(|_| BusError::Disconnected)?;
                    self.session.link.advertise().await?;
                    continue;
                }
                message = messages.next() => message.ok_or(BusError::Disconnected)?,
            };
            let channel = &self.session.link.transport.channel;
            let Some(message) = wire::decode_reported(channel, message.get_payload_bytes()) else {
                continue;
            };
            match self.session.receive(message).await? {
                Inbound::Handled => {}
                Inbound::Frame {
                    target,
                    mailbox,
                    frame,
                    direction,
                } => {
                    let frame = DirectedFrame {
                        frame: *frame,
                        direction,
                    };
                    self.frames.push(&target, mailbox, frame);
                }
                Inbound::Reply(reply) => self.session.link.transport.publish(&reply).await?,
            }
        }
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
    use crate::frames::{frame_enum::FrameEnum, TextFrame};
    use crate::processors::FrameDirection;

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
