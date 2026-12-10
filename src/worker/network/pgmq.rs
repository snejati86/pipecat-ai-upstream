// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! Pipecat 1.18's PGMQ protocols for registry snapshots, addressed text and LLM responses, and named jobs.
//! The direct backend creates an ordinary PGMQ queue, discovers queues sharing its
//! channel, and deletes each received row after processing. Use distinct runner
//! and worker names and a trusted database with the pgmq extension installed.
//! Python's direct backend uses channel prefixes for discovery, so use distinct,
//! non-overlapping channel prefixes for independent groups. A crashed peer can
//! leave a queue and stale registrations until an operator retires them.
//! The isolated backend uses the five server-side public.bus_* functions for
//! opaque queue membership, fanout, subscription, acknowledgment and cleanup.
//! Each adapter supports 64 incoming and 64 outgoing named jobs. Requesters
//! may subscribe to progress, request fresh updates and cancel remote jobs.
//! Admission acknowledges publication to the available PostgreSQL queues.
//! The requester supplies its deadline for peers that disappear without a reply.

mod backend;
use backend::Backend;

use std::borrow::Cow;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use tokio::sync::oneshot;
use tokio::time::{interval, sleep, timeout, MissedTickBehavior};
use tokio_postgres::Client;
use tokio_util::sync::CancellationToken;

use super::bus::{open, Endpoint, Inbound, NetworkBus, Session, SourceAdmission, Transport};
use super::wire;
use crate::pipeline::DirectedFrame;
use crate::worker::bus_text::LIMIT;
use crate::worker::{BusError, Command, WorkerBus};

pub type PgmqWorkerError = BusError;
pub type PgmqJob = super::NetworkJob;
pub type PgmqJobResponse = super::NetworkJobResponse;
pub type PgmqJobStatus = crate::worker::JobStatus;
pub type PgmqJobUpdate = super::NetworkJobUpdate;
pub type PgmqJobUpdates = super::NetworkJobUpdates;

/// A local worker bus attached to Pipecat's PostgreSQL queue network.
/// PGMQ delivery is at least once. A full local mailbox backpressures this
/// peer's inbound text, keeping frames ordered without an unbounded buffer.
///
/// A source must be ready, and named in a registry its peers were sent,
/// before it may address a remote worker. Stopping the bus publishes a
/// withdrawal and drops the owned queue.
pub type PgmqWorkerBus = NetworkBus<PgmqTransport>;

fn prefix(channel: &str) -> String {
    let mut safe = String::new();
    if channel.as_bytes().first().is_some_and(u8::is_ascii_digit) {
        safe.push_str("q_");
    }
    for ch in channel.chars().take(30 - safe.len()) {
        safe.push(if ch.is_ascii_alphanumeric() || ch == '_' {
            ch
        } else {
            '_'
        });
    }
    if safe.is_empty() {
        safe.push_str("pipecat_bus");
    }
    safe.push('_');
    safe
}

/// This runner's queue and the backend that fans a message out to its peers.
pub struct PgmqTransport {
    backend: Backend,
    queue: String,
}

#[async_trait]
impl Transport for PgmqTransport {
    async fn publish(&self, payload: &[u8]) -> Result<(), BusError> {
        self.backend
            .publish(&self.queue, std::str::from_utf8(payload)?)
            .await
    }

    fn source_admission(&self) -> SourceAdmission {
        SourceAdmission::Advertised
    }

    /// The listener withdraws before it gives up the queue.
    async fn withdraw(&self, _runner: &str) -> Result<(), BusError> {
        Ok(())
    }
}

impl PgmqTransport {
    /// Publish a job message, keeping it in `pending` until every peer has it.
    async fn publish_job(
        &self,
        pending: &mut Option<Vec<u8>>,
        message: Vec<u8>,
    ) -> Result<(), BusError> {
        self.publish(pending.insert(message)).await?;
        *pending = None;
        Ok(())
    }

    fn decode_row(&self, text: Option<&str>) -> Option<wire::Message> {
        let Some(text) = text else {
            tracing::debug!(
                channel = %self.queue,
                "skipping a worker bus message beyond the size limit"
            );
            return None;
        };
        match compact(text) {
            Some(raw) => wire::decode_reported(&self.queue, &raw),
            None => {
                wire::report_skipped(&self.queue, text.as_bytes());
                None
            }
        }
    }
}

impl NetworkBus<PgmqTransport> {
    /// Attach to a PostgreSQL client using autocommit. The caller owns database
    /// connection setup, TLS policy and the tokio-postgres connection task.
    pub async fn attach(
        local: WorkerBus,
        client: Arc<Client>,
        channel: &str,
    ) -> Result<Self, BusError> {
        Self::attach_with_backend(local, Backend::direct(client, channel)).await
    }

    /// Join through the SQL functions used by Pipecat's IsolatedPgmqBackend.
    /// Supply distinct, session-mode PostgreSQL connections using the same
    /// application role. The reader long-polls while the writer publishes and
    /// acknowledges messages. The caller owns both connections and their TLS policy.
    /// The server receives the original channel and allocates the opaque queue name.
    pub async fn attach_isolated(
        local: WorkerBus,
        reader: Arc<Client>,
        writer: Arc<Client>,
        channel: &str,
    ) -> Result<Self, BusError> {
        Self::attach_with_backend(local, Backend::isolated(reader, writer, channel)?).await
    }

    async fn attach_with_backend(local: WorkerBus, backend: Backend) -> Result<Self, BusError> {
        if local.runner.is_empty() {
            return Err(BusError::EmptyName("runner"));
        }
        let stop = CancellationToken::new();
        let stopping = stop.clone();
        let startup = stop.drop_guard();
        let (ready, started) = oneshot::channel();
        let listener = tokio::spawn(async move {
            // Finish acquiring the server-owned name even if attach is cancelled.
            // The startup guard then lets serve withdraw and release that queue.
            let queue = backend.join().await?;
            let (endpoint, session) = open(local, PgmqTransport { backend, queue }, &stopping);
            serve(session, endpoint, ready, stopping).await
        });
        let Ok(endpoint) = started.await else {
            listener.await??;
            return Err(BusError::Disconnected);
        };
        Ok(Self::new(endpoint, startup.disarm(), listener))
    }
}

async fn serve(
    mut session: Session<PgmqTransport>,
    endpoint: Endpoint<PgmqTransport>,
    ready: oneshot::Sender<Endpoint<PgmqTransport>>,
    stop: CancellationToken,
) -> Result<(), BusError> {
    let link = session.link.clone();
    let queue = &link.transport;
    let mut changes = link.local.registry_changes.subscribe();
    let mut pending_publication = None;
    let listen = async {
        // Python caches its peer list for one second and answers a new runner's
        // snapshot only once. An old cached list would omit the joining queue.
        if queue.backend.needs_discovery_delay() {
            sleep(Duration::from_secs(1)).await;
        }
        link.advertise().await?;
        let _ = ready.send(endpoint);
        let mut poll = interval(Duration::from_millis(100));
        poll.set_missed_tick_behavior(MissedTickBehavior::Skip);
        loop {
            // Keep this read in flight while publishing results or discovery.
            // Cancelling it can hide its rows until the database visibility timeout.
            let read = async {
                poll.tick().await;
                queue.backend.read(&queue.queue).await
            };
            tokio::pin!(read);
            let rows = loop {
                tokio::select! {
                    rows = &mut read => break rows?,
                    Some(bytes) = session.jobs.next(), if !session.jobs.is_empty() => {
                        queue.publish_job(&mut pending_publication, bytes).await?;
                    }
                    change = changes.changed() => {
                        change.map_err(|_| BusError::Disconnected)?;
                        link.advertise().await?;
                    }
                }
            };
            for row in rows {
                if let Some(message) = queue.decode_row(row.try_get(1)?) {
                    match session.receive(message).await? {
                        Inbound::Handled => {}
                        // Deliver to the registration that owned the address when
                        // the row was read. Its replacement has a separate mailbox.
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
                            if mailbox.send(Command::Frame(frame)).await.is_err() {
                                tracing::debug!(
                                    target_worker = %target,
                                    "worker ended before its frame was delivered"
                                );
                            }
                        }
                        Inbound::Reply(rejection) => {
                            queue
                                .publish_job(&mut pending_publication, rejection)
                                .await?;
                        }
                    }
                }
                let message_id: i64 = row.try_get(0)?;
                queue.backend.acknowledge(&queue.queue, message_id).await?;
            }
        }
    };
    let result: Result<(), BusError> = tokio::select! {
        result = listen => result,
        _ = stop.cancelled() => Ok(()),
    };
    let cancelled = session.close().await;
    let withdrawal = timeout(Duration::from_secs(3), async {
        // Cancellation can interrupt a multi-peer publication. PGMQ provides
        // at-least-once delivery, so replay that message before the final replies.
        for message in pending_publication.into_iter().chain(cancelled) {
            queue.publish(&message).await?;
        }
        queue
            .publish(&wire::snapshot(&link.local.runner, vec![])?)
            .await
    })
    .await;
    let cleanup = timeout(Duration::from_secs(3), queue.backend.leave(&queue.queue)).await;
    result?;
    cleanup.map_err(|_| BusError::Timeout("leaving the PGMQ queue"))??;
    withdrawal.map_err(|_| BusError::Timeout("publishing the PGMQ withdrawal"))??;
    Ok(())
}

/// The bytes the shared envelope limit applies to. PostgreSQL inserts spaces
/// when converting JSONB to text, so text beyond the limit is measured in its
/// compact encoding.
fn compact(text: &str) -> Option<Cow<'_, [u8]>> {
    if text.len() <= LIMIT {
        return Some(Cow::Borrowed(text.as_bytes()));
    }
    let json: serde_json::Value = serde_json::from_str(text).ok()?;
    serde_json::to_vec(&json).ok().map(Cow::Owned)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::frames::{Frame, TextFrame};
    use crate::processors::FrameDirection;

    #[test]
    fn channel_prefix_matches_direct_python_backend() {
        assert_eq!(prefix(""), "pipecat_bus_");
        assert_eq!(prefix("7x:β/test"), "q_7x___test_");
        assert_eq!(prefix(&"A".repeat(40)), format!("{}_", "A".repeat(30)));
        assert_eq!(prefix(&"7".repeat(40)).len(), 31);
    }

    #[test]
    fn jsonb_whitespace_does_not_disqualify_a_valid_compact_envelope() {
        let mut frame = TextFrame::new("with metadata");
        frame
            .metadata_mut()
            .insert("numbers".into(), serde_json::json!(vec![0; 22_000]));
        let encoded = wire::frame("a", "b", &frame.into(), FrameDirection::Downstream).unwrap();
        let formatted = String::from_utf8(encoded).unwrap().replace(',', ", ");
        assert!(formatted.len() > LIMIT);
        let raw = compact(&formatted).unwrap();
        assert!(raw.len() <= LIMIT);
        assert!(matches!(
            wire::decode(&raw),
            Some(wire::Message::Frame { .. })
        ));
    }
}
