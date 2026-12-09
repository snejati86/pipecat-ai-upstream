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

use std::collections::BTreeMap;
use std::io;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::{oneshot, watch, Mutex};
use tokio::task::JoinHandle;
use tokio::time::{interval, sleep, timeout, MissedTickBehavior};
use tokio_postgres::Client;
use tokio_util::sync::CancellationToken;

use super::network_jobs::{Address, RemoteJobs};
pub use super::network_progress::{JobUpdate as PgmqJobUpdate, JobUpdates as PgmqJobUpdates};
use super::network_requester::{
    AdvertisedWorkers, JobPublisher, RemoteWorkers as Workers, RequestedJobs,
};
pub use super::network_requester::{JobResponse as PgmqJobResponse, NetworkJob as PgmqJob};
pub use super::network_wire::JobStatus as PgmqJobStatus;
use super::{network_wire as wire, Command, WorkerBus, WorkerReadyData};
use crate::frames::{FrameEnum, TextFrame};
use crate::processors::FrameDirection;

pub type PgmqWorkerError = Box<dyn std::error::Error + Send + Sync>;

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

struct Queue {
    backend: Backend,
    name: String,
    advertised: Mutex<watch::Sender<AdvertisedWorkers>>,
}

#[async_trait::async_trait]
impl JobPublisher for Queue {
    async fn publish(&self, payload: Vec<u8>) -> Result<(), PgmqWorkerError> {
        Queue::publish(self, &payload).await
    }
}

impl Queue {
    async fn publish(&self, raw: &[u8]) -> Result<(), PgmqWorkerError> {
        self.backend
            .publish(&self.name, std::str::from_utf8(raw)?)
            .await
    }

    async fn publish_job(
        &self,
        pending: &mut Option<Vec<u8>>,
        message: Vec<u8>,
    ) -> Result<(), PgmqWorkerError> {
        self.publish(pending.insert(message)).await?;
        *pending = None;
        Ok(())
    }

    async fn advertise(&self, local: &WorkerBus) -> Result<(), PgmqWorkerError> {
        let advertised = self.advertised.lock().await;
        let (workers, registrations): (Vec<_>, BTreeMap<_, _>) = local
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
        self.publish(&wire::snapshot(&local.runner, workers)?)
            .await?;
        advertised.send_replace(registrations);
        Ok(())
    }
}

/// A local worker bus attached to Pipecat's PostgreSQL queue network.
/// PGMQ delivery is at least once. A full local mailbox backpressures this
/// peer's inbound text, keeping frames ordered without an unbounded buffer.
pub struct PgmqWorkerBus {
    local: WorkerBus,
    queue: Arc<Queue>,
    requested: RequestedJobs,
    remote: watch::Receiver<Workers>,
    stop: CancellationToken,
    listener: Option<JoinHandle<Result<(), PgmqWorkerError>>>,
}

impl PgmqWorkerBus {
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

    /// Attach to a PostgreSQL client using autocommit. The caller owns database
    /// connection setup, TLS policy and the tokio-postgres connection task.
    pub async fn attach(
        local: WorkerBus,
        client: Arc<Client>,
        channel: &str,
    ) -> Result<Self, PgmqWorkerError> {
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
    ) -> Result<Self, PgmqWorkerError> {
        Self::attach_with_backend(local, Backend::isolated(reader, writer, channel)?).await
    }

    async fn attach_with_backend(
        local: WorkerBus,
        backend: Backend,
    ) -> Result<Self, PgmqWorkerError> {
        if local.runner.is_empty() {
            return Err("PGMQ worker runner must have a name".into());
        }
        let stop = CancellationToken::new();
        let startup = stop.clone().drop_guard();
        let (updates, remote) = watch::channel(Workers::new());
        let (ready, started) = oneshot::channel();
        let owner = local.clone();
        let peers = remote.clone();
        let stopping = stop.clone();
        let listener = tokio::spawn(async move {
            // Finish acquiring the server-owned name even if attach is cancelled.
            // The startup guard then lets serve withdraw and release that queue.
            let name = backend.join().await?;
            let (published, advertised) = watch::channel(BTreeMap::new());
            let queue = Arc::new(Queue {
                name,
                backend,
                advertised: Mutex::new(published),
            });
            let requested =
                RequestedJobs::new(owner.clone(), peers, advertised, queue.clone(), &stopping);
            serve(queue, owner, updates, requested, ready, stopping).await
        });
        let Ok((queue, requested)) = started.await else {
            listener.await??;
            return Err(io::Error::other("PGMQ worker stopped during startup").into());
        };
        startup.disarm();
        Ok(Self {
            local,
            queue,
            requested,
            remote,
            stop,
            listener: Some(listener),
        })
    }

    pub fn ready_workers(&self) -> Vec<WorkerReadyData> {
        let mut workers = self.local.ready_workers();
        if self.remote.has_changed().is_ok() {
            for (runner, names) in self.remote.borrow().iter() {
                workers.extend(names.iter().map(|name| WorkerReadyData {
                    runner: runner.clone(),
                    worker_name: name.clone(),
                }));
            }
        }
        workers
    }

    pub async fn wait_for_worker(&self, name: &str) -> Result<WorkerReadyData, PgmqWorkerError> {
        let mut updates = self.remote.clone();
        let local = self.local.wait_for_worker(name);
        tokio::pin!(local);
        loop {
            if let Some(ready) = self
                .local
                .ready_workers()
                .into_iter()
                .find(|worker| worker.worker_name == name)
            {
                return Ok(ready);
            }
            updates.has_changed()?;
            if let Some((runner, _)) = updates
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
                changed = updates.changed() => changed?,
            }
        }
    }

    pub async fn queue_text(
        &self,
        source: &str,
        target: &str,
        frame: TextFrame,
        direction: FrameDirection,
    ) -> Result<(), PgmqWorkerError> {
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
    ) -> Result<(), PgmqWorkerError> {
        let registration = self.local.route(source)?;
        if !registration.ready {
            return Err(format!("source worker is not ready: {source}").into());
        }
        if self.local.route(target).is_ok() {
            return Ok(self.local.queue_frame(target, frame, direction).await?);
        }
        self.remote.has_changed()?;
        if self
            .remote
            .borrow()
            .values()
            .filter(|workers| workers.contains(target))
            .count()
            != 1
        {
            return Err(format!("expected one remote PGMQ runner advertising {target}").into());
        }
        let known = self
            .queue
            .advertised
            .lock()
            .await
            .borrow()
            .get(source)
            .and_then(|c| c.upgrade())
            .is_some_and(|c| c.same_channel(&registration.commands));
        if !known {
            self.queue.advertise(&self.local).await?;
        }
        if !self
            .local
            .route(source)?
            .commands
            .same_channel(&registration.commands)
        {
            return Err(format!("source worker was replaced: {source}").into());
        }
        self.queue
            .publish(&wire::frame(source, target, &frame, direction)?)
            .await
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
    ) -> Result<PgmqJob, PgmqWorkerError> {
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
    ) -> Result<(PgmqJob, PgmqJobUpdates), PgmqWorkerError> {
        self.requested
            .start_job_with_updates(source, target, name, payload, timeout, capacity)
            .await
    }

    /// Publish withdrawal, drop the owned queue, and wait for cleanup.
    pub async fn shutdown(mut self) -> Result<(), PgmqWorkerError> {
        self.stop.cancel();
        self.listener.take().expect("listener").await?
    }
}

impl Drop for PgmqWorkerBus {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

async fn serve(
    queue: Arc<Queue>,
    local: WorkerBus,
    updates: watch::Sender<Workers>,
    requested: RequestedJobs,
    ready: oneshot::Sender<(Arc<Queue>, RequestedJobs)>,
    stop: CancellationToken,
) -> Result<(), PgmqWorkerError> {
    let mut changes = local.registry_changes.subscribe();
    let mut jobs = RemoteJobs::default();
    let mut pending_publication = None;
    let listen = async {
        // Python caches its peer list for one second and answers a new runner's
        // snapshot only once. An old cached list would omit the joining queue.
        if queue.backend.needs_discovery_delay() {
            sleep(Duration::from_secs(1)).await;
        }
        queue.advertise(&local).await?;
        let _ = ready.send((queue.clone(), requested.clone()));
        let mut poll = interval(Duration::from_millis(100));
        poll.set_missed_tick_behavior(MissedTickBehavior::Skip);
        loop {
            // Keep this read in flight while publishing results or discovery.
            // Cancelling it can hide its rows until the database visibility timeout.
            let read = async {
                poll.tick().await;
                queue.backend.read(&queue.name).await
            };
            tokio::pin!(read);
            let rows = loop {
                tokio::select! {
                    rows = &mut read => break rows?,
                    Some(bytes) = jobs.next(), if !jobs.is_empty() => {
                        queue.publish_job(&mut pending_publication, bytes).await?;
                    }
                    change = changes.changed() => {
                        change?;
                        queue.advertise(&local).await?;
                    }
                }
            };
            for row in rows {
                let raw: Option<&str> = row.try_get(1)?;
                if let Some(msg) = raw
                    .and_then(decode_jsonb)
                    .and_then(|msg| requested.receive_reply(msg))
                {
                    if let Some(rejection) =
                        receive(&queue, &local, &updates, &mut jobs, msg).await?
                    {
                        queue
                            .publish_job(&mut pending_publication, rejection)
                            .await?;
                    }
                }
                let message_id: i64 = row.try_get(0)?;
                queue.backend.acknowledge(&queue.name, message_id).await?;
            }
        }
    };
    let result: Result<(), PgmqWorkerError> = tokio::select! {
        result = listen => result,
        _ = stop.cancelled() => Ok(()),
    };
    updates.send_replace(Workers::new());
    drop(updates);
    let (cancelled, ()) = tokio::join!(jobs.drain(&local), requested.shutdown());
    let withdrawal = timeout(Duration::from_secs(3), async {
        // Cancellation can interrupt a multi-peer publication. PGMQ provides
        // at-least-once delivery, so replay that message before the final replies.
        for message in pending_publication.into_iter().chain(cancelled) {
            queue.publish(&message).await?;
        }
        queue.publish(&wire::snapshot(&local.runner, vec![])?).await
    })
    .await;
    let cleanup = timeout(Duration::from_secs(3), queue.backend.leave(&queue.name)).await;
    result?;
    cleanup??;
    withdrawal??;
    Ok(())
}

fn decode_jsonb(text: &str) -> Option<wire::Message> {
    if text.len() <= wire::LIMIT {
        return wire::decode(text.as_bytes());
    }
    // PostgreSQL inserts spaces when converting JSONB to text. Apply the shared
    // envelope limit to the compact representation for payloads near that boundary.
    let json: serde_json::Value = serde_json::from_str(text).ok()?;
    wire::decode(&serde_json::to_vec(&json).ok()?)
}

async fn receive(
    queue: &Queue,
    local: &WorkerBus,
    updates: &watch::Sender<Workers>,
    jobs: &mut RemoteJobs,
    message: wire::Message,
) -> Result<Option<Vec<u8>>, PgmqWorkerError> {
    let is_remote = |name: &str| {
        local.route(name).is_err()
            && updates
                .borrow()
                .values()
                .any(|workers| workers.contains(name))
    };
    match message {
        wire::Message::Snapshot { runner, workers } if runner != local.runner.as_ref() => {
            let reply = updates
                .borrow()
                .get(&runner)
                .is_none_or(|previous| previous.is_empty() && !workers.is_empty());
            // A peer joining after our last snapshot has no local registrations
            // yet. Queue the source registry before waking waiting job requesters.
            if reply {
                queue.advertise(local).await?;
            }
            updates.send_if_modified(|known| {
                let workers = workers.into_iter().collect();
                if known.get(&runner) == Some(&workers) {
                    return false;
                }
                known.insert(runner, workers);
                true
            });
        }
        wire::Message::Ready { runner, worker } if runner != local.runner.as_ref() => {
            let reply = !updates.borrow().contains_key(&runner);
            if reply {
                queue.advertise(local).await?;
            }
            updates.send_if_modified(|known| known.entry(runner).or_default().insert(worker));
        }
        wire::Message::Frame {
            source,
            target,
            frame,
            direction,
        } if is_remote(&source) => {
            let Ok(route) = local.route(&target) else {
                return Ok(None);
            };
            // Deliver to the registration that owned the address when the row
            // was read. Its replacement has a separate mailbox.
            let _ = route
                .commands
                .send(Command::Frame(crate::pipeline::DirectedFrame {
                    frame: *frame,
                    direction,
                }))
                .await;
        }
        wire::Message::JobRequest {
            source,
            target,
            job_id,
            job_name,
            payload,
        } if is_remote(&source)
            && local
                .route(&target)
                .is_ok_and(|route| route.ready && route.activation.borrow().is_active()) =>
        {
            return Ok(jobs.start(
                local,
                Address {
                    source,
                    target,
                    job_id,
                },
                job_name.as_deref(),
                payload,
            ));
        }
        wire::Message::JobCancel {
            source,
            target,
            job_id,
            reason: _reason,
        } => {
            jobs.cancel(
                local,
                &Address {
                    source,
                    target,
                    job_id,
                },
            );
        }
        wire::Message::JobUpdateRequest {
            source,
            target,
            job_id,
        } => {
            jobs.request_update(&Address {
                source,
                target,
                job_id,
            });
        }
        _ => {}
    }
    Ok(None)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::frames::Frame;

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
        let compact = wire::frame("a", "b", &frame.into(), FrameDirection::Downstream).unwrap();
        let formatted = String::from_utf8(compact).unwrap().replace(',', ", ");
        assert!(formatted.len() > wire::LIMIT);
        assert!(matches!(
            decode_jsonb(&formatted),
            Some(wire::Message::Frame { .. })
        ));
    }
}
