// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use crate::pipeline::DirectedFrame;
use crate::prelude::*;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;

use super::WorkerBus;

// Keep remote progress specific to this probe. A busy peer must never
// prolong a different flush that did not enter its pipeline.
#[derive(Clone, Default)]
pub(super) struct FlushRegistry(Arc<Mutex<HashMap<u64, Probe>>>);
struct Probe {
    owner: String,
    progress: watch::Sender<()>,
    relays: HashMap<String, JoinHandle<()>>,
}

pub(super) struct FlushRegistration {
    registry: FlushRegistry,
    id: u64,
    pub progress: watch::Receiver<()>,
}

impl Drop for FlushRegistration {
    fn drop(&mut self) {
        if let Some(probe) = self.registry.0.lock().unwrap().remove(&self.id) {
            for relay in probe.relays.into_values() {
                relay.abort();
            }
        }
    }
}

impl FlushRegistry {
    pub(super) fn register(&self, owner: &str, id: u64) -> FlushRegistration {
        let (progress, receiver) = watch::channel(());
        self.0.lock().unwrap().insert(
            id,
            Probe {
                owner: owner.into(),
                progress,
                relays: HashMap::new(),
            },
        );
        FlushRegistration {
            id,
            registry: self.clone(),
            progress: receiver,
        }
    }

    fn track(&self, id: u64, remote: &str, mut remote_progress: watch::Receiver<()>) {
        let mut probes = self.0.lock().unwrap();
        let Some(probe) = probes.get_mut(&id) else {
            return;
        };
        if remote == probe.owner || probe.relays.contains_key(remote) {
            return;
        }
        let forward = probe.progress.clone();
        remote_progress.borrow_and_update();
        let relay = tokio::spawn(async move {
            while remote_progress.changed().await.is_ok() {
                if forward.send(()).is_err() {
                    break;
                }
            }
        });
        probe.relays.insert(remote.into(), relay);
    }
}

/// Mid-pipeline endpoint of a local bus bridge. Non-local frames leave the
/// pipeline here and resume immediately after the peer endpoint (before it for
/// upstream frames). Each pair has its own mailbox in each direction.
pub struct BusBridgeProcessor {
    name: String,
    id: u64,
    worker: String,
    bus: WorkerBus,
    outgoing: watch::Receiver<Option<mpsc::Sender<DirectedFrame>>>,
    incoming: Option<mpsc::Receiver<DirectedFrame>>,
    receiver: Option<JoinHandle<()>>,
    exclude: fn(&FrameEnum) -> bool,
}

impl_processor!(BusBridgeProcessor);

impl WorkerBus {
    /// Insert one endpoint in each named worker's pipeline. Create additional
    /// pairs to route independent streams through the same workers.
    pub fn bridge_pair(
        &self,
        left: &str,
        right: &str,
        name: &str,
    ) -> (BusBridgeProcessor, BusBridgeProcessor) {
        let (to_left, at_left) = mpsc::channel(64);
        let (to_right, at_right) = mpsc::channel(64);
        (
            BusBridgeProcessor::endpoint(self, left, name, to_right, at_left),
            BusBridgeProcessor::endpoint(self, right, name, to_left, at_right),
        )
    }
}

impl BusBridgeProcessor {
    pub(super) fn endpoint(
        bus: &WorkerBus,
        worker: &str,
        name: &str,
        outgoing: mpsc::Sender<DirectedFrame>,
        incoming: mpsc::Receiver<DirectedFrame>,
    ) -> Self {
        Self::routed_endpoint(
            bus,
            worker,
            name,
            watch::channel(Some(outgoing)).1,
            incoming,
        )
    }

    pub(super) fn routed_endpoint(
        bus: &WorkerBus,
        worker: &str,
        name: &str,
        outgoing: watch::Receiver<Option<mpsc::Sender<DirectedFrame>>>,
        incoming: mpsc::Receiver<DirectedFrame>,
    ) -> Self {
        Self {
            name: format!("{worker}/{name}"),
            id: obj_id(),
            worker: worker.into(),
            bus: bus.clone(),
            outgoing,
            incoming: Some(incoming),
            receiver: None,
            exclude: |_| false,
        }
    }

    /// Route additional frame types through the local pipeline.
    pub fn with_local_frames(mut self, exclude: fn(&FrameEnum) -> bool) -> Self {
        self.exclude = exclude;
        self
    }

    fn start_receiver(&mut self, ctx: &ProcessorContext) {
        let Some(mut incoming) = self.incoming.take() else {
            return;
        };
        let downstream = ctx.downstream_sender();
        let upstream = ctx.upstream_sender();
        let bus = self.bus.clone();
        let worker = self.worker.clone();
        let cancel = ctx.cancel_token().clone();
        self.receiver = Some(tokio::spawn(async move {
            loop {
                let frame = tokio::select! {
                    _ = cancel.cancelled() => break,
                    next = incoming.recv() => match next { Some(frame) => frame, None => break },
                };
                if let FrameEnum::PipelineFlush(probe) = &frame.frame {
                    if let Ok(route) = bus.route(&worker) {
                        bus.flushes.track(probe.flush_id, &worker, route.progress);
                    }
                }
                let target = match frame.direction {
                    FrameDirection::Downstream => &downstream,
                    FrameDirection::Upstream => &upstream,
                };
                if target.send(frame.frame).is_err() {
                    break;
                }
            }
        }));
    }
}

#[async_trait]
impl Processor for BusBridgeProcessor {
    fn name(&self) -> &str {
        &self.name
    }
    fn id(&self) -> u64 {
        self.id
    }

    async fn process(
        &mut self,
        frame: FrameEnum,
        direction: FrameDirection,
        ctx: &ProcessorContext,
    ) {
        if matches!(frame, FrameEnum::Start(_)) {
            ctx.send(frame, direction);
            self.start_receiver(ctx);
            return;
        }
        if matches!(
            frame,
            FrameEnum::Cancel(_)
                | FrameEnum::End(_)
                | FrameEnum::Stop(_)
                | FrameEnum::Heartbeat(_)
                | FrameEnum::OutputTransportMessageUrgent(_)
        ) || (self.exclude)(&frame)
        {
            ctx.send(frame, direction);
            return;
        }
        let Some(outgoing) = self.outgoing.borrow().clone() else {
            return;
        };
        tokio::select! {
            _ = ctx.cancel_token().cancelled() => {}
            result = outgoing.send(DirectedFrame { frame, direction }) => {
                if result.is_err() {
                    ctx.send_upstream(ErrorFrame::new(format!("{}: peer bridge closed", self.name), false).into());
                }
            }
        }
    }

    async fn cleanup(&mut self) {
        if let Some(task) = self.receiver.take() {
            task.abort();
            let _ = task.await;
        }
    }
}

impl Drop for BusBridgeProcessor {
    fn drop(&mut self) {
        if let Some(task) = &self.receiver {
            task.abort();
        }
    }
}
