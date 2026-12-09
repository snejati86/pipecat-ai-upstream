// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use std::collections::{HashSet, VecDeque};
use std::fmt;
use std::sync::Arc;

use async_trait::async_trait;
use tokio::sync::mpsc;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::observers::{FrameProcessed, FramePushed, FrameSignal, Observer};
use crate::processors::{FrameDirection, Processor, ProcessorContext, ProcessorWeight};

use super::channel::DirectedFrame;
use super::{PipelineSetup, ProcessorSetup};

pub(super) enum Event {
    Processed(FrameProcessed),
    Pushed(FramePushed, Option<FrameSignal>),
    Setup(ProcessorSetup),
    PipelineSetup(PipelineSetup),
}

#[derive(Clone)]
pub(super) struct ObserverQueue {
    tx: mpsc::Sender<Event>,
    clock: Instant,
}

impl ObserverQueue {
    pub fn new(clock: Instant) -> (Self, mpsc::Receiver<Event>) {
        let (tx, rx) = mpsc::channel(1024);
        (Self { tx, clock }, rx)
    }

    fn timestamp(&self) -> u64 {
        self.clock
            .elapsed()
            .as_nanos()
            .try_into()
            .unwrap_or(u64::MAX)
    }

    pub fn emit(&self, event: Event) {
        let _ = self.tx.try_send(event);
    }
}

struct Observers(Vec<Arc<dyn Observer>>);

impl Drop for Observers {
    fn drop(&mut self) {
        for observer in &self.0 {
            observer.on_pipeline_shutdown();
        }
    }
}

pub(super) async fn dispatch(
    mut events: mpsc::Receiver<Event>,
    observers: Vec<Arc<dyn Observer>>,
    cancel: CancellationToken,
) {
    const RECENT_LIMIT: usize = 4096;
    let observers = Observers(observers);
    let mut seen = HashSet::new();
    let mut recent = VecDeque::new();
    loop {
        let mut event = tokio::select! {
            _ = cancel.cancelled() => break,
            Some(event) = events.recv() => event,
            else => break,
        };
        if let Event::Pushed(transfer, signal @ Some(_)) = &mut event {
            let id = transfer.frame_id;
            if seen.insert(id) {
                recent.push_back(id);
                if recent.len() > RECENT_LIMIT {
                    seen.remove(&recent.pop_front().expect("window is nonempty"));
                }
            } else {
                *signal = None;
            }
        }
        for observer in &observers.0 {
            let call = async {
                match &event {
                    Event::Processed(data) => observer.on_process_frame(data).await,
                    Event::Pushed(data, signal) => {
                        observer.on_push_frame(data).await;
                        if let Some(signal) = signal {
                            observer.on_signal(data, signal).await;
                        }
                    }
                    Event::Setup(data) => observer.on_processor_setup(data).await,
                    Event::PipelineSetup(data) => observer.on_pipeline_setup(data).await,
                }
            };
            tokio::select! {
                _ = cancel.cancelled() => return,
                _ = call => {}
            }
        }
    }
}

#[derive(Clone)]
pub(super) struct Identity {
    pub id: u64,
    pub name: Arc<str>,
}

#[derive(Clone)]
pub(super) struct ObservedEdge {
    pub queue: ObserverQueue,
    pub source: Identity,
    pub destination: Identity,
}

impl ObservedEdge {
    pub fn pushed(&self, directed: &DirectedFrame) -> Event {
        let transfer = FramePushed {
            source_id: self.source.id,
            source_name: self.source.name.to_string(),
            destination_id: self.destination.id,
            destination_name: self.destination.name.to_string(),
            frame_id: directed.frame.id(),
            frame_name: directed.frame.name().to_owned(),
            direction: directed.direction,
            timestamp: self.queue.timestamp(),
            frame_kind: directed.frame.kind(),
        };
        Event::Pushed(transfer, FrameSignal::from_frame(&directed.frame))
    }
}

pub(super) struct ObservedProcessor {
    pub inner: Box<dyn Processor>,
    pub queue: ObserverQueue,
}

impl fmt::Debug for ObservedProcessor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&self.inner, f)
    }
}

impl fmt::Display for ObservedProcessor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.inner, f)
    }
}

#[async_trait]
impl Processor for ObservedProcessor {
    fn name(&self) -> &str {
        self.inner.name()
    }
    fn id(&self) -> u64 {
        self.inner.id()
    }
    fn weight(&self) -> ProcessorWeight {
        self.inner.weight()
    }

    async fn process(
        &mut self,
        frame: crate::frames::FrameEnum,
        direction: FrameDirection,
        ctx: &ProcessorContext,
    ) {
        self.queue.emit(Event::Processed(FrameProcessed {
            processor_id: self.inner.id(),
            processor_name: self.inner.name().to_owned(),
            frame_id: frame.id(),
            frame_name: frame.name().to_owned(),
            direction,
            timestamp: self.queue.timestamp(),
        }));
        self.inner.process(frame, direction, ctx).await;
    }

    async fn setup(&mut self) {
        self.inner.setup().await
    }
    async fn cleanup(&mut self) {
        self.inner.cleanup().await
    }
}
