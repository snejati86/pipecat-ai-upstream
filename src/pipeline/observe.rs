// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use std::collections::{HashSet, VecDeque};
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use async_trait::async_trait;
use tokio::sync::mpsc;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::frames::FrameEnum;
use crate::observers::{Endpoint, FrameProcessed, FramePushed, FrameSignal, Observer};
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
    /// Events skipped because observers fell behind the pipeline.
    dropped: Arc<AtomicU64>,
}

impl ObserverQueue {
    pub fn new(clock: Instant) -> (Self, mpsc::Receiver<Event>) {
        let (tx, rx) = mpsc::channel(1024);
        let dropped = Arc::default();
        (Self { tx, clock, dropped }, rx)
    }

    fn timestamp(&self) -> u64 {
        self.clock
            .elapsed()
            .as_nanos()
            .try_into()
            .unwrap_or(u64::MAX)
    }

    /// Hand an event to the observers without ever blocking the pipeline.
    ///
    /// A full queue skips the event. Skips are counted and reported at
    /// exponentially spaced totals so a slow observer cannot flood the log.
    pub fn emit(&self, event: Event) {
        if let Err(mpsc::error::TrySendError::Full(_)) = self.tx.try_send(event) {
            let dropped = self.dropped.fetch_add(1, Ordering::Relaxed) + 1;
            if dropped.is_power_of_two() {
                tracing::warn!(dropped, "observer queue is full; skipping events");
            }
        }
    }

    #[cfg(test)]
    pub fn dropped(&self) -> u64 {
        self.dropped.load(Ordering::Relaxed)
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
pub(super) struct ObservedEdge {
    pub queue: ObserverQueue,
    pub source: Endpoint,
    pub destination: Endpoint,
}

impl ObservedEdge {
    pub fn pushed(&self, directed: &DirectedFrame) -> Event {
        let transfer = FramePushed {
            source: self.source.clone(),
            destination: self.destination.clone(),
            frame_id: directed.frame.id(),
            frame_type: directed.frame.frame_type(),
            frame_name: directed.frame.name(),
            direction: directed.direction,
            timestamp: self.queue.timestamp(),
            frame_kind: directed.frame.kind(),
        };
        Event::Pushed(transfer, FrameSignal::from_frame(&directed.frame))
    }
}

pub(super) struct ObservedProcessor {
    inner: Box<dyn Processor>,
    queue: ObserverQueue,
    /// The processor's name, shared with every event instead of copied.
    name: Arc<str>,
}

impl ObservedProcessor {
    pub fn new(inner: Box<dyn Processor>, queue: ObserverQueue) -> Self {
        let name = inner.name().into();
        Self { inner, queue, name }
    }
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
        frame: FrameEnum,
        direction: FrameDirection,
        ctx: &ProcessorContext,
    ) {
        self.queue.emit(Event::Processed(FrameProcessed {
            processor_id: self.inner.id(),
            processor_name: Arc::clone(&self.name),
            frame_id: frame.id(),
            frame_type: frame.frame_type(),
            frame_name: frame.name(),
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::frames::TextFrame;

    fn setup_event() -> Event {
        Event::PipelineSetup(PipelineSetup {
            elapsed: std::time::Duration::ZERO,
            processors: Vec::new(),
        })
    }

    #[tokio::test]
    async fn full_queue_counts_skipped_events_instead_of_blocking() {
        let (queue, mut events) = ObserverQueue::new(Instant::now());
        for _ in 0..1024 {
            queue.emit(setup_event());
        }
        assert_eq!(queue.dropped(), 0);
        for _ in 0..3 {
            queue.emit(setup_event());
        }
        assert_eq!(queue.dropped(), 3);

        // Draining makes room again and the count keeps its history.
        events.recv().await.unwrap();
        queue.emit(setup_event());
        assert_eq!(queue.dropped(), 3);
    }

    #[tokio::test]
    async fn closed_queue_is_not_counted_as_backpressure() {
        let (queue, events) = ObserverQueue::new(Instant::now());
        drop(events);
        queue.emit(setup_event());
        assert_eq!(queue.dropped(), 0);
    }

    #[test]
    fn pushed_events_carry_the_frame_type_without_copying_names() {
        let (queue, _events) = ObserverQueue::new(Instant::now());
        let name: Arc<str> = "tts".into();
        let edge = ObservedEdge {
            queue,
            source: Endpoint::Processor {
                id: 7,
                name: Arc::clone(&name),
            },
            destination: Endpoint::PipelineSink,
        };
        let directed = DirectedFrame {
            frame: TextFrame::new("hello").into(),
            direction: FrameDirection::Downstream,
        };
        let Event::Pushed(transfer, signal) = edge.pushed(&directed) else {
            panic!("expected a push event");
        };
        assert!(signal.is_none());
        assert_eq!(transfer.frame_type, crate::frames::FrameType::Text);
        assert_eq!(transfer.frame_name, "TextFrame");
        assert_eq!(transfer.source.processor_id(), Some(7));
        assert!(transfer.destination.is_sink());
        let Endpoint::Processor { name: shared, .. } = &transfer.source else {
            panic!("expected a processor source");
        };
        assert!(Arc::ptr_eq(shared, &name));
    }
}
