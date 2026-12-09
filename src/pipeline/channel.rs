// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! Channel-based pipeline where each processor runs on its own tokio task.
//!
//! This replaces the mutex-chain approach with mpsc channels between processors.
//! Key features:
//!
//! - **Priority channels**: System frames use unbounded channels
//!   (checked first via `select! { biased; ... }`), ensuring interruptions and
//!   lifecycle signals are never blocked by backpressure. Control and data frames share bounded
//!   channels to preserve FIFO ordering (e.g., LLM tokens must arrive before
//!   LLMFullResponseEnd).
//! - **Bounded data channels**: Data frames use bounded channels sized by
//!   processor weight (Light=32, Standard=64, Heavy=128).
//! - **Task isolation**: Each processor runs on its own tokio task, enabling true
//!   concurrent processing.
//! - **JoinSet lifecycle**: All processor tasks are tracked via `tokio::task::JoinSet`
//!   for clean shutdown.
//! - **CancellationToken**: Cooperative cancellation per generation.

use std::panic::AssertUnwindSafe;
use std::pin::pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use futures_util::FutureExt;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinSet;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use tracing::instrument::WithSubscriber;

use crate::frames::frame_enum::FrameEnum;
use crate::frames::{FrameKind, PipelineFlushFrame};
use crate::observers::Observer;
use crate::processors::processor::{Processor, ProcessorContext, ProcessorWeight};
use crate::processors::FrameDirection;

use super::observe::{self, Event, Identity, ObservedEdge, ObservedProcessor, ObserverQueue};
use super::startup::{PipelineSetup, PipelineSetupError, ProcessorSetup, SetupProgress};

// ---------------------------------------------------------------------------
// Priority channel
// ---------------------------------------------------------------------------

/// Capacity for bounded data channels based on processor weight.
fn data_channel_capacity(weight: ProcessorWeight) -> usize {
    match weight {
        ProcessorWeight::Light => 32,
        ProcessorWeight::Standard => 64,
        ProcessorWeight::Heavy => 128,
    }
}

/// A tagged frame with its flow direction.
pub struct DirectedFrame {
    pub frame: FrameEnum,
    pub direction: FrameDirection,
}

/// Sender half of a priority channel pair.
///
/// System frames use the priority channel. Control and data frames share
/// the bounded channel so in-band control frames maintain FIFO order.
///
/// The `flushing` flag enables pipeline-wide interruption support: when set,
/// interruptible control and data frames are discarded. System frames and
/// uninterruptible frames still pass through.
#[derive(Clone)]
pub struct PrioritySender {
    priority_tx: mpsc::UnboundedSender<DirectedFrame>,
    data_tx: mpsc::Sender<DirectedFrame>,
    flushing: Arc<AtomicBool>,
    flush_boundary: Option<FlushBoundary>,
    observation: Option<ObservedEdge>,
}

#[derive(Clone)]
enum FlushBoundary {
    Empty,
    Source(mpsc::Sender<DirectedFrame>),
    Sink(mpsc::Sender<DirectedFrame>),
}

impl PrioritySender {
    /// Send a frame, routing to priority or data channel based on frame kind.
    ///
    /// System and uninterruptible frames pass through during interruption.
    pub async fn send(&self, frame: FrameEnum, direction: FrameDirection) {
        let frame = match (&self.flush_boundary, frame) {
            (Some(boundary), FrameEnum::PipelineFlush(mut probe)) => {
                let route = match boundary {
                    FlushBoundary::Source(target) => {
                        probe.returning = true;
                        (target, FrameDirection::Downstream)
                    }
                    FlushBoundary::Sink(target) if !probe.returning => {
                        (target, FrameDirection::Upstream)
                    }
                    FlushBoundary::Sink(_) | FlushBoundary::Empty => {
                        let _ = probe.completion.send(());
                        return;
                    }
                };
                let directed = DirectedFrame {
                    frame: probe.into(),
                    direction: route.1,
                };
                // The processor at this boundary also drains the target queue.
                // If it is full, complete the enqueue outside the processor task.
                if let Err(mpsc::error::TrySendError::Full(directed)) = route.0.try_send(directed) {
                    let target = route.0.clone();
                    tokio::spawn(async move {
                        let _ = target.send(directed).await;
                    });
                }
                return;
            }
            (_, frame) => frame,
        };
        let directed = DirectedFrame { frame, direction };
        let delivered = if directed.frame.kind() == FrameKind::System {
            let event = self.observation.as_ref().map(|edge| edge.pushed(&directed));
            if self.priority_tx.send(directed).is_ok() {
                event
            } else {
                tracing::warn!("PrioritySender: priority receiver dropped, frame lost");
                None
            }
        } else {
            // Single-writer invariant: only the processor task loop calls
            // start_flush/stop_flush, so Acquire/Release ordering is sufficient.
            if self.flushing.load(Ordering::Acquire) && !directed.frame.is_uninterruptible() {
                tracing::trace!(
                    frame = %directed.frame,
                    "PrioritySender: dropping data frame during flush"
                );
                return;
            }
            let event = self.observation.as_ref().map(|edge| edge.pushed(&directed));
            if self.data_tx.send(directed).await.is_ok() {
                event
            } else {
                tracing::warn!("PrioritySender: data receiver dropped, frame lost");
                None
            }
        };
        if let (Some(edge), Some(event)) = (&self.observation, delivered) {
            edge.queue.emit(event);
        }
    }

    /// Drop interruptible control and data frames sent during interruption.
    ///
    /// System and uninterruptible frames always pass through.
    /// Calling this while already flushing is a no-op (idempotent).
    pub fn start_flush(&self) {
        self.flushing.store(true, Ordering::Release);
    }

    /// Stop flushing: data frames will flow normally again.
    pub fn stop_flush(&self) {
        self.flushing.store(false, Ordering::Release);
    }

    /// Returns `true` if the sender is currently in flush mode.
    pub fn is_flushing(&self) -> bool {
        self.flushing.load(Ordering::Acquire)
    }
}

/// Receiver half of a priority channel pair.
pub struct PriorityReceiver {
    priority_rx: mpsc::UnboundedReceiver<DirectedFrame>,
    data_rx: mpsc::Receiver<DirectedFrame>,
}

impl PriorityReceiver {
    /// Receive the next frame, preferring priority frames over data frames.
    pub async fn recv(&mut self) -> Option<DirectedFrame> {
        tokio::select! {
            biased;
            Some(frame) = self.priority_rx.recv() => Some(frame),
            Some(frame) = self.data_rx.recv() => Some(frame),
            else => None,
        }
    }

    /// Receive a queued frame without waiting.
    pub fn try_recv(&mut self) -> Option<DirectedFrame> {
        self.priority_rx
            .try_recv()
            .ok()
            .or_else(|| self.data_rx.try_recv().ok())
    }

    /// Receive the next priority frame only.
    ///
    /// This is an async blocking receive on the priority channel only.
    /// Used by the two-level monitoring loop inside `tokio::select!` to check
    /// for InterruptionFrame while a Heavy processor's `process()` is running.
    pub async fn recv_priority(&mut self) -> Option<DirectedFrame> {
        self.priority_rx.recv().await
    }

    /// Drain the data channel, preserving uninterruptible frames.
    ///
    /// Returns `(preserved_frames, discarded_count)`. Preserved frames are
    /// those for which `is_uninterruptible()` returns true (e.g.,
    /// `FunctionCallResultFrame`, settings frames, `ErrorFrame`).
    pub fn drain_data_selective(&mut self) -> (Vec<DirectedFrame>, usize) {
        let mut preserved = Vec::new();
        let mut discarded = 0usize;

        while let Ok(directed) = self.data_rx.try_recv() {
            if directed.frame.is_uninterruptible() {
                preserved.push(directed);
            } else {
                discarded += 1;
            }
        }

        // Also drain priority channel — all priority frames are preserved
        // unconditionally. They were routed to the priority channel because
        // they are system frames that should not be lost.
        while let Ok(directed) = self.priority_rx.try_recv() {
            preserved.push(directed);
        }

        (preserved, discarded)
    }
}

/// Create a priority channel pair with the given data channel capacity.
fn priority_channel(data_capacity: usize) -> (PrioritySender, PriorityReceiver) {
    let (priority_tx, priority_rx) = mpsc::unbounded_channel();
    let (data_tx, data_rx) = mpsc::channel(data_capacity);
    (
        PrioritySender {
            priority_tx,
            data_tx,
            flushing: Arc::new(AtomicBool::new(false)),
            flush_boundary: None,
            observation: None,
        },
        PriorityReceiver {
            priority_rx,
            data_rx,
        },
    )
}

// ---------------------------------------------------------------------------
// ChannelPipeline
// ---------------------------------------------------------------------------

/// Generation counter for pipeline reconfiguration.
static GENERATION: AtomicU64 = AtomicU64::new(1);

/// Why a pipeline flush could not complete.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FlushError {
    /// The pipeline closed or a processor discarded the probe.
    Closed,
    /// The probe did not complete within the caller's deadline.
    TimedOut,
}

impl std::fmt::Display for FlushError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Closed => write!(f, "the pipeline closed or did not forward the flush probe"),
            Self::TimedOut => write!(f, "the pipeline flush timed out"),
        }
    }
}

impl std::error::Error for FlushError {}

#[derive(Clone, Default)]
pub struct PipelineOptions {
    /// Optional deadline for each processor's setup call.
    pub setup_timeout: Option<Duration>,
    /// Observers share a bounded queue so their work is off the pipeline path.
    pub observers: Vec<Arc<dyn Observer>>,
}

/// A channel-based pipeline where each processor runs on its own tokio task.
///
/// # Architecture
///
/// ```text
/// [Input] --(priority_channel)--> [Proc1 task] --(priority_channel)--> [Proc2 task] --> ... --> [Output]
///                                    ^                                     |
///                                    |_____(upstream priority_channel)______|
/// ```
///
/// Each processor has:
/// - An input `PriorityReceiver` for frames flowing toward it
/// - A `ProcessorContext` with senders to push output frames downstream/upstream
///
/// System frames bypass data backpressure via unbounded priority channels.
pub struct ChannelPipeline {
    /// Input sender: frames sent here enter the first processor.
    input_tx: PrioritySender,
    /// Input sender for frames injected at the downstream end.
    upstream_input_tx: PrioritySender,
    /// Output receiver: frames exiting the last processor (downstream) appear here.
    output_rx: Option<PriorityReceiver>,
    /// Upstream receiver: frames sent upstream by the first processor appear here.
    upstream_rx: Option<PriorityReceiver>,
    /// JoinSet tracking all processor tasks.
    join_set: JoinSet<()>,
    /// Cancellation token for cooperative shutdown.
    cancel_token: CancellationToken,
    /// Generation ID for this pipeline instance.
    generation_id: u64,
    setup_progress: watch::Receiver<SetupProgress>,
}

impl ChannelPipeline {
    /// Build a new channel pipeline from a list of processors.
    ///
    /// Each processor is spawned on its own tokio task. Channels are wired
    /// between adjacent processors. The returned pipeline provides an input
    /// sender and output receiver for the pipeline endpoints.
    pub fn new(processors: Vec<Box<dyn Processor>>) -> Self {
        Self::with_setup_timeout(processors, None)
    }

    /// Create a pipeline with an optional deadline for each processor's setup.
    pub fn with_setup_timeout(
        processors: Vec<Box<dyn Processor>>,
        setup_timeout: Option<Duration>,
    ) -> Self {
        Self::with_options(
            processors,
            PipelineOptions {
                setup_timeout,
                ..Default::default()
            },
        )
    }

    /// Build a pipeline with explicit setup and observation options.
    pub fn with_options(mut processors: Vec<Box<dyn Processor>>, options: PipelineOptions) -> Self {
        let PipelineOptions {
            setup_timeout,
            observers,
        } = options;
        let cancel_token = CancellationToken::new();
        let setup_complete = CancellationToken::new();
        let generation_id = GENERATION.fetch_add(1, Ordering::Relaxed);
        let mut join_set = JoinSet::new();
        let n = processors.len();
        let time_origin = Instant::now();
        let tracing_context = observers
            .iter()
            .find_map(|observer| observer.tracing_context())
            .map(|context| context.with_current_dispatcher());
        let observer_queue = if observers.is_empty() {
            None
        } else {
            let (queue, events) = ObserverQueue::new(time_origin);
            join_set.spawn(
                observe::dispatch(events, observers, cancel_token.clone())
                    .with_current_subscriber(),
            );
            Some(queue)
        };
        let (progress, setup_progress) = watch::channel(SetupProgress {
            remaining: n,
            timings: Vec::with_capacity(n),
            failure: None,
        });

        if n == 0 {
            // Empty pipeline: connect input directly to output
            let (mut input_tx, output_rx) = priority_channel(64);
            let (mut upstream_input_tx, upstream_rx) = priority_channel(32);
            input_tx.flush_boundary = Some(FlushBoundary::Empty);
            if let Some(queue) = observer_queue {
                let source = Identity {
                    id: 0,
                    name: "pipeline source".into(),
                };
                let sink = Identity {
                    id: 0,
                    name: "pipeline sink".into(),
                };
                input_tx.observation = Some(ObservedEdge {
                    queue: queue.clone(),
                    source: source.clone(),
                    destination: sink.clone(),
                });
                upstream_input_tx.observation = Some(ObservedEdge {
                    queue: queue.clone(),
                    source: sink,
                    destination: source,
                });
                queue.emit(Event::PipelineSetup(PipelineSetup {
                    elapsed: time_origin.elapsed(),
                    processors: Vec::new(),
                }));
            }
            return Self {
                input_tx,
                upstream_input_tx,
                output_rx: Some(output_rx),
                upstream_rx: Some(upstream_rx),
                join_set,
                cancel_token,
                generation_id,
                setup_progress,
            };
        }

        // Create N+1 downstream channel pairs (input→proc[0]→...→proc[N-1]→output)
        let mut down_txs: Vec<PrioritySender> = Vec::with_capacity(n + 1);
        let mut down_rxs: Vec<Option<PriorityReceiver>> = Vec::with_capacity(n + 1);
        // Channels sized by processor weight, plus a final output channel
        let caps: Vec<usize> = processors
            .iter()
            .map(|p| data_channel_capacity(p.weight()))
            .chain(std::iter::once(64))
            .collect();
        for cap in caps {
            let (tx, rx) = priority_channel(cap);
            down_txs.push(tx);
            down_rxs.push(Some(rx));
        }

        // Create N+1 upstream channel pairs
        let mut up_txs: Vec<PrioritySender> = Vec::with_capacity(n + 1);
        let mut up_rxs: Vec<Option<PriorityReceiver>> = Vec::with_capacity(n + 1);
        for _ in 0..=n {
            let (tx, rx) = priority_channel(32); // upstream is typically light traffic
            up_txs.push(tx);
            up_rxs.push(Some(rx));
        }

        if let Some(queue) = &observer_queue {
            let mut addresses = Vec::with_capacity(n + 2);
            addresses.push(Identity {
                id: 0,
                name: "pipeline source".into(),
            });
            addresses.extend(processors.iter().map(|p| Identity {
                id: p.id(),
                name: p.name().into(),
            }));
            addresses.push(Identity {
                id: 0,
                name: "pipeline sink".into(),
            });
            for (i, pair) in addresses.windows(2).enumerate() {
                down_txs[i].observation = Some(ObservedEdge {
                    queue: queue.clone(),
                    source: pair[0].clone(),
                    destination: pair[1].clone(),
                });
                up_txs[i].observation = Some(ObservedEdge {
                    queue: queue.clone(),
                    source: pair[1].clone(),
                    destination: pair[0].clone(),
                });
            }
        }

        // Turn flush probes around at each pipeline boundary before they reach
        // the caller's output receiver. The bounded channels preserve probe order.
        down_txs[n].flush_boundary = Some(FlushBoundary::Sink(up_txs[n].data_tx.clone()));
        up_txs[0].flush_boundary = Some(FlushBoundary::Source(down_txs[0].data_tx.clone()));

        // Pipeline endpoints
        let pipeline_input_tx = down_txs[0].clone();
        let pipeline_output_rx = down_rxs[n].take();
        let pipeline_output_tx = down_txs[n].clone();
        let pipeline_upstream_rx = up_rxs[0].take();

        // Replace processors with NoopProcessor placeholders so we can take ownership
        for i in 0..n {
            let processor = std::mem::replace(
                &mut processors[i],
                Box::new(NoopProcessor) as Box<dyn Processor>,
            );

            let mut down_rx = down_rxs[i]
                .take()
                .expect("BUG: down_rx[i] already taken — loop invariant violated");
            let mut up_rx = up_rxs[i + 1]
                .take()
                .expect("BUG: up_rx[i+1] already taken — loop invariant violated");
            let downstream_tx = down_txs[i + 1].clone();
            let upstream_tx = up_txs[i].clone();
            let token = cancel_token.clone();

            // ProcessorContext uses unbounded channels to prevent deadlock.
            // After each process() call, we drain these into priority channels.
            let (ctx_down_tx, mut ctx_down_rx) = mpsc::unbounded_channel::<FrameEnum>();
            let (ctx_up_tx, mut ctx_up_rx) = mpsc::unbounded_channel::<FrameEnum>();
            let ctx = ProcessorContext::new(ctx_down_tx, ctx_up_tx, token.clone(), generation_id);

            let is_heavy = processor.weight() == ProcessorWeight::Heavy;
            let observer = observer_queue.clone();
            let mut processor: Box<dyn Processor> = match &observer {
                Some(queue) => Box::new(ObservedProcessor {
                    inner: processor,
                    queue: queue.clone(),
                }),
                None => processor,
            };
            let mut ctx = ctx;
            ctx.tracing_context = tracing_context.clone();
            let progress = progress.clone();
            let setup_complete = setup_complete.clone();
            let output = pipeline_output_tx.clone();
            join_set.spawn(async move {
                let started_at = time_origin.elapsed();
                let setup = async {
                    let setup = AssertUnwindSafe(processor.setup()).catch_unwind();
                    match setup_timeout {
                        Some(timeout) => tokio::time::timeout(timeout, setup).await.map_err(|_| ()),
                        None => Ok(setup.await),
                    }
                };
                let result = tokio::select! {
                    biased;
                    _ = token.cancelled() => None,
                    result = setup => Some(result),
                };
                let failure = match result {
                    Some(Ok(Ok(()))) => None,
                    Some(Ok(Err(_))) => Some(PipelineSetupError::Panicked { processor: processor.name().into() }),
                    Some(Err(())) => Some(PipelineSetupError::TimedOut { processor: processor.name().into() }),
                    None => {
                        processor.cleanup().await;
                        return;
                    }
                };

                if let Some(error) = failure {
                    progress.send_if_modified(|state| {
                        if state.failure.is_some() {
                            return false;
                        }
                        state.failure = Some(error.clone());
                        true
                    });
                    output.send(crate::frames::ErrorFrame::new(error.to_string(), true).into(), FrameDirection::Downstream).await;
                    token.cancel();
                    processor.cleanup().await;
                    return;
                }

                let timing = ProcessorSetup {
                    processor_id: processor.id(),
                    processor_name: processor.name().into(),
                    started_at,
                    finished_at: time_origin.elapsed(),
                };
                if let Some(queue) = &observer {
                    queue.emit(Event::Setup(timing.clone()));
                }
                progress.send_modify(|state| {
                    state.remaining -= 1;
                    state.timings.push(timing);
                    if state.remaining == 0 {
                        if let Some(queue) = &observer {
                            let mut processors = state.timings.clone();
                            processors.sort_by_key(|timing| timing.started_at);
                            queue.emit(Event::PipelineSetup(PipelineSetup {
                                elapsed: time_origin.elapsed(), processors,
                            }));
                        }
                        setup_complete.cancel();
                    }
                });
                tokio::select! {
                    biased;
                    _ = token.cancelled() => {
                        processor.cleanup().await;
                        return;
                    }
                    _ = setup_complete.cancelled() => {}
                }
                tracing::debug!(
                    processor = %processor.name(),
                    weight = %if is_heavy { "Heavy" } else { "Light/Standard" },
                    "Pipeline: processor started"
                );

                'outer: loop {
                    // Wait for next input frame, background output, or cancellation.
                    // Background output (ctx channels) is also polled so that frames
                    // produced by processor-internal tasks (e.g. WS reader loops)
                    // are forwarded even when no input frames are arriving.
                    let directed = tokio::select! {
                        biased;
                        _ = token.cancelled() => break,
                        Some(d) = down_rx.recv() => d,
                        Some(d) = up_rx.recv() => d,
                        Some(frame) = ctx_down_rx.recv() => {
                            downstream_tx.send(frame, FrameDirection::Downstream).await;
                            continue;
                        }
                        Some(frame) = ctx_up_rx.recv() => {
                            upstream_tx.send(frame, FrameDirection::Upstream).await;
                            continue;
                        }
                        else => break,
                    };

                    tracing::trace!(
                        processor = %processor.name(),
                        frame = %directed.frame,
                        direction = ?directed.direction,
                        "Pipeline: dispatching"
                    );

                    if is_heavy {
                        // --- Heavy processor: two-level monitoring ---
                        // Race process() against the priority channel so we can
                        // detect InterruptionFrame while process() is blocked
                        // (e.g., streaming an LLM SSE response).

                        // Fresh interruption token for this process() call
                        let interrupt_token = CancellationToken::new();
                        ctx.set_interruption_token(interrupt_token.clone());

                        // Capture processor name before the mutable borrow
                        let proc_name = processor.name().to_string();

                        let mut buffered_priority: Vec<DirectedFrame> = Vec::new();

                        // Result of the inner monitoring loop.
                        // The process future borrows &mut processor, so all
                        // post-interruption processor access must happen after
                        // this block scope ends and the borrow is released.
                        enum MonitorResult {
                            Completed,
                            Interrupted(DirectedFrame),
                            Cancelled,
                            Panicked(String),
                        }

                        let result = {
                            let mut process_fut = pin!(
                                AssertUnwindSafe(
                                    processor.process(directed.frame, directed.direction, &ctx)
                                )
                                .catch_unwind()
                            );

                            loop {
                                tokio::select! {
                                    biased;
                                    _ = token.cancelled() => break MonitorResult::Cancelled,
                                    panic_result = &mut process_fut => {
                                        if let Err(panic_info) = panic_result {
                                            let msg = if let Some(s) = panic_info.downcast_ref::<&str>() {
                                                s.to_string()
                                            } else if let Some(s) = panic_info.downcast_ref::<String>() {
                                                s.clone()
                                            } else {
                                                "unknown panic".to_string()
                                            };
                                            break MonitorResult::Panicked(msg);
                                        }
                                        break MonitorResult::Completed;
                                    }
                                    Some(pf) = down_rx.recv_priority() => {
                                        if matches!(pf.frame, FrameEnum::Interruption(_)) {
                                            tracing::debug!(
                                                processor = %proc_name,
                                                "Pipeline: InterruptionFrame detected during Heavy process()"
                                            );

                                            // Signal the processor to break out early
                                            interrupt_token.cancel();

                                            // Wait for process() to finish cooperatively
                                            // (catch_unwind wraps this too)
                                            let _ = process_fut.await;

                                            break MonitorResult::Interrupted(pf);
                                        } else {
                                            // Non-interruption priority frame: buffer for later
                                            buffered_priority.push(pf);
                                        }
                                    }
                                    // Forward ctx output immediately during Heavy process()
                                    // so streaming frames (e.g. LLM tokens, TTS audio chunks)
                                    // reach downstream processors without waiting for process()
                                    // to complete.
                                    Some(frame) = ctx_down_rx.recv() => {
                                        downstream_tx.send(frame, FrameDirection::Downstream).await;
                                    }
                                    Some(frame) = ctx_up_rx.recv() => {
                                        upstream_tx.send(frame, FrameDirection::Upstream).await;
                                    }
                                }
                            }
                        };
                        // process_fut is dropped here — processor borrow released.

                        match result {
                            MonitorResult::Cancelled => break 'outer,
                            MonitorResult::Panicked(msg) => {
                                tracing::error!(
                                    processor = %proc_name,
                                    "Processor panicked: {msg}"
                                );
                                // Send directly to downstream priority channel (not
                                // through ctx) because we're about to break out of the
                                // loop and the context drain won't run.
                                downstream_tx.send(
                                    FrameEnum::Error(crate::frames::ErrorFrame::new(
                                        format!("Processor {proc_name} panicked: {msg}"),
                                        true,
                                    )),
                                    FrameDirection::Downstream,
                                ).await;
                                break 'outer;
                            }
                            MonitorResult::Interrupted(int_frame) => {
                                // Activate flush: any background tasks pushing
                                // data frames through this sender will have them
                                // silently dropped until we finish processing the
                                // interruption.
                                downstream_tx.start_flush();

                                // Drain stale context output selectively
                                let mut ctx_discarded = 0usize;
                                while let Ok(frame) = ctx_down_rx.try_recv() {
                                    if frame.is_uninterruptible() {
                                        downstream_tx.send(frame, FrameDirection::Downstream).await;
                                    } else {
                                        ctx_discarded += 1;
                                    }
                                }
                                while let Ok(frame) = ctx_up_rx.try_recv() {
                                    if frame.is_uninterruptible() {
                                        upstream_tx.send(frame, FrameDirection::Upstream).await;
                                    } else {
                                        ctx_discarded += 1;
                                    }
                                }
                                if ctx_discarded > 0 {
                                    tracing::debug!(
                                        processor = %proc_name,
                                        ctx_discarded,
                                        "Pipeline: drained stale context output frames"
                                    );
                                }

                                // Drain stale data channel selectively
                                let (preserved, discarded) = down_rx.drain_data_selective();
                                if discarded > 0 {
                                    tracing::debug!(
                                        processor = %proc_name,
                                        discarded,
                                        preserved = preserved.len(),
                                        "Pipeline: drained stale data frames"
                                    );
                                }

                                // Re-inject preserved frames in their original direction
                                for pf in preserved {
                                    match pf.direction {
                                        FrameDirection::Downstream => {
                                            downstream_tx.send(pf.frame, pf.direction).await;
                                        }
                                        FrameDirection::Upstream => {
                                            upstream_tx.send(pf.frame, pf.direction).await;
                                        }
                                    }
                                }

                                // Dispatch InterruptionFrame to process() for cleanup
                                ctx.set_interruption_token(CancellationToken::new());
                                processor.process(
                                    int_frame.frame,
                                    int_frame.direction,
                                    &ctx,
                                ).await;

                                // Drain context output from interruption dispatch.
                                // NOTE: Flush is still active here by design. Any
                                // interruptible data frames emitted during InterruptionFrame
                                // processing will be dropped by the flush gate. This is
                                // intentional — the processor should only emit control/system
                                // frames during interruption handling.
                                while let Ok(frame) = ctx_down_rx.try_recv() {
                                    downstream_tx.send(frame, FrameDirection::Downstream).await;
                                }
                                while let Ok(frame) = ctx_up_rx.try_recv() {
                                    upstream_tx.send(frame, FrameDirection::Upstream).await;
                                }

                                // Deactivate flush: interruption processing is
                                // complete, data frames may flow normally again.
                                downstream_tx.stop_flush();

                                // Re-dispatch any buffered priority frames
                                for pf in buffered_priority.drain(..) {
                                    processor.process(pf.frame, pf.direction, &ctx).await;
                                    while let Ok(frame) = ctx_down_rx.try_recv() {
                                        downstream_tx.send(frame, FrameDirection::Downstream).await;
                                    }
                                    while let Ok(frame) = ctx_up_rx.try_recv() {
                                        upstream_tx.send(frame, FrameDirection::Upstream).await;
                                    }
                                }

                                continue;
                            }
                            MonitorResult::Completed => {
                                // Re-dispatch any buffered priority frames
                                for pf in buffered_priority.drain(..) {
                                    processor.process(pf.frame, pf.direction, &ctx).await;
                                    while let Ok(frame) = ctx_down_rx.try_recv() {
                                        downstream_tx.send(frame, FrameDirection::Downstream).await;
                                    }
                                    while let Ok(frame) = ctx_up_rx.try_recv() {
                                        upstream_tx.send(frame, FrameDirection::Upstream).await;
                                    }
                                }
                            }
                        }
                    } else {
                        // --- Light/Standard: simple direct call ---
                        let result = AssertUnwindSafe(
                            processor.process(directed.frame, directed.direction, &ctx),
                        )
                        .catch_unwind()
                        .await;

                        if let Err(panic_info) = result {
                            let msg = if let Some(s) = panic_info.downcast_ref::<&str>() {
                                s.to_string()
                            } else if let Some(s) = panic_info.downcast_ref::<String>() {
                                s.clone()
                            } else {
                                "unknown panic".to_string()
                            };
                            tracing::error!(
                                processor = %processor,
                                "Processor panicked: {msg}"
                            );
                            // Send directly to downstream priority channel (not
                            // through ctx) because we're about to break out of the
                            // loop and the context drain won't run.
                            downstream_tx.send(
                                FrameEnum::Error(crate::frames::ErrorFrame::new(
                                    format!("Processor {} panicked: {msg}", processor.name()),
                                    true,
                                )),
                                FrameDirection::Downstream,
                            ).await;
                            break;
                        }
                    }

                    // Drain all context output into priority channels before
                    // accepting the next input. This ensures correct ordering:
                    // all output from processing frame N is forwarded before
                    // frame N+1 is consumed.
                    while let Ok(frame) = ctx_down_rx.try_recv() {
                        downstream_tx.send(frame, FrameDirection::Downstream).await;
                    }
                    while let Ok(frame) = ctx_up_rx.try_recv() {
                        upstream_tx.send(frame, FrameDirection::Upstream).await;
                    }
                }

                processor.cleanup().await;
                tracing::debug!(processor = %processor.name(), "Pipeline: processor stopped");
            });
        }

        Self {
            input_tx: pipeline_input_tx,
            upstream_input_tx: up_txs[n].clone(),
            output_rx: pipeline_output_rx,
            upstream_rx: pipeline_upstream_rx,
            join_set,
            cancel_token,
            generation_id,
            setup_progress,
        }
    }

    /// Wait for all processors to finish setup and return their startup timings.
    pub async fn wait_for_setup(&self) -> Result<Vec<ProcessorSetup>, PipelineSetupError> {
        let mut progress = self.setup_progress.clone();
        loop {
            {
                let state = progress.borrow_and_update();
                if let Some(error) = &state.failure {
                    return Err(error.clone());
                }
                if state.remaining == 0 {
                    return Ok(state.timings.clone());
                }
            }
            tokio::select! {
                biased;
                result = progress.changed() => {
                    result.map_err(|_| PipelineSetupError::Cancelled)?;
                }
                _ = self.cancel_token.cancelled() => return Err(PipelineSetupError::Cancelled),
            }
        }
    }

    /// Get the pipeline's input sender for injecting frames.
    pub fn input(&self) -> &PrioritySender {
        &self.input_tx
    }

    /// Take the downstream output receiver. Can only be called once.
    pub fn take_output(&mut self) -> Option<PriorityReceiver> {
        self.output_rx.take()
    }

    /// Take the upstream output receiver. Can only be called once.
    /// Returns frames sent upstream by the first processor in the pipeline.
    pub fn take_upstream(&mut self) -> Option<PriorityReceiver> {
        self.upstream_rx.take()
    }

    /// Get the cancellation token.
    pub fn cancel_token(&self) -> &CancellationToken {
        &self.cancel_token
    }

    /// Get the generation ID.
    pub fn generation_id(&self) -> u64 {
        self.generation_id
    }

    /// Send a frame into the pipeline.
    pub async fn send(&self, frame: FrameEnum) {
        self.queue_frame(frame, FrameDirection::Downstream).await;
    }

    /// Inject a frame at the pipeline end selected by its direction.
    pub async fn queue_frame(&self, frame: FrameEnum, direction: FrameDirection) {
        let sender = match direction {
            FrameDirection::Downstream => &self.input_tx,
            FrameDirection::Upstream => &self.upstream_input_tx,
        };
        sender.send(frame, direction).await;
    }

    /// Wait for ordered work ahead of the flush to cross the pipeline in both
    /// directions. Keep draining output during the flush if it can fill the
    /// bounded output channel.
    pub async fn flush_pipeline(&self, timeout: Duration) -> Result<(), FlushError> {
        self.flush_with_timeout(Some(timeout)).await
    }

    pub(super) async fn flush_with_timeout(
        &self,
        timeout: Option<Duration>,
    ) -> Result<(), FlushError> {
        let (completion, reached_sink) = oneshot::channel();
        let flush = async {
            self.send(PipelineFlushFrame::new(completion).into()).await;
            reached_sink.await.map_err(|_| FlushError::Closed)
        };
        tokio::select! {
            _ = self.cancel_token.cancelled() => Err(FlushError::Closed),
            result = async {
                match timeout {
                    Some(timeout) => tokio::time::timeout(timeout, flush).await.map_err(|_| FlushError::TimedOut)?,
                    None => flush.await,
                }
            } => result,
        }
    }

    /// Cancel the pipeline and wait for all tasks to finish.
    pub async fn shutdown(mut self) {
        // Drop input sender to prevent new frames from entering
        drop(self.input_tx);
        drop(self.upstream_input_tx);
        drop(self.output_rx.take());
        drop(self.upstream_rx.take());
        self.cancel_token.cancel();
        while let Some(result) = self.join_set.join_next().await {
            if let Err(e) = result {
                tracing::error!("ChannelPipeline: processor task panicked during shutdown: {e}");
            }
        }
    }
}

/// A no-op processor used as a placeholder during construction.
struct NoopProcessor;

impl std::fmt::Debug for NoopProcessor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "NoopProcessor")
    }
}

impl std::fmt::Display for NoopProcessor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Noop")
    }
}

#[async_trait::async_trait]
impl Processor for NoopProcessor {
    fn name(&self) -> &str {
        "Noop"
    }
    fn id(&self) -> u64 {
        0
    }
    async fn process(
        &mut self,
        _frame: FrameEnum,
        _direction: FrameDirection,
        _ctx: &ProcessorContext,
    ) {
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::frames::{
        EndFrame, LLMFullResponseEndFrame, LLMFullResponseStartFrame, LLMTextFrame, TextFrame,
    };

    /// Simple passthrough processor for testing.
    struct PassthroughProc {
        id: u64,
        name: &'static str,
    }

    impl PassthroughProc {
        fn new(id: u64, name: &'static str) -> Self {
            Self { id, name }
        }
    }

    impl std::fmt::Debug for PassthroughProc {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "PassthroughProc({})", self.name)
        }
    }
    impl std::fmt::Display for PassthroughProc {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "{}", self.name)
        }
    }

    #[async_trait::async_trait]
    impl Processor for PassthroughProc {
        fn name(&self) -> &str {
            self.name
        }
        fn id(&self) -> u64 {
            self.id
        }

        async fn process(
            &mut self,
            frame: FrameEnum,
            _direction: FrameDirection,
            ctx: &ProcessorContext,
        ) {
            ctx.send_downstream(frame);
        }
    }

    /// UpperCase processor for testing text transformation.
    struct UpperProc;

    impl std::fmt::Debug for UpperProc {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "UpperProc")
        }
    }
    impl std::fmt::Display for UpperProc {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "Upper")
        }
    }

    #[async_trait::async_trait]
    impl Processor for UpperProc {
        fn name(&self) -> &str {
            "Upper"
        }
        fn id(&self) -> u64 {
            1
        }
        fn weight(&self) -> ProcessorWeight {
            ProcessorWeight::Light
        }

        async fn process(
            &mut self,
            frame: FrameEnum,
            _direction: FrameDirection,
            ctx: &ProcessorContext,
        ) {
            match frame {
                FrameEnum::Text(mut text) => {
                    text.text = text.text.to_uppercase();
                    ctx.send_downstream(FrameEnum::Text(text));
                }
                other => ctx.send_downstream(other),
            }
        }
    }

    struct SetupProcessor {
        id: u64,
        name: &'static str,
        stall: bool,
    }

    crate::impl_processor!(SetupProcessor);

    #[async_trait::async_trait]
    impl Processor for SetupProcessor {
        fn name(&self) -> &str {
            self.name
        }
        fn id(&self) -> u64 {
            self.id
        }
        async fn setup(&mut self) {
            if self.stall {
                std::future::pending::<()>().await;
            }
        }
        async fn process(
            &mut self,
            frame: FrameEnum,
            direction: FrameDirection,
            ctx: &ProcessorContext,
        ) {
            ctx.send(frame, direction);
        }
    }

    #[tokio::test]
    async fn startup_returns_timings_and_reports_timeout() {
        let ready = ChannelPipeline::new(vec![Box::new(SetupProcessor {
            id: 1,
            name: "ready",
            stall: false,
        })]);
        let timings = ready.wait_for_setup().await.unwrap();
        assert_eq!(timings.len(), 1);
        assert_eq!(timings[0].processor_name, "ready");
        assert!(timings[0].finished_at >= timings[0].started_at);
        ready.shutdown().await;

        let mut stalled = ChannelPipeline::with_setup_timeout(
            vec![Box::new(SetupProcessor {
                id: 2,
                name: "stalled",
                stall: true,
            })],
            Some(Duration::from_millis(10)),
        );
        assert_eq!(
            stalled.wait_for_setup().await,
            Err(PipelineSetupError::TimedOut {
                processor: "stalled".into()
            })
        );
        let mut output = stalled.take_output().unwrap();
        let error = output.recv().await.unwrap();
        assert!(matches!(error.frame, FrameEnum::Error(e) if e.fatal));
        stalled.shutdown().await;
    }

    #[tokio::test]
    async fn upstream_injection_starts_at_the_tail() {
        let mut pipeline = ChannelPipeline::new(vec![
            Box::new(SetupProcessor {
                id: 1,
                name: "head",
                stall: false,
            }),
            Box::new(SetupProcessor {
                id: 2,
                name: "tail",
                stall: false,
            }),
        ]);
        let mut upstream = pipeline.take_upstream().unwrap();
        pipeline
            .queue_frame(TextFrame::new("upstream").into(), FrameDirection::Upstream)
            .await;
        let directed = tokio::time::timeout(Duration::from_secs(1), upstream.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(directed.direction, FrameDirection::Upstream);
        assert!(matches!(directed.frame, FrameEnum::Text(text) if text.text == "upstream"));
        pipeline.shutdown().await;
    }

    struct PipelineEventRecorder(mpsc::UnboundedSender<&'static str>);

    #[async_trait::async_trait]
    impl Observer for PipelineEventRecorder {
        async fn on_processor_setup(&self, data: &ProcessorSetup) {
            assert_eq!(data.processor_name, "observed");
            self.0.send("setup").unwrap();
        }

        async fn on_pipeline_setup(&self, data: &PipelineSetup) {
            assert_eq!(data.processors.len(), 1);
            assert!(data.elapsed >= data.processors[0].finished_at);
            self.0.send("ready").unwrap();
        }

        async fn on_process_frame(&self, data: &crate::observers::FrameProcessed) {
            assert_eq!(data.processor_name, "observed");
            assert_eq!(data.frame_name, "TextFrame");
            self.0.send("processed").unwrap();
        }

        async fn on_push_frame(&self, data: &crate::observers::FramePushed) {
            let event = match data.source_name.as_str() {
                "pipeline source" => "input",
                "observed" => "output",
                other => panic!("unexpected source {other}"),
            };
            self.0.send(event).unwrap();
        }
    }

    #[tokio::test]
    async fn observers_receive_setup_process_and_push_events() {
        let (tx, mut rx) = mpsc::unbounded_channel();
        let options = PipelineOptions {
            observers: vec![Arc::new(PipelineEventRecorder(tx))],
            ..Default::default()
        };
        let mut pipeline = ChannelPipeline::with_options(
            vec![Box::new(PassthroughProc::new(1, "observed"))],
            options,
        );
        let mut output = pipeline.take_output().unwrap();
        pipeline.wait_for_setup().await.unwrap();
        pipeline.send(TextFrame::new("observed text").into()).await;
        let mut events = tokio::time::timeout(Duration::from_secs(1), async {
            assert!(matches!(
                output.recv().await.unwrap().frame,
                FrameEnum::Text(_)
            ));
            let mut events = Vec::new();
            for _ in 0..5 {
                events.push(rx.recv().await.unwrap());
            }
            events
        })
        .await
        .unwrap();
        events.sort_unstable();
        assert_eq!(events, ["input", "output", "processed", "ready", "setup"]);
        pipeline.shutdown().await;
    }

    #[tokio::test]
    async fn signals_report_typed_values_once_across_pipeline_hops() {
        use crate::frames::{BotStartedSpeakingFrame, MetricsFrame};
        use crate::metrics::{MetricRecord, TTFBMetricsData};
        use crate::observers::{FramePushed, FrameSignal, SpeechEvent};

        struct SignalRecorder(mpsc::UnboundedSender<Option<FrameSignal>>);

        #[async_trait::async_trait]
        impl Observer for SignalRecorder {
            async fn on_push_frame(&self, transfer: &FramePushed) {
                if transfer.frame_name == "TextFrame"
                    && transfer.destination_name == "pipeline sink"
                {
                    self.0.send(None).unwrap();
                }
            }

            async fn on_signal(&self, _transfer: &FramePushed, signal: &FrameSignal) {
                self.0.send(Some(signal.clone())).unwrap();
            }
        }

        let (tx, mut rx) = mpsc::unbounded_channel();
        let pipeline = ChannelPipeline::with_options(
            vec![
                Box::new(PassthroughProc::new(1, "first")),
                Box::new(PassthroughProc::new(2, "second")),
            ],
            PipelineOptions {
                observers: vec![Arc::new(SignalRecorder(tx))],
                ..Default::default()
            },
        );
        let record = MetricRecord::Ttfb(TTFBMetricsData {
            processor: "service".into(),
            model: Some("model".into()),
            value: 0.25,
        });
        pipeline
            .send(MetricsFrame::from_records(vec![record]).into())
            .await;
        pipeline.send(BotStartedSpeakingFrame::new().into()).await;
        pipeline
            .send(TextFrame::new("end of observed traffic").into())
            .await;

        tokio::time::timeout(Duration::from_secs(1), async {
            let Some(FrameSignal::Metrics(records)) = rx.recv().await.unwrap() else {
                panic!("expected service metrics");
            };
            assert!(matches!(&records[..], [MetricRecord::Ttfb(data)] if data.value == 0.25));
            assert!(matches!(
                rx.recv().await.unwrap(),
                Some(FrameSignal::Speech(SpeechEvent::BotStarted))
            ));
            assert!(rx.recv().await.unwrap().is_none());
        })
        .await
        .unwrap();
        pipeline.shutdown().await;
    }

    #[tokio::test]
    async fn test_empty_pipeline() {
        let mut pipeline = ChannelPipeline::new(vec![]);
        let mut output = pipeline.take_output().unwrap();

        pipeline
            .send(FrameEnum::Text(TextFrame::new("hello")))
            .await;

        let received = output.recv().await.unwrap();
        match received.frame {
            FrameEnum::Text(text) => assert_eq!(text.text, "hello"),
            _ => panic!("Expected Text"),
        }

        pipeline.shutdown().await;
    }

    #[tokio::test]
    async fn test_single_passthrough() {
        let procs: Vec<Box<dyn Processor>> = vec![Box::new(PassthroughProc::new(1, "PT"))];
        let mut pipeline = ChannelPipeline::new(procs);
        let mut output = pipeline.take_output().unwrap();

        pipeline.send(FrameEnum::Text(TextFrame::new("test"))).await;

        let received = tokio::time::timeout(std::time::Duration::from_millis(100), output.recv())
            .await
            .expect("timeout")
            .expect("channel closed");

        match received.frame {
            FrameEnum::Text(text) => assert_eq!(text.text, "test"),
            _ => panic!("Expected Text"),
        }

        pipeline.shutdown().await;
    }

    #[tokio::test]
    async fn test_uppercase_transform() {
        let procs: Vec<Box<dyn Processor>> = vec![Box::new(UpperProc)];
        let mut pipeline = ChannelPipeline::new(procs);
        let mut output = pipeline.take_output().unwrap();

        pipeline
            .send(FrameEnum::Text(TextFrame::new("hello world")))
            .await;

        let received = tokio::time::timeout(std::time::Duration::from_millis(100), output.recv())
            .await
            .expect("timeout")
            .expect("channel closed");

        match received.frame {
            FrameEnum::Text(text) => assert_eq!(text.text, "HELLO WORLD"),
            _ => panic!("Expected Text"),
        }

        pipeline.shutdown().await;
    }

    #[tokio::test]
    async fn test_two_processor_chain() {
        let procs: Vec<Box<dyn Processor>> = vec![
            Box::new(PassthroughProc::new(1, "PT1")),
            Box::new(UpperProc),
        ];
        let mut pipeline = ChannelPipeline::new(procs);
        let mut output = pipeline.take_output().unwrap();

        pipeline
            .send(FrameEnum::Text(TextFrame::new("chain test")))
            .await;

        let received = tokio::time::timeout(std::time::Duration::from_millis(200), output.recv())
            .await
            .expect("timeout")
            .expect("channel closed");

        match received.frame {
            FrameEnum::Text(text) => assert_eq!(text.text, "CHAIN TEST"),
            _ => panic!("Expected Text"),
        }

        pipeline.shutdown().await;
    }

    #[tokio::test]
    async fn test_priority_system_frame() {
        let procs: Vec<Box<dyn Processor>> = vec![Box::new(PassthroughProc::new(1, "PT"))];
        let mut pipeline = ChannelPipeline::new(procs);
        let mut output = pipeline.take_output().unwrap();

        pipeline
            .send(crate::frames::StartFrame::default().into())
            .await;

        let received = tokio::time::timeout(std::time::Duration::from_millis(100), output.recv())
            .await
            .expect("timeout")
            .expect("channel closed");

        assert!(matches!(received.frame, FrameEnum::Start(_)));

        pipeline.shutdown().await;
    }

    #[tokio::test]
    async fn ordered_end_follows_data_across_pipeline() {
        let mut pipeline = ChannelPipeline::new(vec![Box::new(PassthroughProc::new(1, "PT"))]);
        pipeline.send(TextFrame::new("before end").into()).await;
        pipeline.send(EndFrame::new().into()).await;
        let mut output = pipeline.take_output().unwrap();
        tokio::time::timeout(Duration::from_secs(1), async {
            assert!(matches!(
                output.recv().await.unwrap().frame,
                FrameEnum::Text(_)
            ));
            assert!(matches!(
                output.recv().await.unwrap().frame,
                FrameEnum::End(_)
            ));
        })
        .await
        .unwrap();
        pipeline.shutdown().await;
    }

    struct EchoTurnaround {
        id: u64,
        name: &'static str,
        tail: bool,
    }

    crate::impl_processor!(EchoTurnaround);

    #[async_trait::async_trait]
    impl Processor for EchoTurnaround {
        fn name(&self) -> &str {
            self.name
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
            match (&frame, direction, self.tail) {
                (FrameEnum::Text(text), FrameDirection::Downstream, true)
                    if text.text == "request" =>
                {
                    ctx.send_upstream(frame);
                }
                (FrameEnum::Text(text), FrameDirection::Upstream, false)
                    if text.text == "request" =>
                {
                    ctx.send_downstream(TextFrame::new("reply").into());
                }
                _ => ctx.send(frame, direction),
            }
        }
    }

    #[tokio::test]
    async fn concurrent_flushes_wait_for_upstream_work_to_return() {
        let mut pipeline = ChannelPipeline::new(vec![
            Box::new(EchoTurnaround {
                id: 1,
                name: "head",
                tail: false,
            }),
            Box::new(EchoTurnaround {
                id: 2,
                name: "tail",
                tail: true,
            }),
        ]);
        let mut output = pipeline.take_output().unwrap();
        pipeline.send(TextFrame::new("request").into()).await;
        let timeout = Duration::from_secs(1);
        let (first, second) = tokio::join!(
            pipeline.flush_pipeline(timeout),
            pipeline.flush_pipeline(timeout)
        );
        assert_eq!(first, Ok(()));
        assert_eq!(second, Ok(()));
        let ready = output
            .data_rx
            .try_recv()
            .expect("reply already reached the sink");
        assert!(matches!(ready.frame, FrameEnum::Text(text) if text.text == "reply"));
        assert!(
            output.data_rx.try_recv().is_err(),
            "probes must stay inside the pipeline"
        );
        pipeline.shutdown().await;
    }

    /// Regression test: LLMText tokens must arrive before LLMFullResponseEnd.
    ///
    /// Before the fix, LLMFullResponseStart/End were Control frames routed to the
    /// unbounded priority channel, while LLMText was Data routed to the bounded
    /// data channel. The biased select delivered Control before Data, breaking
    /// FIFO ordering and defeating incremental LLM-to-TTS streaming.
    #[tokio::test]
    async fn test_llm_token_ordering_preserved() {
        let procs: Vec<Box<dyn Processor>> = vec![Box::new(PassthroughProc::new(1, "PT"))];
        let mut pipeline = ChannelPipeline::new(procs);
        let mut output = pipeline.take_output().unwrap();

        // Send frames in expected order: Start, tokens, End
        let frames = vec![
            FrameEnum::LLMFullResponseStart(LLMFullResponseStartFrame::new()),
            FrameEnum::LLMText(LLMTextFrame::new("Hello ".into())),
            FrameEnum::LLMText(LLMTextFrame::new("world.".into())),
            FrameEnum::LLMFullResponseEnd(LLMFullResponseEndFrame::new()),
        ];
        for f in frames {
            pipeline.send(f).await;
        }

        // Verify arrival order matches send order
        let expected_names = [
            "LLMFullResponseStartFrame",
            "LLMTextFrame",
            "LLMTextFrame",
            "LLMFullResponseEndFrame",
        ];
        for expected_name in &expected_names {
            let received =
                tokio::time::timeout(std::time::Duration::from_millis(200), output.recv())
                    .await
                    .expect("timeout waiting for frame")
                    .expect("channel closed");

            assert_eq!(
                received.frame.name(),
                *expected_name,
                "Frame ordering violated: expected {} but got {}",
                expected_name,
                received.frame.name()
            );
        }

        pipeline.shutdown().await;
    }

    #[tokio::test]
    async fn test_cancellation() {
        let procs: Vec<Box<dyn Processor>> = vec![Box::new(PassthroughProc::new(1, "PT"))];
        let pipeline = ChannelPipeline::new(procs);

        assert!(!pipeline.cancel_token().is_cancelled());
        assert!(pipeline.generation_id() > 0);

        pipeline.shutdown().await;
        // After shutdown, cancel token is cancelled
    }

    #[tokio::test]
    async fn test_multiple_frames() {
        let procs: Vec<Box<dyn Processor>> = vec![Box::new(UpperProc)];
        let mut pipeline = ChannelPipeline::new(procs);
        let mut output = pipeline.take_output().unwrap();

        for i in 0..5 {
            pipeline
                .send(FrameEnum::Text(TextFrame::new(format!("msg{}", i))))
                .await;
        }

        for i in 0..5 {
            let received =
                tokio::time::timeout(std::time::Duration::from_millis(200), output.recv())
                    .await
                    .expect("timeout")
                    .expect("channel closed");

            match received.frame {
                FrameEnum::Text(text) => {
                    assert_eq!(text.text, format!("MSG{}", i));
                }
                _ => panic!("Expected Text"),
            }
        }

        pipeline.shutdown().await;
    }

    #[test]
    fn test_data_channel_capacity() {
        assert_eq!(data_channel_capacity(ProcessorWeight::Light), 32);
        assert_eq!(data_channel_capacity(ProcessorWeight::Standard), 64);
        assert_eq!(data_channel_capacity(ProcessorWeight::Heavy), 128);
    }

    /// Processor that echoes text frames upstream instead of downstream.
    struct UpstreamEchoProc;

    impl std::fmt::Debug for UpstreamEchoProc {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "UpstreamEchoProc")
        }
    }
    impl std::fmt::Display for UpstreamEchoProc {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "UpstreamEcho")
        }
    }

    #[async_trait::async_trait]
    impl Processor for UpstreamEchoProc {
        fn name(&self) -> &str {
            "UpstreamEcho"
        }
        fn id(&self) -> u64 {
            2
        }

        async fn process(
            &mut self,
            frame: FrameEnum,
            _direction: FrameDirection,
            ctx: &ProcessorContext,
        ) {
            // Send text frames upstream, others downstream
            match &frame {
                FrameEnum::Text(_) => ctx.send_upstream(frame),
                _ => ctx.send_downstream(frame),
            }
        }
    }

    #[tokio::test]
    async fn test_upstream_frame_flow() {
        let procs: Vec<Box<dyn Processor>> = vec![Box::new(UpstreamEchoProc)];
        let mut pipeline = ChannelPipeline::new(procs);
        let mut upstream = pipeline.take_upstream().unwrap();

        pipeline
            .send(FrameEnum::Text(TextFrame::new("upstream test")))
            .await;

        let received = tokio::time::timeout(std::time::Duration::from_millis(100), upstream.recv())
            .await
            .expect("timeout")
            .expect("channel closed");

        match received.frame {
            FrameEnum::Text(text) => assert_eq!(text.text, "upstream test"),
            _ => panic!("Expected Text"),
        }

        pipeline.shutdown().await;
    }

    #[tokio::test]
    async fn test_take_output_twice_returns_none() {
        let mut pipeline = ChannelPipeline::new(vec![]);
        assert!(pipeline.take_output().is_some());
        assert!(pipeline.take_output().is_none());
        pipeline.shutdown().await;
    }

    // -- drain_data_selective tests -------------------------------------------

    #[tokio::test]
    async fn test_drain_data_selective_preserves_uninterruptible() {
        let (tx, mut rx) = priority_channel(64);

        // Send a mix of data and uninterruptible frames
        tx.send(
            FrameEnum::Text(TextFrame::new("discard me")),
            FrameDirection::Downstream,
        )
        .await;
        tx.send(FrameEnum::End(EndFrame::new()), FrameDirection::Downstream)
            .await;
        tx.send(
            FrameEnum::Text(TextFrame::new("discard too")),
            FrameDirection::Downstream,
        )
        .await;
        tx.send(
            FrameEnum::Error(crate::frames::ErrorFrame::new("keep me", false)),
            FrameDirection::Downstream,
        )
        .await;

        // Give channels time to deliver
        tokio::task::yield_now().await;

        let (preserved, discarded) = rx.drain_data_selective();

        assert_eq!(discarded, 2, "should discard 2 TextFrames");
        assert_eq!(
            preserved.len(),
            2,
            "should preserve EndFrame and ErrorFrame"
        );

        let names: Vec<&str> = preserved.iter().map(|p| p.frame.name()).collect();
        assert!(names.contains(&"EndFrame"));
        assert!(names.contains(&"ErrorFrame"));
    }

    #[tokio::test]
    async fn test_drain_data_selective_empty_channel() {
        let (_tx, mut rx) = priority_channel(64);
        let (preserved, discarded) = rx.drain_data_selective();
        assert_eq!(preserved.len(), 0);
        assert_eq!(discarded, 0);
    }

    // -- Heavy processor interruption tests -----------------------------------

    /// A slow Heavy processor that simulates LLM streaming by sleeping in a loop,
    /// checking the interruption token between iterations.
    struct SlowHeavyProc {
        /// How many 10ms sleep iterations to do before completing.
        iterations: usize,
        /// Set to true if process() was interrupted.
        was_interrupted: bool,
        /// Count of frames processed.
        frames_processed: usize,
    }

    impl SlowHeavyProc {
        fn new(iterations: usize) -> Self {
            Self {
                iterations,
                was_interrupted: false,
                frames_processed: 0,
            }
        }
    }

    impl std::fmt::Debug for SlowHeavyProc {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "SlowHeavyProc")
        }
    }
    impl std::fmt::Display for SlowHeavyProc {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "SlowHeavy")
        }
    }

    #[async_trait::async_trait]
    impl Processor for SlowHeavyProc {
        fn name(&self) -> &str {
            "SlowHeavy"
        }
        fn id(&self) -> u64 {
            42
        }
        fn weight(&self) -> ProcessorWeight {
            ProcessorWeight::Heavy
        }

        async fn process(
            &mut self,
            frame: FrameEnum,
            _direction: FrameDirection,
            ctx: &ProcessorContext,
        ) {
            self.frames_processed += 1;

            match frame {
                FrameEnum::Text(_) => {
                    // Simulate slow streaming: sleep in a loop, checking token
                    for i in 0..self.iterations {
                        tokio::select! {
                            biased;
                            _ = ctx.interruption_token().cancelled() => {
                                self.was_interrupted = true;
                                // Emit partial output to verify drain
                                ctx.send_downstream(FrameEnum::Text(
                                    TextFrame::new(format!("partial-{}", i))
                                ));
                                return;
                            }
                            _ = tokio::time::sleep(std::time::Duration::from_millis(10)) => {
                                ctx.send_downstream(FrameEnum::Text(
                                    TextFrame::new(format!("token-{}", i))
                                ));
                            }
                        }
                    }
                }
                FrameEnum::Interruption(_) => {
                    // Forward interruption downstream
                    ctx.send_downstream(frame);
                }
                other => {
                    ctx.send_downstream(other);
                }
            }
        }
    }

    #[tokio::test]
    async fn test_heavy_processor_interruption() {
        use crate::frames::InterruptionFrame;

        // Create a pipeline with a slow heavy processor (100 iterations = ~1s)
        let procs: Vec<Box<dyn Processor>> = vec![Box::new(SlowHeavyProc::new(100))];
        let mut pipeline = ChannelPipeline::new(procs);
        let mut output = pipeline.take_output().unwrap();

        // Send a text frame that will trigger the slow processing
        pipeline
            .send(FrameEnum::Text(TextFrame::new("hello")))
            .await;

        // Wait a bit for processing to start
        tokio::time::sleep(std::time::Duration::from_millis(30)).await;

        // Send InterruptionFrame while process() is running
        pipeline
            .send(FrameEnum::Interruption(InterruptionFrame::new()))
            .await;

        // Collect output frames with a timeout
        let mut received_frames = Vec::new();
        while let Ok(Some(directed)) =
            tokio::time::timeout(std::time::Duration::from_millis(500), output.recv()).await
        {
            received_frames.push(directed.frame);
            // Stop after seeing the interruption frame
            if matches!(received_frames.last(), Some(FrameEnum::Interruption(_))) {
                break;
            }
        }

        // Verify we got the InterruptionFrame (it was dispatched after interruption)
        let has_interruption = received_frames
            .iter()
            .any(|f| matches!(f, FrameEnum::Interruption(_)));
        assert!(
            has_interruption,
            "InterruptionFrame should be forwarded through the pipeline"
        );

        // Verify the processor was interrupted quickly (not all 100 iterations)
        // We should have far fewer than 100 token-N frames
        let token_count = received_frames
            .iter()
            .filter(|f| matches!(f, FrameEnum::Text(_)))
            .count();
        assert!(
            token_count < 50,
            "Slow processor should be interrupted early, got {} tokens",
            token_count
        );

        pipeline.shutdown().await;
    }

    #[tokio::test]
    async fn test_heavy_processor_normal_completion() {
        // Verify Heavy processors still work normally without interruption
        let procs: Vec<Box<dyn Processor>> = vec![
            Box::new(SlowHeavyProc::new(3)), // 3 iterations = ~30ms
        ];
        let mut pipeline = ChannelPipeline::new(procs);
        let mut output = pipeline.take_output().unwrap();

        pipeline.send(FrameEnum::Text(TextFrame::new("test"))).await;

        // Collect all output
        let mut received = Vec::new();
        while let Ok(Some(directed)) =
            tokio::time::timeout(std::time::Duration::from_millis(500), output.recv()).await
        {
            received.push(directed.frame);
        }

        // Should get all 3 tokens
        let token_count = received
            .iter()
            .filter(|f| matches!(f, FrameEnum::Text(_)))
            .count();
        assert_eq!(
            token_count, 3,
            "Should complete all iterations without interruption"
        );

        pipeline.shutdown().await;
    }

    // -- PrioritySender flush flag tests --------------------------------------

    #[tokio::test]
    async fn test_priority_sender_flush_drops_data() {
        let (tx, mut rx) = priority_channel(64);

        // Start flushing
        tx.start_flush();
        assert!(tx.is_flushing());

        // Send a data frame (TextFrame is Data kind)
        tx.send(
            FrameEnum::Text(TextFrame::new("should be dropped")),
            FrameDirection::Downstream,
        )
        .await;

        // The data frame should NOT be received (channel should be empty)
        let result = tokio::time::timeout(std::time::Duration::from_millis(50), rx.recv()).await;
        assert!(
            result.is_err(),
            "Data frame should have been dropped during flush, but was received"
        );
    }

    #[tokio::test]
    async fn test_priority_sender_flush_passes_system() {
        use crate::frames::InterruptionFrame;

        let (tx, mut rx) = priority_channel(64);

        // Start flushing
        tx.start_flush();
        assert!(tx.is_flushing());

        // Send a system frame (InterruptionFrame is System kind)
        tx.send(
            FrameEnum::Interruption(InterruptionFrame::new()),
            FrameDirection::Downstream,
        )
        .await;

        // The system frame SHOULD be received even during flush
        let result = tokio::time::timeout(std::time::Duration::from_millis(50), rx.recv()).await;
        assert!(
            result.is_ok(),
            "System frame should pass through during flush"
        );
        let directed = result.unwrap().expect("channel should not be closed");
        assert!(
            matches!(directed.frame, FrameEnum::Interruption(_)),
            "Expected InterruptionFrame, got {}",
            directed.frame.name()
        );
    }

    #[tokio::test]
    async fn test_priority_sender_flush_toggle() {
        let (tx, mut rx) = priority_channel(64);

        // Phase 1: flush is active — data frames are dropped
        tx.start_flush();
        tx.send(
            FrameEnum::Text(TextFrame::new("dropped")),
            FrameDirection::Downstream,
        )
        .await;

        let result = tokio::time::timeout(std::time::Duration::from_millis(50), rx.recv()).await;
        assert!(
            result.is_err(),
            "Data frame should be dropped while flushing"
        );

        // Phase 2: stop flush — data frames flow normally
        tx.stop_flush();
        assert!(!tx.is_flushing());

        tx.send(
            FrameEnum::Text(TextFrame::new("hello")),
            FrameDirection::Downstream,
        )
        .await;

        let result = tokio::time::timeout(std::time::Duration::from_millis(50), rx.recv()).await;
        assert!(
            result.is_ok(),
            "Data frame should flow after flush is stopped"
        );
        let directed = result.unwrap().expect("channel should not be closed");
        match directed.frame {
            FrameEnum::Text(text) => assert_eq!(text.text, "hello"),
            other => panic!("Expected TextFrame, got {}", other.name()),
        }
    }

    #[tokio::test]
    async fn test_priority_sender_flush_preserves_uninterruptible_data() {
        use crate::frames::{ErrorFrame, FunctionCallResultFrame};

        let (tx, mut rx) = priority_channel(64);
        tx.start_flush();

        // FunctionCallResultFrame is FrameKind::Data but is_uninterruptible() == true.
        // It must NOT be dropped during flush.
        let result_frame = FunctionCallResultFrame::new(
            "test_fn".to_string(),
            "call_123".to_string(),
            serde_json::json!({"arg": "val"}),
            serde_json::json!({"status": "ok"}),
        );
        tx.send(
            FrameEnum::FunctionCallResult(result_frame),
            FrameDirection::Downstream,
        )
        .await;

        let result = tokio::time::timeout(std::time::Duration::from_millis(50), rx.recv()).await;
        assert!(
            result.is_ok(),
            "Uninterruptible data frame must NOT be dropped during flush"
        );

        // ErrorFrame is FrameKind::System, so it takes the priority channel
        // path and bypasses the flush gate entirely (same as StartFrame, etc.).
        // This verifies that System-kind frames are not affected by flush.
        tx.send(
            FrameEnum::Error(ErrorFrame::new("test error", false)),
            FrameDirection::Downstream,
        )
        .await;
        let result = tokio::time::timeout(std::time::Duration::from_millis(50), rx.recv()).await;
        assert!(
            result.is_ok(),
            "System-kind ErrorFrame must pass through during flush"
        );

        // Regular data frame should still be dropped.
        tx.send(
            FrameEnum::Text(TextFrame::new("should drop")),
            FrameDirection::Downstream,
        )
        .await;
        let result = tokio::time::timeout(std::time::Duration::from_millis(50), rx.recv()).await;
        assert!(
            result.is_err(),
            "Regular data frame should be dropped during flush"
        );
    }

    #[tokio::test]
    async fn test_priority_sender_flush_passes_control() {
        let (tx, mut rx) = priority_channel(64);
        tx.start_flush();

        // EndFrame is FrameKind::Control — must pass through during flush.
        tx.send(FrameEnum::End(EndFrame::new()), FrameDirection::Downstream)
            .await;

        let result = tokio::time::timeout(std::time::Duration::from_millis(50), rx.recv()).await;
        assert!(
            result.is_ok(),
            "Control frame should pass through during flush"
        );
        assert!(matches!(result.unwrap().unwrap().frame, FrameEnum::End(_)));
    }

    // -- Panic detection tests ------------------------------------------------

    /// A processor that panics when it receives a TextFrame.
    struct PanickingProc {
        weight: ProcessorWeight,
    }

    impl PanickingProc {
        fn new(weight: ProcessorWeight) -> Self {
            Self { weight }
        }
    }

    impl std::fmt::Debug for PanickingProc {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "PanickingProc")
        }
    }
    impl std::fmt::Display for PanickingProc {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "Panicking")
        }
    }

    #[async_trait::async_trait]
    impl Processor for PanickingProc {
        fn name(&self) -> &str {
            "Panicking"
        }
        fn id(&self) -> u64 {
            99
        }
        fn weight(&self) -> ProcessorWeight {
            self.weight
        }

        async fn process(
            &mut self,
            frame: FrameEnum,
            _direction: FrameDirection,
            ctx: &ProcessorContext,
        ) {
            match frame {
                FrameEnum::Text(_) => {
                    panic!("processor intentionally panicked");
                }
                other => ctx.send_downstream(other),
            }
        }
    }

    #[tokio::test]
    async fn test_light_processor_panic_produces_fatal_error() {
        let procs: Vec<Box<dyn Processor>> =
            vec![Box::new(PanickingProc::new(ProcessorWeight::Light))];
        let mut pipeline = ChannelPipeline::new(procs);
        let mut output = pipeline.take_output().unwrap();

        // Send a TextFrame to trigger the panic
        pipeline.send(FrameEnum::Text(TextFrame::new("boom"))).await;

        let received = tokio::time::timeout(std::time::Duration::from_millis(500), output.recv())
            .await
            .expect("timeout waiting for error frame")
            .expect("channel closed unexpectedly");

        match received.frame {
            FrameEnum::Error(err) => {
                assert!(err.fatal, "Error should be fatal");
                assert!(
                    err.error.contains("panicked"),
                    "Error message should mention panic, got: {}",
                    err.error,
                );
                assert!(
                    err.error.contains("intentionally panicked"),
                    "Error message should contain the panic message, got: {}",
                    err.error,
                );
            }
            other => panic!("Expected ErrorFrame, got {}", other.name()),
        }

        pipeline.shutdown().await;
    }

    #[tokio::test]
    async fn test_heavy_processor_panic_produces_fatal_error() {
        let procs: Vec<Box<dyn Processor>> =
            vec![Box::new(PanickingProc::new(ProcessorWeight::Heavy))];
        let mut pipeline = ChannelPipeline::new(procs);
        let mut output = pipeline.take_output().unwrap();

        // Send a TextFrame to trigger the panic
        pipeline.send(FrameEnum::Text(TextFrame::new("boom"))).await;

        let received = tokio::time::timeout(std::time::Duration::from_millis(500), output.recv())
            .await
            .expect("timeout waiting for error frame")
            .expect("channel closed unexpectedly");

        match received.frame {
            FrameEnum::Error(err) => {
                assert!(err.fatal, "Error should be fatal");
                assert!(
                    err.error.contains("panicked"),
                    "Error message should mention panic, got: {}",
                    err.error,
                );
                assert!(
                    err.error.contains("intentionally panicked"),
                    "Error message should contain the panic message, got: {}",
                    err.error,
                );
            }
            other => panic!("Expected ErrorFrame, got {}", other.name()),
        }

        pipeline.shutdown().await;
    }
}
