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

use std::collections::VecDeque;
use std::panic::AssertUnwindSafe;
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
use crate::frames::{ErrorFrame, FrameKind, PipelineFlushFrame};
use crate::observers::{Endpoint, Observer};
use crate::processors::processor::{Processor, ProcessorContext, ProcessorWeight};
use crate::processors::FrameDirection;

use super::observe::{self, Event, ObservedEdge, ObservedProcessor, ObserverQueue};
use super::processor_task::ProcessorTask;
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
    /// Uninterruptible frames kept by [`Self::discard_interruptible`], oldest
    /// first. They are older than anything still in the data channel.
    retained: VecDeque<DirectedFrame>,
}

impl PriorityReceiver {
    /// Receive the next frame: system frames first, then data in order.
    pub async fn recv(&mut self) -> Option<DirectedFrame> {
        if !self.retained.is_empty() {
            return self
                .priority_rx
                .try_recv()
                .ok()
                .or_else(|| self.retained.pop_front());
        }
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
            .or_else(|| self.retained.pop_front())
            .or_else(|| self.data_rx.try_recv().ok())
    }

    /// Wait for the next system frame, leaving data frames queued.
    ///
    /// The pipeline uses this to notice an interruption while a Heavy
    /// processor's `process()` is still running.
    pub async fn recv_priority(&mut self) -> Option<DirectedFrame> {
        self.priority_rx.recv().await
    }

    /// Drop queued data frames that an interruption makes stale.
    ///
    /// Uninterruptible frames (function call results, settings updates, end
    /// frames) stay queued in their original order and are returned by later
    /// calls to [`Self::recv`]. System frames are untouched. Returns the
    /// number of frames dropped.
    pub fn discard_interruptible(&mut self) -> usize {
        let mut discarded = 0;
        while let Ok(directed) = self.data_rx.try_recv() {
            if directed.frame.is_uninterruptible() {
                self.retained.push_back(directed);
            } else {
                discarded += 1;
            }
        }
        discarded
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
            retained: VecDeque::new(),
        },
    )
}

// ---------------------------------------------------------------------------
// ChannelPipeline
// ---------------------------------------------------------------------------

/// Generation counter for pipeline reconfiguration.
static GENERATION: AtomicU64 = AtomicU64::new(1);

/// Why a pipeline flush could not complete.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum FlushError {
    /// The pipeline closed or a processor discarded the probe.
    #[error("the pipeline closed or did not forward the flush probe")]
    Closed,
    /// The probe did not complete within the caller's deadline.
    #[error("the pipeline flush timed out")]
    TimedOut,
}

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
    pub fn with_options(processors: Vec<Box<dyn Processor>>, options: PipelineOptions) -> Self {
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
                input_tx.observation = Some(ObservedEdge {
                    queue: queue.clone(),
                    source: Endpoint::PipelineSource,
                    destination: Endpoint::PipelineSink,
                });
                upstream_input_tx.observation = Some(ObservedEdge {
                    queue: queue.clone(),
                    source: Endpoint::PipelineSink,
                    destination: Endpoint::PipelineSource,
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

        // N+1 downstream channels: input → proc[0] → … → proc[N-1] → output.
        // Each is sized for the processor that reads it; the last is the output.
        let (mut down_txs, mut down_rxs): (Vec<_>, Vec<_>) = processors
            .iter()
            .map(|p| data_channel_capacity(p.weight()))
            .chain(std::iter::once(64))
            .map(priority_channel)
            .unzip();
        // N+1 upstream channels. Upstream traffic is light.
        let (mut up_txs, up_rxs): (Vec<_>, Vec<_>) = (0..=n).map(|_| priority_channel(32)).unzip();

        if let Some(queue) = &observer_queue {
            let mut addresses = Vec::with_capacity(n + 2);
            addresses.push(Endpoint::PipelineSource);
            addresses.extend(processors.iter().map(|p| Endpoint::Processor {
                id: p.id(),
                name: p.name().into(),
            }));
            addresses.push(Endpoint::PipelineSink);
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

        // Pipeline endpoints. Processor i reads down_rxs[i] and up_rxs[i + 1];
        // the remaining receiver on each side belongs to the caller.
        let pipeline_output_rx = down_rxs.pop();
        let pipeline_output_tx = down_txs[n].clone();
        let mut up_rxs = up_rxs.into_iter();
        let pipeline_upstream_rx = up_rxs.next();

        let inputs = down_rxs.into_iter().zip(up_rxs);
        for (i, (processor, (input, upstream_input))) in
            processors.into_iter().zip(inputs).enumerate()
        {
            let token = cancel_token.clone();

            // The context's channels are unbounded so a processor never blocks
            // on its own output; the task forwards them to the bounded
            // channels between process() calls.
            let (output_tx, output) = mpsc::unbounded_channel();
            let (upstream_output_tx, upstream_output) = mpsc::unbounded_channel();
            let mut ctx =
                ProcessorContext::new(output_tx, upstream_output_tx, token.clone(), generation_id);
            ctx.tracing_context = tracing_context.clone();

            let name: Arc<str> = processor.name().into();
            let weight = processor.weight();
            let observer = observer_queue.clone();
            let processor: Box<dyn Processor> = match &observer {
                Some(queue) => Box::new(ObservedProcessor::new(processor, queue.clone())),
                None => processor,
            };
            let mut task = ProcessorTask {
                name,
                processor,
                ctx,
                input,
                upstream_input,
                output,
                upstream_output,
                downstream: down_txs[i + 1].clone(),
                upstream: up_txs[i].clone(),
                cancel: token.clone(),
            };
            let progress = progress.clone();
            let setup_complete = setup_complete.clone();
            let pipeline_output = pipeline_output_tx.clone();
            join_set.spawn(async move {
                let started_at = time_origin.elapsed();
                let setup = async {
                    let setup = AssertUnwindSafe(task.processor.setup()).catch_unwind();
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
                    Some(Ok(Err(_))) => Some(PipelineSetupError::Panicked {
                        processor: task.name.to_string(),
                    }),
                    Some(Err(())) => Some(PipelineSetupError::TimedOut {
                        processor: task.name.to_string(),
                    }),
                    None => {
                        task.cleanup().await;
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
                    pipeline_output
                        .send(
                            ErrorFrame::new(error.to_string(), true).into(),
                            FrameDirection::Downstream,
                        )
                        .await;
                    token.cancel();
                    task.cleanup().await;
                    return;
                }

                let timing = ProcessorSetup {
                    processor_id: task.processor.id(),
                    processor_name: task.name.to_string(),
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
                                elapsed: time_origin.elapsed(),
                                processors,
                            }));
                        }
                        setup_complete.cancel();
                    }
                });
                // Frames wait until every processor is ready.
                tokio::select! {
                    biased;
                    _ = token.cancelled() => {
                        task.cleanup().await;
                        return;
                    }
                    _ = setup_complete.cancelled() => {}
                }
                tracing::debug!(processor = %task.name, ?weight, "Pipeline: processor started");

                task.run().await;

                task.cleanup().await;
                tracing::debug!(processor = %task.name, "Pipeline: processor stopped");
            });
        }

        Self {
            input_tx: down_txs[0].clone(),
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
            assert_eq!(&*data.processor_name, "observed");
            assert_eq!(data.frame_type, crate::frames::FrameType::Text);
            assert_eq!(data.frame_name, "TextFrame");
            self.0.send("processed").unwrap();
        }

        async fn on_push_frame(&self, data: &crate::observers::FramePushed) {
            let event = match &data.source {
                Endpoint::PipelineSource => "input",
                Endpoint::Processor { name, .. } if &**name == "observed" => "output",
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
                if transfer.frame_type == crate::frames::FrameType::Text
                    && transfer.destination.is_sink()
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

    // -- discard_interruptible tests ------------------------------------------

    #[tokio::test]
    async fn discard_interruptible_keeps_uninterruptible_frames_in_order() {
        use crate::frames::{CancelFrame, FrameType, StopFrame};

        let (tx, mut rx) = priority_channel(64);
        for frame in [
            FrameEnum::Text(TextFrame::new("stale")),
            FrameEnum::End(EndFrame::new()),
            FrameEnum::Text(TextFrame::new("also stale")),
            FrameEnum::Stop(StopFrame::new()),
        ] {
            tx.send(frame, FrameDirection::Downstream).await;
        }

        assert_eq!(rx.discard_interruptible(), 2);

        // Frames sent after the interruption queue behind the retained ones,
        // and system frames still jump ahead of both.
        tx.send(TextFrame::new("fresh").into(), FrameDirection::Downstream)
            .await;
        tx.send(CancelFrame::default().into(), FrameDirection::Downstream)
            .await;
        let mut order = Vec::new();
        while let Some(directed) = rx.try_recv() {
            order.push(directed.frame.frame_type());
        }
        assert_eq!(
            order,
            [
                FrameType::Cancel,
                FrameType::End,
                FrameType::Stop,
                FrameType::Text
            ]
        );
    }

    #[tokio::test]
    async fn recv_yields_retained_frames_before_waiting_for_new_data() {
        let (tx, mut rx) = priority_channel(64);
        tx.send(EndFrame::new().into(), FrameDirection::Downstream)
            .await;
        assert_eq!(rx.discard_interruptible(), 0);
        let received = tokio::time::timeout(Duration::from_millis(100), rx.recv())
            .await
            .expect("a retained frame must not wait for new input")
            .unwrap();
        assert!(matches!(received.frame, FrameEnum::End(_)));
        assert_eq!(rx.discard_interruptible(), 0);
        assert!(rx.try_recv().is_none());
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

    // -- Processor task regression tests --------------------------------------

    /// A Heavy processor that blocks on text until interrupted, records every
    /// frame it is handed, and panics on one chosen frame type.
    struct ScriptedHeavy {
        panic_on: Option<crate::frames::FrameType>,
        seen: mpsc::UnboundedSender<crate::frames::FrameType>,
    }

    impl ScriptedHeavy {
        fn pipeline(
            panic_on: Option<crate::frames::FrameType>,
        ) -> (
            ChannelPipeline,
            PriorityReceiver,
            mpsc::UnboundedReceiver<crate::frames::FrameType>,
        ) {
            let (seen, seen_rx) = mpsc::unbounded_channel();
            let mut pipeline = ChannelPipeline::new(vec![Box::new(Self { panic_on, seen })]);
            let output = pipeline.take_output().unwrap();
            (pipeline, output, seen_rx)
        }
    }

    impl std::fmt::Debug for ScriptedHeavy {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("ScriptedHeavy")
        }
    }
    impl std::fmt::Display for ScriptedHeavy {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("ScriptedHeavy")
        }
    }

    #[async_trait::async_trait]
    impl Processor for ScriptedHeavy {
        fn name(&self) -> &str {
            "ScriptedHeavy"
        }
        fn id(&self) -> u64 {
            7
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
            let frame_type = frame.frame_type();
            self.seen.send(frame_type).unwrap();
            if self.panic_on == Some(frame_type) {
                panic!("scripted panic on {frame_type}");
            }
            if let FrameEnum::Text(text) = &frame {
                if text.text == "block" {
                    tokio::select! {
                        _ = ctx.interruption_token().cancelled() => {}
                        _ = tokio::time::sleep(Duration::from_secs(30)) => {}
                    }
                    return;
                }
            }
            ctx.send_downstream(frame);
        }
    }

    async fn next_frame(output: &mut PriorityReceiver) -> FrameEnum {
        tokio::time::timeout(Duration::from_secs(2), output.recv())
            .await
            .expect("timed out waiting for pipeline output")
            .expect("pipeline output closed")
            .frame
    }

    async fn wait_until_seen(
        seen: &mut mpsc::UnboundedReceiver<crate::frames::FrameType>,
        expected: crate::frames::FrameType,
    ) {
        let got = tokio::time::timeout(Duration::from_secs(2), seen.recv())
            .await
            .expect("timed out waiting for the processor")
            .unwrap();
        assert_eq!(got, expected);
    }

    #[tokio::test]
    async fn heavy_panic_while_handling_an_interruption_is_reported() {
        use crate::frames::{FrameType, InterruptionFrame};

        let (pipeline, mut output, mut seen) =
            ScriptedHeavy::pipeline(Some(FrameType::Interruption));
        pipeline.send(TextFrame::new("block").into()).await;
        wait_until_seen(&mut seen, FrameType::Text).await;
        pipeline.send(InterruptionFrame::new().into()).await;

        let FrameEnum::Error(error) = next_frame(&mut output).await else {
            panic!("expected a fatal error frame");
        };
        assert!(error.fatal);
        assert!(
            error.error.contains("scripted panic on InterruptionFrame"),
            "{}",
            error.error
        );
        pipeline.shutdown().await;
    }

    #[tokio::test]
    async fn heavy_panic_on_a_deferred_system_frame_is_reported() {
        use crate::frames::{FrameType, InterruptionFrame, UserStartedSpeakingFrame};

        let (pipeline, mut output, mut seen) =
            ScriptedHeavy::pipeline(Some(FrameType::UserStartedSpeaking));
        pipeline.send(TextFrame::new("block").into()).await;
        wait_until_seen(&mut seen, FrameType::Text).await;
        // Deferred until the blocked call returns, which the interruption forces.
        pipeline.send(UserStartedSpeakingFrame::new().into()).await;
        pipeline.send(InterruptionFrame::new().into()).await;

        assert!(matches!(
            next_frame(&mut output).await,
            FrameEnum::Interruption(_)
        ));
        let FrameEnum::Error(error) = next_frame(&mut output).await else {
            panic!("expected a fatal error frame");
        };
        assert!(error.fatal);
        assert!(
            error
                .error
                .contains("scripted panic on UserStartedSpeakingFrame"),
            "{}",
            error.error
        );
        pipeline.shutdown().await;
    }

    #[tokio::test]
    async fn uninterruptible_input_is_processed_after_an_interruption() {
        use crate::frames::{FrameType, InterruptionFrame, StopFrame};

        let (pipeline, mut output, mut seen) = ScriptedHeavy::pipeline(None);
        pipeline.send(TextFrame::new("block").into()).await;
        wait_until_seen(&mut seen, FrameType::Text).await;
        // Queued behind the blocked call: one frame that must survive the
        // interruption and one that must not.
        pipeline.send(StopFrame::new().into()).await;
        pipeline.send(TextFrame::new("stale").into()).await;
        pipeline.send(InterruptionFrame::new().into()).await;

        assert!(matches!(
            next_frame(&mut output).await,
            FrameEnum::Interruption(_)
        ));
        assert!(matches!(next_frame(&mut output).await, FrameEnum::Stop(_)));
        // The processor itself handled the surviving frame, in order, and the
        // stale text never reached it.
        wait_until_seen(&mut seen, FrameType::Interruption).await;
        wait_until_seen(&mut seen, FrameType::Stop).await;
        pipeline.send(TextFrame::new("fresh").into()).await;
        assert!(
            matches!(next_frame(&mut output).await, FrameEnum::Text(text) if text.text == "fresh")
        );
        wait_until_seen(&mut seen, FrameType::Text).await;
        assert!(seen.try_recv().is_err());
        pipeline.shutdown().await;
    }

    #[tokio::test]
    async fn cancel_frame_ends_a_heavy_call_early() {
        use crate::frames::{CancelFrame, FrameType};

        let (pipeline, mut output, mut seen) = ScriptedHeavy::pipeline(None);
        pipeline.send(TextFrame::new("block").into()).await;
        wait_until_seen(&mut seen, FrameType::Text).await;
        pipeline.send(CancelFrame::default().into()).await;

        // Without the early exit this would wait out the 30 second call.
        assert!(matches!(
            next_frame(&mut output).await,
            FrameEnum::Cancel(_)
        ));
        pipeline.shutdown().await;
    }

    #[tokio::test]
    async fn panic_during_cleanup_is_contained() {
        struct PanicsOnCleanup;
        impl std::fmt::Debug for PanicsOnCleanup {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("PanicsOnCleanup")
            }
        }
        impl std::fmt::Display for PanicsOnCleanup {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("PanicsOnCleanup")
            }
        }
        #[async_trait::async_trait]
        impl Processor for PanicsOnCleanup {
            fn name(&self) -> &str {
                "PanicsOnCleanup"
            }
            fn id(&self) -> u64 {
                8
            }
            async fn process(
                &mut self,
                frame: FrameEnum,
                _: FrameDirection,
                ctx: &ProcessorContext,
            ) {
                ctx.send_downstream(frame);
            }
            async fn cleanup(&mut self) {
                panic!("cleanup failed");
            }
        }

        let mut pipeline = ChannelPipeline::new(vec![Box::new(PanicsOnCleanup)]);
        pipeline.wait_for_setup().await.unwrap();
        pipeline.cancel_token().cancel();
        // Every task must finish normally rather than unwind.
        while let Some(result) = pipeline.join_set.join_next().await {
            result.expect("a processor task unwound");
        }
    }
}
