// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! The loop that drives one processor inside a [`ChannelPipeline`].
//!
//! [`ChannelPipeline`]: super::ChannelPipeline

use std::any::Any;
use std::ops::ControlFlow;
use std::panic::AssertUnwindSafe;
use std::pin::pin;
use std::sync::Arc;

use futures_util::FutureExt;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::frames::{ErrorFrame, FrameEnum};
use crate::processors::{FrameDirection, Processor, ProcessorContext, ProcessorWeight};

use super::channel::{DirectedFrame, PriorityReceiver, PrioritySender};

/// A processor's `process` call unwound. Holds the panic message.
struct Panicked(String);

impl From<Box<dyn Any + Send>> for Panicked {
    fn from(payload: Box<dyn Any + Send>) -> Self {
        let message = match payload.downcast::<String>() {
            Ok(message) => *message,
            Err(payload) => match payload.downcast::<&'static str>() {
                Ok(message) => (*message).to_owned(),
                Err(_) => "unknown panic".to_owned(),
            },
        };
        Self(message)
    }
}

/// One processor and the channels that connect it to its neighbours.
pub(super) struct ProcessorTask {
    /// The processor's name, kept apart so it can be logged while the
    /// processor itself is borrowed by a running `process` call.
    pub name: Arc<str>,
    pub processor: Box<dyn Processor>,
    pub ctx: ProcessorContext,
    /// Frames travelling downstream into this processor.
    pub input: PriorityReceiver,
    /// Frames travelling upstream into this processor.
    pub upstream_input: PriorityReceiver,
    /// Frames the processor sent downstream through its context.
    pub output: mpsc::UnboundedReceiver<FrameEnum>,
    /// Frames the processor sent upstream through its context.
    pub upstream_output: mpsc::UnboundedReceiver<FrameEnum>,
    /// The next processor's input.
    pub downstream: PrioritySender,
    /// The previous processor's upstream input.
    pub upstream: PrioritySender,
    pub cancel: CancellationToken,
}

impl ProcessorTask {
    /// Process frames until the pipeline is cancelled, every input closes,
    /// or the processor panics.
    ///
    /// A panic is reported downstream as a fatal [`ErrorFrame`] and ends the
    /// loop; the processor is not called again.
    pub async fn run(&mut self) {
        let heavy = self.processor.weight() == ProcessorWeight::Heavy;
        loop {
            // Context output is polled here too so frames produced by a
            // processor's background tasks move on while no input arrives.
            let directed = tokio::select! {
                biased;
                _ = self.cancel.cancelled() => break,
                Some(directed) = self.input.recv() => directed,
                Some(directed) = self.upstream_input.recv() => directed,
                Some(frame) = self.output.recv() => {
                    self.downstream.send(frame, FrameDirection::Downstream).await;
                    continue;
                }
                Some(frame) = self.upstream_output.recv() => {
                    self.upstream.send(frame, FrameDirection::Upstream).await;
                    continue;
                }
                else => break,
            };

            tracing::trace!(
                processor = %self.name,
                frame = %directed.frame,
                direction = ?directed.direction,
                "Pipeline: dispatching"
            );

            let outcome = if heavy {
                self.process_heavy(directed).await
            } else {
                self.process(directed).await.map(ControlFlow::Continue)
            };
            match outcome {
                // Forward everything produced for this frame before taking
                // the next one, so output order follows input order.
                Ok(ControlFlow::Continue(())) => self.forward_output().await,
                Ok(ControlFlow::Break(())) => break,
                Err(panic) => {
                    self.report(panic).await;
                    break;
                }
            }
        }
    }

    /// Run the processor's cleanup. A panic here is logged, not propagated.
    pub async fn cleanup(&mut self) {
        if let Err(payload) = AssertUnwindSafe(self.processor.cleanup())
            .catch_unwind()
            .await
        {
            let Panicked(message) = payload.into();
            tracing::error!(
                processor = %self.name,
                "Processor panicked during cleanup: {message}"
            );
        }
    }

    /// Hand one frame to the processor, turning a panic into an error.
    async fn process(&mut self, directed: DirectedFrame) -> Result<(), Panicked> {
        AssertUnwindSafe(
            self.processor
                .process(directed.frame, directed.direction, &self.ctx),
        )
        .catch_unwind()
        .await
        .map_err(Panicked::from)
    }

    /// Run a Heavy processor while watching for frames that must not wait.
    ///
    /// A Heavy `process` call can run for seconds (an LLM stream, a TTS
    /// request). While it runs, its output is forwarded as it is produced and
    /// system frames are watched: an interruption or a cancel frame cancels
    /// the context's interruption token so the processor can return early.
    async fn process_heavy(
        &mut self,
        directed: DirectedFrame,
    ) -> Result<ControlFlow<()>, Panicked> {
        let interrupt = CancellationToken::new();
        self.ctx.set_interruption_token(interrupt.clone());
        // System frames that arrived during the call, in arrival order.
        let mut deferred = Vec::new();

        let interruption = {
            let mut call = pin!(AssertUnwindSafe(self.processor.process(
                directed.frame,
                directed.direction,
                &self.ctx
            ))
            .catch_unwind());
            loop {
                tokio::select! {
                    biased;
                    _ = self.cancel.cancelled() => return Ok(ControlFlow::Break(())),
                    result = &mut call => {
                        result?;
                        break None;
                    }
                    Some(urgent) = self.input.recv_priority() => match urgent.frame {
                        FrameEnum::Interruption(_) => {
                            tracing::debug!(
                                processor = %self.name,
                                "Pipeline: interruption during Heavy process()"
                            );
                            interrupt.cancel();
                            // Let the processor wind down. Its output stays
                            // queued so stale frames can be discarded below.
                            tokio::select! {
                                biased;
                                _ = self.cancel.cancelled() => return Ok(ControlFlow::Break(())),
                                result = &mut call => result?,
                            }
                            break Some(urgent);
                        }
                        FrameEnum::Cancel(_) => {
                            interrupt.cancel();
                            deferred.push(urgent);
                        }
                        _ => deferred.push(urgent),
                    },
                    Some(frame) = self.output.recv() => {
                        self.downstream.send(frame, FrameDirection::Downstream).await;
                    }
                    Some(frame) = self.upstream_output.recv() => {
                        self.upstream.send(frame, FrameDirection::Upstream).await;
                    }
                }
            }
        };

        self.ctx.set_interruption_token(CancellationToken::new());
        if let Some(interruption) = interruption {
            self.interrupt(interruption).await?;
        }
        for directed in deferred {
            self.process(directed).await?;
            self.forward_output().await;
        }
        Ok(ControlFlow::Continue(()))
    }

    /// Discard work made stale by an interruption, then let the processor
    /// handle the interruption frame itself.
    async fn interrupt(&mut self, interruption: DirectedFrame) -> Result<(), Panicked> {
        // Background tasks may still push stale frames through this sender;
        // the flush gate drops them until the interruption has been handled.
        self.downstream.start_flush();

        let stale_output = self.forward_uninterruptible_output().await;
        // Uninterruptible input stays queued for this processor.
        let stale_input = self.input.discard_interruptible();
        if stale_output + stale_input > 0 {
            tracing::debug!(
                processor = %self.name,
                stale_output,
                stale_input,
                "Pipeline: discarded frames made stale by an interruption"
            );
        }

        let result = self.process(interruption).await;
        if result.is_ok() {
            // The gate is still closed: a processor may only emit system and
            // uninterruptible frames while it handles an interruption.
            self.forward_output().await;
        }
        self.downstream.stop_flush();
        result
    }

    /// Forward every frame the processor has queued on its context.
    async fn forward_output(&mut self) {
        while let Ok(frame) = self.output.try_recv() {
            self.downstream
                .send(frame, FrameDirection::Downstream)
                .await;
        }
        while let Ok(frame) = self.upstream_output.try_recv() {
            self.upstream.send(frame, FrameDirection::Upstream).await;
        }
    }

    /// Forward queued uninterruptible frames and drop the rest.
    /// Returns the number of frames dropped.
    async fn forward_uninterruptible_output(&mut self) -> usize {
        let mut discarded = 0;
        while let Ok(frame) = self.output.try_recv() {
            if frame.is_uninterruptible() {
                self.downstream
                    .send(frame, FrameDirection::Downstream)
                    .await;
            } else {
                discarded += 1;
            }
        }
        while let Ok(frame) = self.upstream_output.try_recv() {
            if frame.is_uninterruptible() {
                self.upstream.send(frame, FrameDirection::Upstream).await;
            } else {
                discarded += 1;
            }
        }
        discarded
    }

    /// Report a panic downstream as a fatal error.
    ///
    /// The frame goes straight to the neighbour's channel: the loop is about
    /// to end, so nothing would forward it from the context.
    async fn report(&mut self, Panicked(message): Panicked) {
        let name = &self.name;
        tracing::error!(processor = %name, "Processor panicked: {message}");
        let error = ErrorFrame::new(format!("Processor {name} panicked: {message}"), true);
        self.downstream
            .send(error.into(), FrameDirection::Downstream)
            .await;
    }
}
