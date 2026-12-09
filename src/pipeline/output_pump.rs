// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use std::sync::{Arc, Mutex};

use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

use super::{ChannelPipeline, DirectedFrame, FlushError, PriorityReceiver};
use crate::processors::{FrameDirection, ProcessorContext};

/// Hold child output until the parent has forwarded Start.
#[derive(Clone, Default)]
pub(super) struct StartupOutput(Arc<Mutex<Option<Vec<DirectedFrame>>>>);

impl StartupOutput {
    pub fn hold(&self) {
        *self.0.lock().unwrap() = Some(Vec::new());
    }

    pub fn release(&self, ctx: &ProcessorContext) {
        let mut output = self.0.lock().unwrap();
        for frame in output.take().into_iter().flatten() {
            ctx.send(frame.frame, frame.direction);
        }
    }

    pub fn forwarder(&self, ctx: &ProcessorContext) -> impl Fn(DirectedFrame) + Send + 'static {
        let gate = self.clone();
        let downstream = ctx.downstream_sender();
        let upstream = ctx.upstream_sender();
        move |frame| {
            let mut output = gate.0.lock().unwrap();
            if let Some(buffer) = output.as_mut() {
                buffer.push(frame);
            } else {
                let sender = match frame.direction {
                    FrameDirection::Downstream => &downstream,
                    FrameDirection::Upstream => &upstream,
                };
                let _ = sender.send(frame.frame);
            }
        }
    }
}

/// Forward child output as it arrives and acknowledge a post-flush output fence.
pub(super) struct OutputPump(mpsc::UnboundedSender<oneshot::Sender<()>>);

impl OutputPump {
    pub fn start(
        tasks: &mut JoinSet<()>,
        child: &mut ChannelPipeline,
        cancel: CancellationToken,
        mut forward: impl FnMut(DirectedFrame) + Send + 'static,
    ) -> Self {
        let mut downstream = child.take_output().expect("new child has an output");
        let mut upstream = child
            .take_upstream()
            .expect("new child has an upstream output");
        let (fence, mut fences) = mpsc::unbounded_channel::<oneshot::Sender<()>>();
        tasks.spawn(async move {
            loop {
                tokio::select! {
                    _ = cancel.cancelled() => break,
                    Some(frame) = downstream.recv() => forward(frame),
                    Some(frame) = upstream.recv() => forward(frame),
                    Some(fence) = fences.recv() => {
                        drain(&mut downstream, &mut forward);
                        drain(&mut upstream, &mut forward);
                        let _ = fence.send(());
                    }
                    else => break,
                }
            }
        });
        Self(fence)
    }

    pub async fn flush(&self, child: &ChannelPipeline) -> Result<(), FlushError> {
        child.flush_with_timeout(None).await?;
        let (ack, finished) = oneshot::channel();
        self.0.send(ack).map_err(|_| FlushError::Closed)?;
        finished.await.map_err(|_| FlushError::Closed)
    }
}

fn drain(receiver: &mut PriorityReceiver, forward: &mut impl FnMut(DirectedFrame)) {
    while let Some(frame) = receiver.try_recv() {
        forward(frame);
    }
}
