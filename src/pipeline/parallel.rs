// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! Synchronized fan-out through native channel pipelines.

use std::collections::HashSet;
use std::time::Duration;

use async_trait::async_trait;
use futures_util::future::join_all;

use crate::frames::{ErrorFrame, FrameEnum};
use crate::processors::{FrameDirection, Processor, ProcessorContext, ProcessorWeight};
use crate::utils::base_object::obj_id;

use super::{
    output_pump::{OutputPump, StartupOutput},
    ChannelPipeline, DirectedFrame, FlushError, PriorityReceiver,
};

/// Order in which a completed batch's outputs are released.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub enum FrameOrder {
    #[default]
    Arrival,
    Pipeline,
}

struct Branch {
    pipeline: ChannelPipeline,
    downstream: PriorityReceiver,
    upstream: PriorityReceiver,
}

impl Branch {
    fn new(processors: Vec<Box<dyn Processor>>) -> Self {
        let mut pipeline = ChannelPipeline::new(processors);
        let downstream = pipeline.take_output().expect("new branch has an output");
        let upstream = pipeline
            .take_upstream()
            .expect("new branch has an upstream output");
        Self {
            pipeline,
            downstream,
            upstream,
        }
    }

    async fn collect(
        &mut self,
        input: Option<FrameEnum>,
        direction: FrameDirection,
        timeout: Option<Duration>,
        mut emit: impl FnMut(DirectedFrame) + Send,
    ) -> Result<(), FlushError> {
        let sync = async {
            if let Some(input) = input {
                self.pipeline.queue_frame(input, direction).await;
            }
            self.pipeline.flush_with_timeout(timeout).await
        };
        let result = tokio::select! {
            result = sync => result,
            result = async {
                loop {
                    let item = tokio::select! {
                        Some(frame) = self.downstream.recv() => frame,
                        Some(frame) = self.upstream.recv() => frame,
                        else => break Err(FlushError::Closed),
                    };
                    emit(item);
                }
            } => result,
        };

        // The completed flush reached both endpoints after earlier work was
        // enqueued, so any remainder is already safe to drain.
        while let Some(frame) = self.downstream.try_recv() {
            emit(frame);
        }
        while let Some(frame) = self.upstream.try_recv() {
            emit(frame);
        }
        result
    }
}

/// Fan input to parallel branches and release each batch after every branch
/// drains. Use this with synchronous processors whose output for an input is
/// available by the time a flush probe reaches the branch boundary.
///
/// Normal frame copies retain their IDs, so a frame passed through unchanged
/// by several branches appears once. Move-only frames run through the first
/// branch. A parent pipeline flush drains every branch.
pub struct SyncParallelPipeline {
    id: u64,
    name: &'static str,
    pending_branches: Vec<Vec<Box<dyn Processor>>>,
    branches: Vec<Branch>,
    order: FrameOrder,
    timeout: Option<Duration>,
}

crate::impl_processor!(SyncParallelPipeline);

impl SyncParallelPipeline {
    pub fn new(branches: Vec<Vec<Box<dyn Processor>>>) -> Self {
        Self {
            id: obj_id(),
            name: "SyncParallelPipeline",
            pending_branches: branches,
            branches: Vec::new(),
            order: FrameOrder::Arrival,
            timeout: None,
        }
    }

    pub fn with_frame_order(mut self, order: FrameOrder) -> Self {
        self.order = order;
        self
    }

    pub fn with_sync_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }
}

#[async_trait]
impl Processor for SyncParallelPipeline {
    fn name(&self) -> &str {
        self.name
    }
    fn id(&self) -> u64 {
        self.id
    }
    fn weight(&self) -> ProcessorWeight {
        ProcessorWeight::Heavy
    }

    async fn setup(&mut self) {
        self.branches = self.pending_branches.drain(..).map(Branch::new).collect();
    }

    async fn process(
        &mut self,
        frame: FrameEnum,
        direction: FrameDirection,
        ctx: &ProcessorContext,
    ) {
        if self.branches.is_empty() {
            ctx.send(frame, direction);
            return;
        }

        let is_flush = matches!(frame, FrameEnum::PipelineFlush(_));
        let is_interruption = matches!(frame, FrameEnum::Interruption(_) | FrameEnum::Cancel(_));
        let start = match &frame {
            FrameEnum::Start(start) => Some(start.clone()),
            _ => None,
        };
        let mut seen = HashSet::new();
        let mut inputs = Vec::with_capacity(self.branches.len());
        let mut retained = None;
        if is_flush {
            inputs.resize_with(self.branches.len(), || None);
            retained = Some(frame);
        } else if frame.is_system_frame() && !matches!(frame, FrameEnum::Start(_)) {
            inputs.extend((0..self.branches.len()).filter_map(|_| frame.try_clone().map(Some)));
            if inputs.is_empty() {
                inputs.push(Some(frame));
            } else {
                seen.insert((frame.id(), direction == FrameDirection::Upstream));
                ctx.send(frame, direction);
            }
        } else {
            inputs.extend((1..self.branches.len()).filter_map(|_| frame.try_clone().map(Some)));
            inputs.push(Some(frame));
        }

        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let rounds =
            self.branches
                .iter_mut()
                .zip(inputs)
                .enumerate()
                .map(|(index, (branch, input))| {
                    let tx = tx.clone();
                    branch.collect(input, direction, self.timeout, move |frame| {
                        let _ = tx.send((index, frame));
                    })
                });
        let results = tokio::select! {
            biased;
            _ = ctx.interruption_token().cancelled() => return,
            _ = ctx.cancel_token().cancelled() => return,
            results = join_all(rounds) => results,
        };

        let mut frames = Vec::new();
        while let Ok(frame) = rx.try_recv() {
            frames.push(frame);
        }
        if self.order == FrameOrder::Pipeline {
            frames.sort_by_key(|(index, _)| *index);
        }
        if let Some(start) = start {
            let start = FrameEnum::from(start);
            seen.insert((start.id(), direction == FrameDirection::Upstream));
            if results.iter().all(Result::is_ok) {
                ctx.send(start, direction);
            }
        }
        for (_, frame) in frames {
            if is_interruption
                && !frame.frame.is_system_frame()
                && !frame.frame.is_uninterruptible()
            {
                continue;
            }
            if seen.insert((
                frame.frame.id(),
                frame.direction == FrameDirection::Upstream,
            )) {
                ctx.send(frame.frame, frame.direction);
            }
        }

        if let Some(err) = results.into_iter().find_map(Result::err) {
            ctx.send_upstream(
                ErrorFrame::non_fatal(format!("Parallel branch failed to synchronize: {err}"))
                    .into(),
            );
        } else if let Some(probe) = retained {
            ctx.send(probe, direction);
        }
    }

    async fn cleanup(&mut self) {
        join_all(self.branches.drain(..).map(|branch| async {
            let Branch {
                pipeline,
                downstream,
                upstream,
            } = branch;
            drop(downstream);
            drop(upstream);
            pipeline.shutdown().await;
        }))
        .await;
    }
}

const RECENT_OUTPUTS: usize = 8192;

#[derive(Default)]
struct RecentFrames {
    ids: HashSet<(u64, bool)>,
    order: std::collections::VecDeque<(u64, bool)>,
}

impl RecentFrames {
    fn insert(&mut self, frame: &DirectedFrame) -> bool {
        let key = (
            frame.frame.id(),
            frame.direction == FrameDirection::Upstream,
        );
        if !self.ids.insert(key) {
            return false;
        }
        self.order.push_back(key);
        if self.order.len() > RECENT_OUTPUTS {
            if let Some(oldest) = self.order.pop_front() {
                self.ids.remove(&oldest);
            }
        }
        true
    }
}

/// Fan frames out to independent streaming branches.
///
/// Branch outputs travel immediately, with recently forwarded frame identities
/// deduplicated across branches. Lifecycle frames and an explicit pipeline
/// flush wait for all branches. Move-only frames travel through the first branch.
pub struct ParallelPipeline {
    id: u64,
    name: &'static str,
    pending: Vec<Vec<Box<dyn Processor>>>,
    branches: Vec<ChannelPipeline>,
    pumps: Vec<OutputPump>,
    startup: StartupOutput,
    tasks: tokio::task::JoinSet<()>,
}

crate::impl_processor!(ParallelPipeline);

impl ParallelPipeline {
    pub fn new(branches: Vec<Vec<Box<dyn Processor>>>) -> Self {
        Self {
            id: obj_id(),
            name: "ParallelPipeline",
            pending: branches,
            branches: Vec::new(),
            pumps: Vec::new(),
            startup: StartupOutput::default(),
            tasks: tokio::task::JoinSet::new(),
        }
    }

    fn start_pumps(&mut self, ctx: &ProcessorContext) {
        if !self.pumps.is_empty() {
            return;
        }
        let seen = std::sync::Arc::new(std::sync::Mutex::new(RecentFrames::default()));
        for branch in &mut self.branches {
            let seen = seen.clone();
            let forward = self.startup.forwarder(ctx);
            let pump = OutputPump::start(
                &mut self.tasks,
                branch,
                ctx.cancel_token().clone(),
                move |directed| {
                    if synchronizes(&directed.frame) || !seen.lock().unwrap().insert(&directed) {
                        return;
                    }
                    forward(directed);
                },
            );
            self.pumps.push(pump);
        }
    }
}

fn synchronizes(frame: &FrameEnum) -> bool {
    matches!(
        frame,
        FrameEnum::Start(_)
            | FrameEnum::End(_)
            | FrameEnum::Cancel(_)
            | FrameEnum::Stop(_)
            | FrameEnum::PipelineFlush(_)
    )
}

#[async_trait]
impl Processor for ParallelPipeline {
    fn name(&self) -> &str {
        self.name
    }
    fn id(&self) -> u64 {
        self.id
    }
    fn weight(&self) -> ProcessorWeight {
        ProcessorWeight::Heavy
    }

    async fn setup(&mut self) {
        self.branches = self.pending.drain(..).map(ChannelPipeline::new).collect();
    }

    async fn process(
        &mut self,
        frame: FrameEnum,
        direction: FrameDirection,
        ctx: &ProcessorContext,
    ) {
        if self.branches.is_empty() {
            ctx.send(frame, direction);
            return;
        }
        let is_start = matches!(frame, FrameEnum::Start(_));
        if is_start {
            self.startup.hold();
        }
        self.start_pumps(ctx);
        if synchronizes(&frame) {
            let work = self.branches.iter().zip(&self.pumps).map(|(branch, pump)| {
                let copy = frame.try_clone();
                async move {
                    if let Some(copy) = copy {
                        branch.queue_frame(copy, direction).await;
                    }
                    pump.flush(branch).await
                }
            });
            let results = tokio::select! {
                _ = ctx.cancel_token().cancelled() => None,
                _ = ctx.interruption_token().cancelled() => None,
                results = join_all(work) => Some(results),
            };
            if let Some(error) = results
                .as_ref()
                .and_then(|results| results.iter().find_map(|result| result.as_ref().err()))
            {
                ctx.send_upstream(
                    ErrorFrame::non_fatal(format!("Parallel branch failed to drain: {error}"))
                        .into(),
                );
            } else if results.is_some() {
                ctx.send(frame, direction);
            }
            if is_start {
                self.startup.release(ctx);
            }
        } else {
            let mut inputs = vec![frame];
            for _ in 1..self.branches.len() {
                let Some(copy) = inputs[0].try_clone() else {
                    break;
                };
                inputs.push(copy);
            }
            let dispatch = self
                .branches
                .iter()
                .zip(inputs)
                .map(|(branch, frame)| branch.queue_frame(frame, direction));
            tokio::select! {
                _ = ctx.cancel_token().cancelled() => {}
                _ = ctx.interruption_token().cancelled() => {}
                _ = join_all(dispatch) => {}
            }
        }
    }

    async fn cleanup(&mut self) {
        self.tasks.shutdown().await;
        self.pumps.clear();
        join_all(self.branches.drain(..).map(ChannelPipeline::shutdown)).await;
    }
}
