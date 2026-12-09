// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! In-process pipeline workers and addressed job and frame delivery.
//!
//! ```
//! # use pipecat::pipeline::ChannelPipeline;
//! # use pipecat::worker::{WorkerBus, WorkerError, WorkerOptions};
//! # use serde_json::json;
//! # #[tokio::main]
//! # async fn main() -> Result<(), WorkerError> {
//! let bus = WorkerBus::default();
//! let mut options = WorkerOptions::default();
//! options.jobs.insert("echo", |request| async move { Ok(request.payload) });
//! let mut worker = bus.start("assistant", ChannelPipeline::new(vec![]), options)?;
//! worker.wait_ready().await?;
//! let reply = bus.job("assistant", "echo", json!("hello"), None).await?;
//! assert_eq!(reply, json!("hello"));
//! bus.end("assistant").await?;
//! worker.join().await
//! # }
//! ```

#[cfg(feature = "pgmq-bus")]
mod pgmq_bus;
#[cfg(feature = "redis-bus")]
mod redis_bus;
#[cfg(feature = "pgmq-bus")]
pub use pgmq_bus::{
    PgmqJob, PgmqJobResponse, PgmqJobStatus, PgmqJobUpdate, PgmqJobUpdates, PgmqWorkerBus,
    PgmqWorkerError,
};
#[cfg(any(feature = "redis-bus", feature = "pgmq-bus"))]
mod network_jobs;
#[cfg(any(feature = "redis-bus", feature = "pgmq-bus"))]
mod network_progress;
#[cfg(any(feature = "redis-bus", feature = "pgmq-bus"))]
mod network_requester;
#[cfg(any(feature = "redis-bus", feature = "pgmq-bus"))]
#[path = "redis_bus/wire.rs"]
mod network_wire;
#[cfg(feature = "redis-bus")]
pub use redis_bus::{
    RedisJob, RedisJobResponse, RedisJobStatus, RedisJobUpdate, RedisJobUpdates, RedisWorkerBus,
    RedisWorkerError,
};
mod registry;
pub use registry::{WorkerReadyData, WorkerReadyWatch};
mod bus_text;
mod websocket_proxy;
pub use websocket_proxy::{WebSocketProxyClient, WebSocketProxyServer};
pub mod backend;
mod bridge;
pub use bridge::BusBridgeProcessor;
mod jobs;
pub use jobs::{
    JobEvent, JobEventKind, JobEvents, JobGroup, JobGroupOptions, JobHandlers, JobRequest,
    RtviUiJobHandle, RunningJobGroup,
};

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::{future::BoxFuture, stream::FuturesUnordered, FutureExt, StreamExt};

use crate::frames::frame_enum::FrameEnum;
use crate::frames::{
    CancelFrame, EndFrame, HeartbeatFrame, InterruptionFrame, PipelineFlushFrame, StartFrame,
    StopFrame,
};
use crate::pipeline::{
    ChannelPipeline, DirectedFrame, FlushError, PipelineSetupError, PriorityReceiver,
};
use crate::processors::FrameDirection;
use tokio::sync::{broadcast, mpsc, oneshot, watch};
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::{Instant, MissedTickBehavior};
use tokio_util::sync::CancellationToken;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WorkerError {
    Duplicate(String),
    Unavailable(String),
    Inactive(String),
    MissingOutput,
    InvalidHeartbeat,
    Setup(PipelineSetupError),
    StartTimeout,
    Flush(FlushError),
    Cancelled,
    Pipeline(String),
    Job(String),
    JobTimeout,
    JobCancelled(u64),
}

impl std::fmt::Display for WorkerError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Duplicate(name) => write!(f, "worker already registered: {name}"),
            Self::Unavailable(name) => write!(f, "worker unavailable: {name}"),
            Self::Inactive(name) => write!(f, "worker inactive: {name}"),
            Self::MissingOutput => f.write_str("both pipeline output receivers must be available"),
            Self::InvalidHeartbeat => f.write_str("heartbeat period and timeout must be positive"),
            Self::Flush(error) => write!(f, "worker flush: {error}"),
            Self::Setup(error) => write!(f, "{error}"),
            Self::StartTimeout => {
                f.write_str("start frame did not reach the pipeline output before its deadline")
            }
            Self::Cancelled => f.write_str("worker cancelled"),
            Self::Pipeline(error) => write!(f, "pipeline stopped: {error}"),
            Self::Job(error) => write!(f, "worker job failed: {error}"),
            Self::JobCancelled(id) => write!(f, "job {id} cancelled"),
            Self::JobTimeout => f.write_str("job timed out"),
        }
    }
}

impl std::error::Error for WorkerError {}

impl From<PipelineSetupError> for WorkerError {
    fn from(error: PipelineSetupError) -> Self {
        Self::Setup(error)
    }
}

pub struct HeartbeatOptions {
    pub period: Duration,
    pub monitor_timeout: Duration,
}

impl Default for HeartbeatOptions {
    fn default() -> Self {
        Self {
            period: Duration::from_secs(1),
            monitor_timeout: Duration::from_secs(10),
        }
    }
}

pub struct WorkerOptions {
    /// Activate the worker after startup. Inactive workers remain discoverable.
    pub start_active: bool,
    pub start_frame: StartFrame,
    /// Starts after processor setup. Readiness requires this frame at the sink.
    pub start_timeout: Duration,
    /// Bounds cleanup after end, cancellation, or failure.
    pub shutdown_timeout: Duration,
    pub heartbeats: Option<HeartbeatOptions>,
    pub jobs: JobHandlers,
}

impl Default for WorkerOptions {
    fn default() -> Self {
        Self {
            start_active: true,
            start_frame: StartFrame::default(),
            start_timeout: Duration::from_secs(20),
            shutdown_timeout: Duration::from_secs(20),
            heartbeats: None,
            jobs: JobHandlers::default(),
        }
    }
}

/// A ready worker can be inactive while other workers handle bus traffic.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WorkerActivation {
    Inactive,
    Active {
        args: Option<serde_json::Map<String, serde_json::Value>>,
    },
}

impl WorkerActivation {
    pub fn is_active(&self) -> bool {
        matches!(self, Self::Active { .. })
    }
}

pub enum WorkerEvent {
    Started,
    ActivationChanged(WorkerActivation),
    Frame(DirectedFrame),
    Heartbeat {
        latency: Duration,
    },
    HeartbeatTimeout,
    /// Fired when a drain probe completes its three-leg round trip.
    Flushed {
        id: u64,
    },
    Finished(Result<(), WorkerError>),
}

#[derive(Clone)]
enum State {
    Starting,
    Running,
    Finished(Result<(), WorkerError>),
}

type FlushCompletions = FuturesUnordered<BoxFuture<'static, ()>>;

enum Command {
    Activation(WorkerActivation, oneshot::Sender<()>),
    End,
    Frame(DirectedFrame),
    Flush {
        probe: PipelineFlushFrame,
        reached: oneshot::Receiver<()>,
        reported: oneshot::Sender<u64>,
    },
    Job(jobs::PendingJob),
}

#[derive(Clone)]
struct Route {
    ready: bool,
    activation: watch::Receiver<WorkerActivation>,
    events: broadcast::WeakSender<Arc<WorkerEvent>>,
    progress: watch::Receiver<()>,
    commands: mpsc::Sender<Command>,
    cancel: CancellationToken,
}

/// A local bus. Each worker has its own bounded mailbox. Cancellation bypasses
/// the mailbox so a busy or stalled pipeline can still be stopped.
#[derive(Clone)]
pub struct WorkerBus {
    #[cfg(any(feature = "redis-bus", feature = "pgmq-bus"))]
    registry_changes: watch::Sender<()>,
    runner: Arc<str>,
    directory: Arc<Mutex<registry::Directory>>,
    active_jobs: Arc<Mutex<HashMap<u64, jobs::ActiveJob>>>,
    flushes: bridge::FlushRegistry,
}

impl WorkerBus {
    pub fn start(
        &self,
        name: impl Into<String>,
        mut pipeline: ChannelPipeline,
        options: WorkerOptions,
    ) -> Result<PipelineWorker, WorkerError> {
        if options
            .heartbeats
            .as_ref()
            .is_some_and(|h| h.period.is_zero() || h.monitor_timeout.is_zero())
        {
            return Err(WorkerError::InvalidHeartbeat);
        }
        let output = pipeline.take_output().ok_or(WorkerError::MissingOutput)?;
        let upstream = pipeline.take_upstream().ok_or(WorkerError::MissingOutput)?;
        let name = name.into();
        let (commands, inbox) = mpsc::channel(64);
        let cancel = CancellationToken::new();
        let (progress, sink_progress) = watch::channel(());
        let (events_tx, events) = broadcast::channel(128);
        let (activation, activation_rx) = watch::channel(WorkerActivation::Inactive);
        {
            let mut directory = self.directory.lock().unwrap();
            let routes = &mut directory.routes;
            if routes.contains_key(&name) {
                return Err(WorkerError::Duplicate(name));
            }
            routes.insert(
                name.clone(),
                Route {
                    ready: false,
                    activation: activation_rx,
                    events: events_tx.downgrade(),
                    progress: sink_progress,
                    commands,
                    cancel: cancel.clone(),
                },
            );
        }

        let bus = self.clone();
        let (state_tx, state) = watch::channel(State::Starting);
        let mut actor = Actor {
            progress,
            output,
            upstream,
            signals: WorkerSignals {
                #[cfg(any(feature = "redis-bus", feature = "pgmq-bus"))]
                registry_changes: self.registry_changes.clone(),
                events: events_tx,
                activation,
            },
            state: state_tx,
            inbox,
            jobs: JoinSet::new(),
            completed_flushes: FlushCompletions::new(),
        };
        let worker_cancel = cancel.clone();
        let shutdown_timeout = options.shutdown_timeout;
        let task = tokio::spawn(async move {
            let result = tokio::select! {
                biased;
                _ = worker_cancel.cancelled() => Err(WorkerError::Cancelled),
                result = actor.run(&pipeline, options, || bus.mark_ready(&name)) => result,
            };
            if let Some(route) = bus.directory.lock().unwrap().routes.get_mut(&name) {
                route.ready = false;
                #[cfg(any(feature = "redis-bus", feature = "pgmq-bus"))]
                bus.registry_changes.send_replace(());
            }
            // Closing the two boundary receivers also releases processors blocked
            // in a send. Bound cleanup for processors stuck in external I/O.
            let Actor {
                output,
                upstream,
                signals,
                state,
                inbox,
                mut jobs,
                mut completed_flushes,
                ..
            } = actor;
            // Report already-completed probes before the terminal event even if
            // the sink delivered EndFrame in the same scheduling turn.
            while let Some(Some(())) = completed_flushes.next().now_or_never() {}
            drop((output, upstream, inbox, completed_flushes));
            let cleaned = tokio::time::timeout(shutdown_timeout, async {
                tokio::join!(jobs.shutdown(), pipeline.shutdown());
            })
            .await;
            let result = result.and_then(|()| {
                cleaned.map_err(|_| WorkerError::Pipeline("cleanup timed out".into()))
            });
            bus.directory.lock().unwrap().routes.remove(&name);
            state.send_replace(State::Finished(result.clone()));
            let _ = signals
                .events
                .send(Arc::new(WorkerEvent::Finished(result.clone())));
            result
        });
        Ok(PipelineWorker {
            cancel,
            state,
            events,
            task: Some(task),
        })
    }

    fn route(&self, target: &str) -> Result<Route, WorkerError> {
        self.directory
            .lock()
            .unwrap()
            .routes
            .get(target)
            .cloned()
            .ok_or_else(|| WorkerError::Unavailable(target.into()))
    }

    /// Observe subsequent events from the current instance without owning its lifetime.
    /// A slow receiver gets a lag error; a replacement instance has a fresh stream.
    pub fn subscribe_worker_events(
        &self,
        target: &str,
    ) -> Result<broadcast::Receiver<Arc<WorkerEvent>>, WorkerError> {
        self.route(target)?
            .events
            .upgrade()
            .map(|events| events.subscribe())
            .ok_or_else(|| WorkerError::Unavailable(target.into()))
    }

    async fn send(&self, target: &str, command: Command) -> Result<(), WorkerError> {
        self.route(target)?
            .commands
            .send(command)
            .await
            .map_err(|_| WorkerError::Unavailable(target.into()))
    }

    pub async fn queue_frame(
        &self,
        target: &str,
        frame: FrameEnum,
        direction: FrameDirection,
    ) -> Result<(), WorkerError> {
        self.send(target, Command::Frame(DirectedFrame { frame, direction }))
            .await
    }

    /// Fan out to the workers currently registered on this bus. A frame may contain
    /// a one-shot completion sender, so callers construct one frame per recipient.
    pub async fn broadcast_frame(
        &self,
        direction: FrameDirection,
        mut make_frame: impl FnMut(&str) -> FrameEnum,
    ) -> BTreeMap<String, Result<(), WorkerError>> {
        let routes = self.directory.lock().unwrap().routes.clone();
        let sends = routes.into_iter().map(|(name, route)| {
            let frame = make_frame(&name);
            async move {
                let result = route
                    .commands
                    .send(Command::Frame(DirectedFrame { frame, direction }))
                    .await
                    .map_err(|_| WorkerError::Unavailable(name.clone()));
                (name, result)
            }
        });
        futures_util::future::join_all(sends)
            .await
            .into_iter()
            .collect()
    }

    /// Queue a three-leg drain probe behind earlier bus commands. The deadline
    /// measures time with no non-heartbeat output from this worker's pipeline.
    pub async fn flush(&self, target: &str, idle_timeout: Duration) -> Result<(), WorkerError> {
        self.flush_with_id(target, idle_timeout).await.map(|_| ())
    }

    /// Return the ID also reported by WorkerEvent::Flushed, so callers can
    /// correlate simultaneous drains on the same worker.
    pub async fn flush_with_id(
        &self,
        target: &str,
        idle_timeout: Duration,
    ) -> Result<u64, WorkerError> {
        let mut route = self.route(target)?;
        route.progress.borrow_and_update();
        let (completion, reached) = oneshot::channel();
        let probe = PipelineFlushFrame::new(completion);
        let mut foreign = self.flushes.register(target, probe.flush_id);
        let flush = async {
            let (reported, report) = oneshot::channel();
            route
                .commands
                .send(Command::Flush {
                    probe,
                    reached,
                    reported,
                })
                .await
                .map_err(|_| WorkerError::Flush(FlushError::Closed))?;
            report
                .await
                .map_err(|_| WorkerError::Flush(FlushError::Closed))
        };
        tokio::pin!(flush);
        loop {
            tokio::select! {
                biased;
                result = &mut flush => return result,
                _ = route.cancel.cancelled() => return Err(WorkerError::Cancelled),
                _ = foreign.progress.changed() => {},
                result = route.progress.changed() => {
                    result.map_err(|_| WorkerError::Flush(FlushError::Closed))?;
                }
                _ = tokio::time::sleep(idle_timeout) => return Err(WorkerError::Flush(FlushError::TimedOut)),
            }
        }
    }

    /// Read the current activation state, including the most recent activation arguments.
    pub fn activation(&self, target: &str) -> Result<WorkerActivation, WorkerError> {
        Ok(self.route(target)?.activation.borrow().clone())
    }

    /// Activate after earlier mailbox commands and notify observers, including for
    /// reactivation with new arguments. Returns after the actor applies the change.
    pub async fn activate(
        &self,
        target: &str,
        args: Option<serde_json::Map<String, serde_json::Value>>,
    ) -> Result<(), WorkerError> {
        self.set_activation(target, WorkerActivation::Active { args })
            .await
    }

    /// Drop subsequently delivered bus frames and decline new jobs. Running jobs,
    /// processor activity, readiness watches and explicit shutdown stay independent.
    pub async fn deactivate(&self, target: &str) -> Result<(), WorkerError> {
        self.set_activation(target, WorkerActivation::Inactive)
            .await
    }

    async fn set_activation(
        &self,
        target: &str,
        activation: WorkerActivation,
    ) -> Result<(), WorkerError> {
        let (applied, wait) = oneshot::channel();
        self.send(target, Command::Activation(activation, applied))
            .await?;
        wait.await
            .map_err(|_| WorkerError::Unavailable(target.into()))
    }

    /// Queue an EndFrame after earlier data. Await the worker handle to observe completion.
    pub async fn end(&self, target: &str) -> Result<(), WorkerError> {
        self.send(target, Command::End).await
    }

    pub fn cancel(&self, target: &str) -> Result<(), WorkerError> {
        self.route(target)?.cancel.cancel();
        Ok(())
    }
}

/// Owns the worker lifetime. Dropping this handle requests cancellation.
pub struct PipelineWorker {
    cancel: CancellationToken,
    state: watch::Receiver<State>,
    /// Observational events. A slow receiver gets an explicit broadcast lag error.
    pub events: broadcast::Receiver<Arc<WorkerEvent>>,
    task: Option<JoinHandle<Result<(), WorkerError>>>,
}

impl PipelineWorker {
    pub async fn wait_ready(&mut self) -> Result<(), WorkerError> {
        loop {
            match self.state.borrow_and_update().clone() {
                State::Running | State::Finished(Ok(())) => return Ok(()),
                State::Finished(Err(e)) => return Err(e),
                State::Starting => {}
            }
            self.state
                .changed()
                .await
                .map_err(|_| WorkerError::Cancelled)?;
        }
    }

    pub async fn join(mut self) -> Result<(), WorkerError> {
        self.task
            .take()
            .unwrap()
            .await
            .map_err(|e| WorkerError::Pipeline(e.to_string()))?
    }
}

impl Drop for PipelineWorker {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

struct WorkerSignals {
    #[cfg(any(feature = "redis-bus", feature = "pgmq-bus"))]
    registry_changes: watch::Sender<()>,
    events: broadcast::Sender<Arc<WorkerEvent>>,
    activation: watch::Sender<WorkerActivation>,
}

impl WorkerSignals {
    fn set_activation(&self, state: WorkerActivation) {
        self.activation.send_replace(state.clone());
        #[cfg(any(feature = "redis-bus", feature = "pgmq-bus"))]
        self.registry_changes.send_replace(());
        let _ = self
            .events
            .send(Arc::new(WorkerEvent::ActivationChanged(state)));
    }
}

struct Actor {
    progress: watch::Sender<()>,
    output: PriorityReceiver,
    upstream: PriorityReceiver,
    signals: WorkerSignals,
    state: watch::Sender<State>,
    inbox: mpsc::Receiver<Command>,
    jobs: JoinSet<()>,
    completed_flushes: FlushCompletions,
}

impl Actor {
    async fn run(
        &mut self,
        pipeline: &ChannelPipeline,
        options: WorkerOptions,
        ready: impl FnOnce(),
    ) -> Result<(), WorkerError> {
        pipeline.wait_for_setup().await?;
        let start_id = options.start_frame.fields.id;
        pipeline.send(options.start_frame.into()).await;
        tokio::time::timeout(options.start_timeout, async {
            loop {
                let frame = receive(&mut self.output, &mut self.upstream).await?;
                if matches!(&frame.frame, FrameEnum::Start(f) if f.fields.id == start_id)
                    && frame.direction == FrameDirection::Downstream
                {
                    return Ok::<(), WorkerError>(());
                }
                check_boundary_frame(&frame)?;
                let _ = self
                    .signals
                    .events
                    .send(Arc::new(WorkerEvent::Frame(frame)));
            }
        })
        .await
        .map_err(|_| WorkerError::StartTimeout)??;
        let _ = self.signals.events.send(Arc::new(WorkerEvent::Started));
        ready();
        if options.start_active {
            self.signals
                .set_activation(WorkerActivation::Active { args: None });
        }
        self.state.send_replace(State::Running);

        let clock = Instant::now();
        let mut seen_at = Instant::now();
        let heartbeats = options.heartbeats;
        let monitor_period = heartbeats.as_ref().map(|h| h.monitor_timeout);
        let (feedback, lifecycle) = mpsc::unbounded_channel();
        let ingress = process_inbox(
            &mut self.inbox,
            lifecycle,
            pipeline,
            options.jobs,
            &mut self.jobs,
            &self.signals,
            &mut self.completed_flushes,
        );
        let send_probes = async {
            if let Some(options) = heartbeats {
                let mut ticks = tokio::time::interval(options.period);
                ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
                loop {
                    ticks.tick().await;
                    let nanos = clock.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
                    pipeline.send(HeartbeatFrame::new(nanos).into()).await;
                }
            }
            std::future::pending::<()>().await;
        };
        tokio::pin!(ingress, send_probes);
        loop {
            tokio::select! {
                _ = &mut ingress => return Err(WorkerError::Cancelled),
                _ = &mut send_probes => unreachable!(),
                _ = pipeline.cancel_token().cancelled() => return Err(WorkerError::Cancelled),
                _ = async {
                    if let Some(period) = monitor_period { tokio::time::sleep_until(seen_at + period).await; }
                    else { std::future::pending().await }
                } => {
                    seen_at = Instant::now();
                    let _ = self.signals.events.send(Arc::new(WorkerEvent::HeartbeatTimeout));
                }
                frame = receive(&mut self.output, &mut self.upstream) => {
                    let frame = frame?;
                    if frame.direction == FrameDirection::Downstream && !matches!(frame.frame, FrameEnum::Heartbeat(_)) {
                        self.progress.send_replace(());
                    }
                    check_boundary_frame(&frame)?;
                    let frame = match lifecycle_request(frame) {
                        BoundaryAction::Observe(frame) => frame,
                        BoundaryAction::Queue(request) => {
                            let _ = feedback.send(request);
                            continue;
                        }
                    };
                    match &frame.frame {
                        FrameEnum::End(_) | FrameEnum::Stop(_) if frame.direction == FrameDirection::Downstream => return Ok(()),
                        FrameEnum::Cancel(_) => return Err(WorkerError::Cancelled),
                        FrameEnum::Heartbeat(probe) if monitor_period.is_some() && frame.direction == FrameDirection::Downstream => {
                            seen_at = Instant::now();
                            let latency = clock.elapsed().saturating_sub(Duration::from_nanos(probe.timestamp));
                            let _ = self.signals.events.send(Arc::new(WorkerEvent::Heartbeat { latency }));
                        }
                        _ => { let _ = self.signals.events.send(Arc::new(WorkerEvent::Frame(frame))); }
                    }
                }
            }
        }
    }
}

async fn receive(
    output: &mut PriorityReceiver,
    upstream: &mut PriorityReceiver,
) -> Result<DirectedFrame, WorkerError> {
    tokio::select! { frame = output.recv() => frame, frame = upstream.recv() => frame }
        .ok_or_else(|| WorkerError::Pipeline("pipeline boundary closed".into()))
}

enum BoundaryAction {
    Observe(DirectedFrame),
    Queue(DirectedFrame),
}

// A task request sent downstream first returns to the source. Once it reaches
// the source, send the concrete lifecycle frame down the whole pipeline.
fn lifecycle_request(frame: DirectedFrame) -> BoundaryAction {
    let directed = match (frame.direction, frame.frame) {
        (
            FrameDirection::Downstream,
            frame @ (FrameEnum::EndTask(_)
            | FrameEnum::CancelTask(_)
            | FrameEnum::StopTask(_)
            | FrameEnum::InterruptionTask(_)),
        ) => {
            return BoundaryAction::Queue(DirectedFrame {
                frame,
                direction: FrameDirection::Upstream,
            });
        }
        (FrameDirection::Upstream, FrameEnum::EndTask(task)) => {
            let frame = EndFrame {
                reason: task.reason,
                ..Default::default()
            };
            frame.into()
        }
        (FrameDirection::Upstream, FrameEnum::CancelTask(task)) => {
            CancelFrame::new(task.reason).into()
        }
        (FrameDirection::Upstream, FrameEnum::StopTask(_)) => StopFrame::new().into(),
        (FrameDirection::Upstream, FrameEnum::InterruptionTask(task)) => {
            let frame = InterruptionFrame {
                notify: task.notify,
                ..Default::default()
            };
            frame.into()
        }
        (direction, frame) => return BoundaryAction::Observe(DirectedFrame { frame, direction }),
    };
    BoundaryAction::Queue(DirectedFrame {
        frame: directed,
        direction: FrameDirection::Downstream,
    })
}

fn check_boundary_frame(frame: &DirectedFrame) -> Result<(), WorkerError> {
    match &frame.frame {
        FrameEnum::FatalError(error) => Err(WorkerError::Pipeline(error.error.clone())),
        FrameEnum::Error(error) if error.fatal => Err(WorkerError::Pipeline(error.error.clone())),
        FrameEnum::Interruption(signal) if frame.direction == FrameDirection::Downstream => {
            signal.complete();
            Ok(())
        }
        _ => Ok(()),
    }
}

async fn process_inbox(
    inbox: &mut mpsc::Receiver<Command>,
    mut lifecycle: mpsc::UnboundedReceiver<DirectedFrame>,
    pipeline: &ChannelPipeline,
    handlers: JobHandlers,
    jobs: &mut JoinSet<()>,
    signals: &WorkerSignals,
    completed_flushes: &mut FlushCompletions,
) {
    loop {
        tokio::select! {
            _ = jobs.join_next(), if !jobs.is_empty() => {}
            _ = completed_flushes.next(), if !completed_flushes.is_empty() => {}
            Some(frame) = lifecycle.recv() => pipeline.queue_frame(frame.frame, frame.direction).await,
            command = inbox.recv() => match command {
                Some(Command::Activation(activation, applied)) => {
                    signals.set_activation(activation);
                    let _ = applied.send(());
                }
                Some(Command::End) => pipeline.send(EndFrame::new().into()).await,
                Some(Command::Frame(frame)) => {
                    if signals.activation.borrow().is_active() {
                        pipeline.queue_frame(frame.frame, frame.direction).await;
                    }
                }
                Some(Command::Flush { probe, reached, reported }) => {
                    let id = probe.flush_id;
                    let events = signals.events.clone();
                    // The worker owns the event. A caller may time out while
                    // the probe is still moving and completing normally.
                    completed_flushes.push(async move {
                        if reached.await.is_ok() {
                            let _ = events.send(Arc::new(WorkerEvent::Flushed { id }));
                            let _ = reported.send(id);
                        }
                    }.boxed());
                    pipeline.send(probe.into()).await;
                }
                Some(Command::Job(job)) => {
                    if signals.activation.borrow().is_active() {
                        job.dispatch(&handlers, jobs);
                    } else {
                        job.reject_inactive();
                    }
                }
                None => return,
            }
        }
    }
}
