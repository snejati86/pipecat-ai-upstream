// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::future::Future;
use std::sync::{Arc, Weak};
use std::time::Duration;
use tokio_util::sync::CancellationToken;

use futures_util::{future::BoxFuture, stream::FuturesUnordered, FutureExt, StreamExt};
use serde_json::Value;
use std::panic::AssertUnwindSafe;
use tokio::{
    sync::{mpsc, oneshot, watch, Semaphore},
    task::JoinSet,
};

use super::{Command, JobError, JobFailure, WorkerBus, WorkerError};
use crate::utils::id::obj_id;

mod ui;
pub use ui::RtviUiJobHandle;
use ui::{UiAdmission, UiReporter};

#[derive(Clone, Debug)]
pub struct JobRequest {
    /// All requests dispatched by one group share this identifier.
    pub id: u64,
    pub name: String,
    pub payload: Value,
    worker: String,
    events: Option<mpsc::Sender<JobEvent>>,
    urgent_events: Option<mpsc::Sender<JobEvent>>,
    ui: Option<Arc<UiReporter>>,
    requests: Arc<Semaphore>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JobEventKind {
    Update,
    UrgentUpdate,
    StreamStart,
    StreamData,
    StreamEnd,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobEvent {
    pub id: u64,
    pub worker: String,
    pub kind: JobEventKind,
    pub data: Value,
}

impl JobRequest {
    /// Deliver a progress update or a stream event to this requester's receiver.
    /// A bounded channel preserves event order and applies backpressure.
    pub async fn emit(&self, kind: JobEventKind, data: Value) {
        if let Some(ui) = &self.ui {
            ui.update(&self.worker, kind, &data).await;
        }
        let events = match kind {
            JobEventKind::UrgentUpdate => self.urgent_events.as_ref().or(self.events.as_ref()),
            _ => self.events.as_ref(),
        };
        if let Some(events) = events {
            let event = JobEvent {
                id: self.id,
                worker: self.worker.clone(),
                kind,
                data,
            };
            let _ = events.send(event).await;
        }
    }
    /// Wait for a client to request this worker's current progress. Each call
    /// consumes one request. Returns false after the job is no longer active.
    pub async fn update_requested(&self) -> bool {
        match self.requests.acquire().await {
            Ok(permit) => {
                permit.forget();
                true
            }
            Err(_) => false,
        }
    }
}

/// When a group sends its requests.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum JobDispatch {
    /// Queue each request at once. A target that is not registered fails.
    #[default]
    Immediate,
    /// Wait for every target to register first. The group deadline and
    /// cancellation include this wait.
    WhenAllReady,
}

/// What a group does when one of its workers fails.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum OnJobError {
    /// End the group with that failure and cancel the handlers still running.
    #[default]
    CancelGroup,
    /// Record the failure as that worker's response and wait for the others.
    Continue,
}

/// Who may cancel a running group. Its owner always can.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum JobCancellation {
    /// Any client that knows the job ID, through `WorkerBus::request_cancel_job`.
    #[default]
    ById,
    OwnerOnly,
}

/// How a job or job group runs. The default dispatches at once with no
/// deadline, ends on the first failure, and accepts cancellation by ID.
#[derive(Default)]
pub struct JobGroupOptions {
    pub dispatch: JobDispatch,
    pub timeout: Option<Duration>,
    /// Ignored by `WorkerBus::job`, whose single worker's failure is its result.
    pub on_error: OnJobError,
    pub cancellation: JobCancellation,
    pub events: Option<mpsc::Sender<JobEvent>>,
    /// An independent lane for urgent updates. With a single event channel
    /// configured, urgent events use that channel and keep their event kind.
    pub urgent_events: Option<mpsc::Sender<JobEvent>>,
}

/// Bounded FIFO lanes with urgent updates drained first.
pub struct JobEvents {
    data: mpsc::Receiver<JobEvent>,
    urgent: mpsc::Receiver<JobEvent>,
}

impl JobEvents {
    /// Stop accepting events. Those already queued remain readable.
    pub fn close(&mut self) {
        self.data.close();
        self.urgent.close();
    }

    pub async fn recv(&mut self) -> Option<JobEvent> {
        tokio::select! {
            biased;
            Some(event) = self.urgent.recv() => Some(event),
            Some(event) = self.data.recv() => Some(event),
            else => None,
        }
    }
}

impl JobGroupOptions {
    /// Install a priority-aware progress and stream receiver. Capacity must be
    /// positive and applies independently to each lane.
    pub fn with_priority_events(mut self, capacity: usize) -> (Self, JobEvents) {
        let (events, data) = mpsc::channel(capacity);
        let (urgent_events, urgent) = mpsc::channel(capacity);
        self.events = Some(events);
        self.urgent_events = Some(urgent_events);
        (self, JobEvents { data, urgent })
    }
}

type Handler = Arc<dyn Fn(JobRequest) -> BoxFuture<'static, Result<Value, JobError>> + Send + Sync>;

#[derive(Default)]
pub struct JobHandlers(HashMap<String, Handler>);

impl JobHandlers {
    /// Register the handler for a named job. The message of a returned
    /// [`JobError`] is what the requester receives.
    pub fn insert<F, Fut>(&mut self, name: impl Into<String>, handler: F)
    where
        F: Fn(JobRequest) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Value, JobError>> + Send + 'static,
    {
        self.0
            .insert(name.into(), Arc::new(move |job| Box::pin(handler(job))));
    }
}

pub(super) struct PendingJob {
    request: JobRequest,
    bus: WorkerBus,
    reply: oneshot::Sender<Result<Value, WorkerError>>,
}

impl PendingJob {
    pub(super) fn reject_inactive(self) {
        let _ = self
            .reply
            .send(Err(WorkerError::Inactive(self.request.worker)));
    }

    pub(super) fn dispatch(self, handlers: &JobHandlers, jobs: &mut JoinSet<()>) {
        let PendingJob {
            request,
            bus,
            mut reply,
        } = self;
        let Some(handler) = handlers.0.get(&request.name).cloned() else {
            let _ = reply.send(Err(JobFailure::UnknownJob(request.name).into()));
            return;
        };
        jobs.spawn(async move {
            // The requester can cancel by dropping its reply receiver. Stop before
            // invoking the handler if this happened while waiting for readiness.
            if reply.is_closed() {
                return;
            }
            let requests = UpdateSubscription(request.requests.clone());
            let _handler_lifetime = {
                let mut active = bus.active_jobs.lock().unwrap();
                let Some(group) = active.get_mut(&request.id) else {
                    return;
                };
                group
                    .requests
                    .insert(request.worker.clone(), Arc::downgrade(&requests.0));
                group.handler_lifetime.clone()
            };
            tokio::select! {
                biased;
                _ = reply.closed() => {}
                result = AssertUnwindSafe(async { handler(request).await }).catch_unwind() => {
                    let response = match result {
                        Ok(outcome) => outcome.map_err(|error| JobFailure::Handler(error).into()),
                        Err(_) => Err(JobFailure::Panicked.into()),
                    };
                    let _ = reply.send(response);
                }
            }
        });
    }
}

#[derive(Debug)]
pub struct JobGroup {
    pub id: u64,
    pub responses: BTreeMap<String, Result<Value, WorkerError>>,
}

struct UpdateSubscription(Arc<Semaphore>);

impl Drop for UpdateSubscription {
    fn drop(&mut self) {
        self.0.close();
    }
}

// A remote single-target job can receive requests as soon as its wire ID
// is admitted, including before the native worker polls its mailbox.
struct RemoteHandler {
    lifetime: watch::Sender<()>,
    update_requests: Arc<Semaphore>,
}

struct JobReporting {
    update_requests: Option<Arc<Semaphore>>,
    ui: Option<Arc<UiReporter>>,
}

pub(super) struct ObservedJobRun {
    pub group: RunningJobGroup,
    pub drained: watch::Receiver<()>,
    pub events: JobEvents,
}

pub(super) struct ActiveJob {
    // Closing the last sender acknowledges that all admitted handlers have exited.
    handler_lifetime: Option<watch::Sender<()>>,
    requests: HashMap<String, Weak<Semaphore>>,
    token: CancellationToken,
    cancellable: bool,
}

struct Registration {
    id: u64,
    bus: WorkerBus,
}

impl Drop for Registration {
    fn drop(&mut self) {
        self.bus.active_jobs.lock().unwrap().remove(&self.id);
    }
}

/// Lets a requester obtain the job ID immediately. Dropping the handle cancels
/// outstanding work even when external cancellation is disabled.
pub struct RunningJobGroup {
    pub id: u64,
    token: CancellationToken,
    task: tokio::task::JoinHandle<Result<JobGroup, WorkerError>>,
}

impl RunningJobGroup {
    pub(super) fn cancellation(&self) -> CancellationToken {
        self.token.clone()
    }

    pub fn cancel(&self) {
        self.token.cancel();
    }

    pub async fn wait(mut self) -> Result<JobGroup, WorkerError> {
        (&mut self.task)
            .await
            .map_err(|error| JobFailure::Aborted(error.to_string()))?
    }
}

impl Drop for RunningJobGroup {
    fn drop(&mut self) {
        self.cancel();
    }
}

impl WorkerBus {
    async fn request(&self, target: &str, request: JobRequest) -> Result<Value, WorkerError> {
        let (reply, response) = oneshot::channel();
        self.send(
            target,
            Command::Job(PendingJob {
                request,
                bus: self.clone(),
                reply,
            }),
        )
        .await?;
        response
            .await
            .map_err(|_| WorkerError::Unavailable(target.into()))?
    }

    /// Run a named job on one worker and return its result. Dropping the future
    /// or expiring `options.timeout` cancels the handler. The timeout includes
    /// time in the worker's mailbox before readiness.
    pub async fn job(
        &self,
        target: &str,
        name: &str,
        payload: Value,
        options: JobGroupOptions,
    ) -> Result<Value, WorkerError> {
        let options = JobGroupOptions {
            on_error: OnJobError::Continue,
            ..options
        };
        let mut group = self.job_group(&[target], name, payload, options).await?;
        group
            .responses
            .remove(target)
            .expect("single worker result missing")
    }

    /// Run the same named job concurrently on distinct workers and collect
    /// each response. With [`OnJobError::CancelGroup`] the first failure drops
    /// the remaining response receivers, which cancels their handlers.
    pub async fn job_group(
        &self,
        targets: &[&str],
        name: &str,
        payload: Value,
        options: JobGroupOptions,
    ) -> Result<JobGroup, WorkerError> {
        self.start_job_group(targets, name, payload, options)?
            .wait()
            .await
    }

    /// Request cancellation by a client-supplied ID. Returns false for an
    /// unknown, finished, or non-cancellable job.
    pub fn request_cancel_job(&self, id: u64) -> bool {
        let jobs = self.active_jobs.lock().unwrap();
        match jobs.get(&id) {
            Some(job) if job.cancellable => {
                job.token.cancel();
                true
            }
            _ => false,
        }
    }

    /// Ask one active participant for a fresh progress update. Its handler
    /// receives the request through JobRequest::update_requested.
    pub fn request_job_update(&self, id: u64, worker: &str) -> bool {
        let jobs = self.active_jobs.lock().unwrap();
        let requests = jobs
            .get(&id)
            .filter(|group| !group.token.is_cancelled())
            .and_then(|group| group.requests.get(worker))
            .and_then(Weak::upgrade);
        if let Some(requests) = requests.filter(|requests| !requests.is_closed()) {
            requests.add_permits(1);
            true
        } else {
            false
        }
    }

    /// Start dispatch immediately and return the job ID before any worker is ready.
    pub fn start_job_group(
        &self,
        targets: &[&str],
        name: &str,
        payload: Value,
        options: JobGroupOptions,
    ) -> Result<RunningJobGroup, WorkerError> {
        self.start_group(targets, name, payload, options, None, None)
    }

    /// Remote callers can disappear while an actor is executing their request.
    /// The receiver closes after the group and its last admitted handler exit.
    /// The handler consumes one `update_requests` permit per progress request;
    /// the caller adds them.
    pub(super) fn start_observed_job(
        &self,
        target: &str,
        name: &str,
        payload: Value,
        update_requests: Arc<Semaphore>,
    ) -> Result<ObservedJobRun, WorkerError> {
        let (lifetime, drained) = watch::channel(());
        let (options, events) = JobGroupOptions {
            on_error: OnJobError::Continue,
            ..Default::default()
        }
        .with_priority_events(8);
        let handler = RemoteHandler {
            lifetime,
            update_requests,
        };
        let group = self.start_group(&[target], name, payload, options, Some(handler), None)?;
        Ok(ObservedJobRun {
            group,
            drained,
            events,
        })
    }

    fn start_group(
        &self,
        targets: &[&str],
        name: &str,
        payload: Value,
        options: JobGroupOptions,
        remote: Option<RemoteHandler>,
        ui: Option<UiAdmission>,
    ) -> Result<RunningJobGroup, WorkerError> {
        let distinct = targets
            .iter()
            .map(|target| (*target).to_owned())
            .collect::<BTreeSet<_>>();
        if distinct.len() != targets.len() {
            return Err(JobFailure::DuplicateWorker.into());
        }
        let id = obj_id();
        let token = CancellationToken::new();
        let update_requests = remote
            .as_ref()
            .map(|handler| handler.update_requests.clone());
        self.active_jobs.lock().unwrap().insert(
            id,
            ActiveJob {
                handler_lifetime: remote.map(|handler| handler.lifetime),
                token: token.clone(),
                cancellable: options.cancellation == JobCancellation::ById,
                requests: HashMap::new(),
            },
        );
        let registration = Registration {
            id,
            bus: self.clone(),
        };
        let name = name.to_owned();
        let group_cancel = token.clone();
        let ui = ui.map(|ui| {
            let cancellable = options.cancellation == JobCancellation::ById;
            ui.start(id, targets, distinct.clone(), cancellable)
        });
        let task = tokio::spawn(async move {
            let work = registration.bus.collect_group(
                id,
                distinct,
                name,
                payload,
                options,
                JobReporting {
                    update_requests,
                    ui: ui.clone(),
                },
            );
            let result = tokio::select! {
                biased;
                _ = group_cancel.cancelled() => Err(WorkerError::JobCancelled(id)),
                result = work => result,
            };
            drop(registration);
            if let Some(ui) = ui {
                ui.finish();
            }
            result
        });
        Ok(RunningJobGroup { id, token, task })
    }

    async fn collect_group(
        &self,
        id: u64,
        targets: BTreeSet<String>,
        name: String,
        payload: Value,
        options: JobGroupOptions,
        reporting: JobReporting,
    ) -> Result<JobGroup, WorkerError> {
        let JobReporting {
            update_requests,
            ui,
        } = reporting;
        let JobGroupOptions {
            dispatch,
            timeout,
            on_error,
            events,
            urgent_events,
            ..
        } = options;
        let readiness = (dispatch == JobDispatch::WhenAllReady).then(|| {
            targets
                .iter()
                .map(|name| self.watch_worker(name))
                .collect::<Vec<_>>()
        });
        let mut group = JobGroup {
            id,
            responses: BTreeMap::new(),
        };
        let mut pending = FuturesUnordered::new();
        for target in targets {
            let request = JobRequest {
                id: group.id,
                name: name.clone(),
                payload: payload.clone(),
                worker: target.clone(),
                events: events.clone(),
                urgent_events: urgent_events.clone(),
                ui: ui.clone(),
                requests: update_requests
                    .clone()
                    .unwrap_or_else(|| Arc::new(Semaphore::new(0))),
            };
            pending.push(async move {
                let result = self.request(&target, request).await;
                (target, result)
            });
        }
        with_timeout(timeout, async {
            if let Some(watches) = readiness {
                for mut watch in watches {
                    watch.recv().await.ok_or(WorkerError::Cancelled)?;
                }
            }
            while let Some((target, response)) = pending.next().await {
                if let Some(ui) = &ui {
                    ui.response(&target, &response);
                }
                match response {
                    Err(error) if on_error == OnJobError::CancelGroup => {
                        return Err(JobFailure::Worker {
                            worker: target,
                            source: Box::new(error),
                        }
                        .into());
                    }
                    response => group.responses.insert(target, response),
                };
            }
            Ok(group)
        })
        .await
    }
}

async fn with_timeout<T>(
    timeout: Option<Duration>,
    work: impl Future<Output = Result<T, WorkerError>>,
) -> Result<T, WorkerError> {
    match timeout {
        Some(limit) => tokio::time::timeout(limit, work)
            .await
            .map_err(|_| WorkerError::JobTimeout)?,
        None => work.await,
    }
}
