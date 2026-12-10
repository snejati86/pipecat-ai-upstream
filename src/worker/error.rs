// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! Error types of the worker bus and its codec.

use std::sync::Arc;

use crate::pipeline::{FlushError, PipelineSetupError};

/// Why a worker, or work addressed to it, did not finish.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum WorkerError {
    #[error("worker already registered: {0}")]
    Duplicate(String),
    #[error("worker unavailable: {0}")]
    Unavailable(String),
    #[error("worker inactive: {0}")]
    Inactive(String),
    #[error("both pipeline output receivers must be available")]
    MissingOutput,
    #[error("heartbeat period and timeout must be positive")]
    InvalidHeartbeat,
    #[error(transparent)]
    Setup(#[from] PipelineSetupError),
    #[error("start frame did not reach the pipeline output before its deadline")]
    StartTimeout,
    #[error("worker flush: {0}")]
    Flush(#[source] FlushError),
    #[error("worker cancelled")]
    Cancelled,
    /// A fatal error frame reached the pipeline boundary, or the worker task failed.
    #[error("pipeline stopped: {0}")]
    Pipeline(String),
    /// Both boundary receivers closed while the worker was running.
    #[error("pipeline stopped: pipeline boundary closed")]
    BoundaryClosed,
    /// Jobs and processors were still running when the shutdown deadline passed.
    #[error("pipeline stopped: cleanup timed out")]
    CleanupTimeout,
    #[error("worker job failed: {0}")]
    Job(#[from] JobFailure),
    #[error("job timed out")]
    JobTimeout,
    #[error("job {0} cancelled")]
    JobCancelled(u64),
}

/// Why a dispatched job produced no result.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum JobFailure {
    /// The handler returned an error.
    #[error(transparent)]
    Handler(#[from] JobError),
    #[error("unknown job {0}")]
    UnknownJob(String),
    #[error("job handler panicked")]
    Panicked,
    #[error("duplicate worker in job group")]
    DuplicateWorker,
    /// One worker's failure ended a group that cancels on the first error.
    #[error("{worker}: {source}")]
    Worker {
        worker: String,
        source: Box<WorkerError>,
    },
    /// The task driving the group stopped before reporting.
    #[error("{0}")]
    Aborted(String),
}

/// The error a job handler returns: a message for the requester and,
/// optionally, the error that caused it.
///
/// The message is what a remote requester receives. The cause stays local.
///
/// ```
/// # use pipecat::worker::JobError;
/// let parse = "x".parse::<u32>().unwrap_err();
/// let error = JobError::with_source("count must be a number", parse);
/// assert_eq!(error.to_string(), "count must be a number");
/// assert!(std::error::Error::source(&error).is_some());
/// ```
#[derive(Debug, Clone, thiserror::Error)]
#[error("{message}")]
pub struct JobError {
    message: String,
    source: Option<Arc<dyn std::error::Error + Send + Sync>>,
}

impl JobError {
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            source: None,
        }
    }

    pub fn with_source(
        message: impl Into<String>,
        source: impl std::error::Error + Send + Sync + 'static,
    ) -> Self {
        Self {
            message: message.into(),
            source: Some(Arc::new(source)),
        }
    }

    pub fn message(&self) -> &str {
        &self.message
    }
}

impl From<String> for JobError {
    fn from(message: String) -> Self {
        Self::new(message)
    }
}

impl From<&str> for JobError {
    fn from(message: &str) -> Self {
        Self::new(message)
    }
}

/// Two errors are equal when they carry the same message and share one cause.
impl PartialEq for JobError {
    fn eq(&self, other: &Self) -> bool {
        self.message == other.message
            && match (&self.source, &other.source) {
                (None, None) => true,
                (Some(left), Some(right)) => Arc::ptr_eq(left, right),
                _ => false,
            }
    }
}

impl Eq for JobError {}

/// Why a worker-bus envelope could not be encoded.
#[derive(Debug, thiserror::Error)]
pub enum CodecError {
    /// A source, target, runner, job or proxy name the envelope needs is empty.
    #[error("{0}")]
    MissingName(&'static str),
    /// The named payload nests an object that Pipecat peers decode as a typed value.
    #[error("{0} must contain ordinary JSON values")]
    TypedValue(&'static str),
    /// Only text and LLM response frames cross a worker bus.
    #[error("unsupported remote worker frame")]
    UnsupportedFrame,
    #[error("worker bus message exceeds 64 KiB")]
    TooLarge,
    #[error(transparent)]
    Json(#[from] serde_json::Error),
}

/// Why an operation on a Redis or PGMQ worker bus failed.
#[derive(Debug, thiserror::Error)]
pub enum BusError {
    #[error(transparent)]
    Worker(#[from] WorkerError),
    #[error(transparent)]
    Codec(#[from] CodecError),
    #[cfg(feature = "redis-bus")]
    #[error(transparent)]
    Redis(#[from] redis::RedisError),
    #[cfg(feature = "pgmq-bus")]
    #[error(transparent)]
    Postgres(#[from] tokio_postgres::Error),
    #[error("{0} must be nonempty")]
    EmptyName(&'static str),
    #[error("isolated PGMQ needs separate reader and publisher connections")]
    SharedConnection,
    /// The adapter stopped listening: it was shut down or lost its broker.
    #[error("worker bus subscription ended")]
    Disconnected,
    /// The named broker step exceeded its fixed deadline.
    #[error("{0} timed out")]
    Timeout(&'static str),
    #[error("worker bus listener failed: {0}")]
    Listener(#[from] tokio::task::JoinError),
    #[error("worker bus payload is not UTF-8: {0}")]
    Encoding(#[from] std::str::Utf8Error),
    #[error("source worker is not ready: {0}")]
    SourceNotReady(String),
    #[error("source worker was replaced: {0}")]
    SourceReplaced(String),
    /// The local worker that requested a remote job ended first.
    #[error("source worker stopped")]
    SourceStopped,
    #[error("target worker is local: {0}")]
    LocalTarget(String),
    #[error("expected one remote runner advertising {target}; found {runners}")]
    AmbiguousTarget { target: String, runners: usize },
    #[error("job timeout overflows the clock")]
    InvalidTimeout,
    #[error("job update capacity must be between 1 and 64 per lane; got {0}")]
    InvalidUpdateCapacity(usize),
    #[error("outgoing job capacity reached")]
    AtCapacity,
    /// The requester's deadline passed before the remote worker answered.
    #[error("remote job timed out")]
    JobTimeout,
    /// The requester cancelled the job.
    #[error("remote job cancelled")]
    Cancelled,
    #[error("remote job has ended")]
    JobEnded,
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::error::Error;

    #[test]
    fn job_failures_keep_their_text_and_their_cause() {
        let cause = "x".parse::<u32>().unwrap_err();
        let handler = JobError::with_source("count must be a number", cause.clone());
        assert_eq!(handler.message(), "count must be a number");
        assert_eq!(
            handler.source().unwrap().to_string(),
            cause.to_string(),
            "the handler's cause is reachable"
        );
        assert_eq!(handler, handler.clone());
        assert_ne!(handler, JobError::new("count must be a number"));
        assert_eq!(JobError::from("same"), JobError::from("same".to_owned()));

        let failed = WorkerError::Job(JobFailure::Handler(handler.clone()));
        assert_eq!(
            failed.to_string(),
            "worker job failed: count must be a number"
        );
        let group = WorkerError::Job(JobFailure::Worker {
            worker: "b".into(),
            source: Box::new(failed.clone()),
        });
        assert_eq!(
            group.to_string(),
            "worker job failed: b: worker job failed: count must be a number"
        );
        let WorkerError::Job(JobFailure::Worker { worker, source }) = &group else {
            unreachable!()
        };
        assert_eq!((worker.as_str(), &**source), ("b", &failed));
        assert!(group.source().and_then(Error::source).is_some());
        assert_eq!(
            WorkerError::Job(JobFailure::UnknownJob("sum".into())).to_string(),
            "worker job failed: unknown job sum"
        );
        assert_eq!(
            WorkerError::Job(JobFailure::Panicked).to_string(),
            "worker job failed: job handler panicked"
        );
        assert_eq!(
            WorkerError::CleanupTimeout.to_string(),
            "pipeline stopped: cleanup timed out"
        );
    }
}
