// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! Worker buses that share a broker with other runners.
//!
//! [`NetworkBus`] holds everything the brokers have in common: discovery of
//! remote workers, addressed frames, named jobs and backend attachments. A
//! broker contributes a transport and the loop that reads its messages.

mod backend;
mod bus;
mod jobs;
#[cfg(feature = "pgmq-bus")]
mod pgmq;
mod progress;
#[cfg(feature = "redis-bus")]
mod redis;
mod requester;
mod wire;

pub use bus::NetworkBus;
#[cfg(feature = "pgmq-bus")]
pub use pgmq::{
    PgmqJob, PgmqJobResponse, PgmqJobStatus, PgmqJobUpdate, PgmqJobUpdates, PgmqWorkerBus,
    PgmqWorkerError,
};
pub use progress::{JobUpdate as NetworkJobUpdate, JobUpdates as NetworkJobUpdates};
#[cfg(feature = "redis-bus")]
pub use redis::{
    RedisJob, RedisJobResponse, RedisJobStatus, RedisJobUpdate, RedisJobUpdates, RedisWorkerBus,
    RedisWorkerError,
};
pub use requester::{JobResponse as NetworkJobResponse, NetworkJob, NetworkJobOptions};
