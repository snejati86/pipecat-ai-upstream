// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use std::collections::HashMap;
use std::sync::{Arc, Mutex, Weak};

use tokio::sync::mpsc;

use super::{Route, WorkerBus, WorkerError};

/// Identity carried by a worker's ready notification.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WorkerReadyData {
    pub worker_name: String,
    pub runner: String,
}

#[derive(Default)]
pub(super) struct Directory {
    pub(super) routes: HashMap<String, Route>,
    watchers: HashMap<String, Vec<mpsc::UnboundedSender<WorkerReadyData>>>,
}

/// A targeted registration subscription. Dropping it removes the watch.
pub struct WorkerReadyWatch {
    worker: String,
    directory: Weak<Mutex<Directory>>,
    receiver: mpsc::UnboundedReceiver<WorkerReadyData>,
}

impl WorkerReadyWatch {
    /// Receive the current ready worker, if present when the watch was created,
    /// then one notification for each new ready instance using the same name.
    pub async fn recv(&mut self) -> Option<WorkerReadyData> {
        self.receiver.recv().await
    }
}

impl Drop for WorkerReadyWatch {
    fn drop(&mut self) {
        self.receiver.close();
        if let Some(directory) = self.directory.upgrade() {
            let mut directory = directory.lock().unwrap();
            if let Some(watchers) = directory.watchers.get_mut(&self.worker) {
                watchers.retain(|sender| !sender.is_closed());
                if watchers.is_empty() {
                    directory.watchers.remove(&self.worker);
                }
            }
        }
    }
}

impl WorkerBus {
    /// Create an in-process bus identified by its runner name in ready notifications.
    pub fn new(runner_name: impl Into<String>) -> Self {
        Self {
            runner: Arc::from(runner_name.into()),
            #[cfg(any(feature = "redis-bus", feature = "pgmq-bus"))]
            registry_changes: tokio::sync::watch::channel(()).0,
            directory: Default::default(),
            active_jobs: Default::default(),
            flushes: Default::default(),
        }
    }

    fn worker_identity(&self, name: &str) -> WorkerReadyData {
        WorkerReadyData {
            worker_name: name.into(),
            runner: self.runner.to_string(),
        }
    }

    /// Current ready workers in name order. Workers in setup or already removed
    /// after shutdown are excluded.
    pub fn ready_workers(&self) -> Vec<WorkerReadyData> {
        let directory = self.directory.lock().unwrap();
        let mut workers: Vec<_> = directory
            .routes
            .iter()
            .filter(|(_, route)| route.ready)
            .map(|(name, _)| self.worker_identity(name))
            .collect();
        workers.sort_by(|a, b| a.worker_name.cmp(&b.worker_name));
        workers
    }

    /// Watch a name before or after its registration. Snapshotting readiness and
    /// subscribing happen under one lock, so a concurrent start is delivered once.
    pub fn watch_worker(&self, name: &str) -> WorkerReadyWatch {
        let (sender, receiver) = mpsc::unbounded_channel();
        let mut directory = self.directory.lock().unwrap();
        if directory.routes.get(name).is_some_and(|route| route.ready) {
            let _ = sender.send(self.worker_identity(name));
        }
        directory
            .watchers
            .entry(name.into())
            .or_default()
            .push(sender);
        WorkerReadyWatch {
            worker: name.into(),
            directory: Arc::downgrade(&self.directory),
            receiver,
        }
    }

    /// Wait for one ready registration, including a worker added later.
    pub async fn wait_for_worker(&self, name: &str) -> Result<WorkerReadyData, WorkerError> {
        self.watch_worker(name)
            .recv()
            .await
            .ok_or_else(|| WorkerError::Unavailable(name.into()))
    }

    pub(super) fn mark_ready(&self, name: &str) {
        let mut directory = self.directory.lock().unwrap();
        let route = directory
            .routes
            .get_mut(name)
            .expect("starting worker owns its route");
        if std::mem::replace(&mut route.ready, true) {
            return;
        }
        #[cfg(any(feature = "redis-bus", feature = "pgmq-bus"))]
        self.registry_changes.send_replace(());
        if let Some(watchers) = directory.watchers.get(name) {
            let data = self.worker_identity(name);
            for sender in watchers {
                let _ = sender.send(data.clone());
            }
        }
    }
}

impl Default for WorkerBus {
    fn default() -> Self {
        Self::new("local")
    }
}
