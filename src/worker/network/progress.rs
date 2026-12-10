// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
};

use serde_json::{Map, Value};
use tokio::sync::mpsc;

use crate::worker::BusError;

/// Progress from the remote worker serving one remote job.
#[derive(Debug, PartialEq, Eq)]
pub struct JobUpdate {
    pub urgent: bool,
    pub update: Option<Map<String, Value>>,
}

/// Bounded ordinary and urgent progress lanes for one job. Each lane preserves
/// its publication order. When both have data, recv returns an urgent update.
pub struct JobUpdates {
    data: mpsc::Receiver<JobUpdate>,
    urgent: mpsc::Receiver<JobUpdate>,
    dropped: Arc<AtomicU64>,
}

impl JobUpdates {
    /// Drain accepted updates, including those preceding the final response.
    pub async fn recv(&mut self) -> Option<JobUpdate> {
        tokio::select! {
            biased;
            Some(update) = self.urgent.recv() => Some(update),
            Some(update) = self.data.recv() => Some(update),
            else => None,
        }
    }

    /// Number of new updates discarded because their lane was full.
    /// Slow progress consumers never delay cancellation or terminal responses.
    pub fn dropped(&self) -> u64 {
        self.dropped.load(Ordering::Relaxed)
    }
}

pub(super) struct UpdateSender {
    data: mpsc::Sender<JobUpdate>,
    urgent: mpsc::Sender<JobUpdate>,
    dropped: Arc<AtomicU64>,
}

impl UpdateSender {
    pub fn channel(capacity: usize) -> Result<(Self, JobUpdates), BusError> {
        if !(1..=64).contains(&capacity) {
            return Err(BusError::InvalidUpdateCapacity(capacity));
        }
        let (data_tx, data) = mpsc::channel(capacity);
        let (urgent_tx, urgent) = mpsc::channel(capacity);
        let dropped = Arc::new(AtomicU64::new(0));
        Ok((
            Self {
                data: data_tx,
                urgent: urgent_tx,
                dropped: dropped.clone(),
            },
            JobUpdates {
                data,
                urgent,
                dropped,
            },
        ))
    }

    pub fn send(&self, update: JobUpdate) {
        let lane = if update.urgent {
            &self.urgent
        } else {
            &self.data
        };
        if matches!(
            lane.try_send(update),
            Err(mpsc::error::TrySendError::Full(_))
        ) {
            self.dropped.fetch_add(1, Ordering::Relaxed);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn full_progress_lanes_are_independent_and_drain_before_closure() {
        for capacity in [0, 65] {
            assert!(matches!(
                UpdateSender::channel(capacity),
                Err(BusError::InvalidUpdateCapacity(rejected)) if rejected == capacity
            ));
        }
        let (sender, mut updates) = UpdateSender::channel(1).unwrap();
        for urgent in [false, false, true, true] {
            sender.send(JobUpdate {
                urgent,
                update: None,
            });
        }
        drop(sender);
        assert_eq!(updates.dropped(), 2);
        assert!(updates.recv().await.unwrap().urgent);
        assert!(!updates.recv().await.unwrap().urgent);
        assert!(updates.recv().await.is_none());
    }
}
