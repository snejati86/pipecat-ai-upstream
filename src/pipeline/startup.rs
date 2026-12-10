// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use std::time::Duration;

/// A processor's startup timing relative to pipeline creation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProcessorSetup {
    pub processor_id: u64,
    pub processor_name: String,
    pub started_at: Duration,
    pub finished_at: Duration,
}

/// Report emitted when all processors have finished setup.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PipelineSetup {
    pub elapsed: Duration,
    pub processors: Vec<ProcessorSetup>,
}

/// Why a pipeline did not finish setting up its processors.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum PipelineSetupError {
    #[error("{processor} timed out during setup")]
    TimedOut { processor: String },
    #[error("{processor} panicked during setup")]
    Panicked { processor: String },
    #[error("pipeline setup was cancelled")]
    Cancelled,
}

pub(super) struct SetupProgress {
    pub remaining: usize,
    pub timings: Vec<ProcessorSetup>,
    pub failure: Option<PipelineSetupError>,
}
