// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use std::{fmt, time::Duration};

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

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PipelineSetupError {
    TimedOut { processor: String },
    Panicked { processor: String },
    Cancelled,
}

impl fmt::Display for PipelineSetupError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::TimedOut { processor } => write!(f, "{processor} timed out during setup"),
            Self::Panicked { processor } => write!(f, "{processor} panicked during setup"),
            Self::Cancelled => f.write_str("pipeline setup was cancelled"),
        }
    }
}

impl std::error::Error for PipelineSetupError {}

pub(super) struct SetupProgress {
    pub remaining: usize,
    pub timings: Vec<ProcessorSetup>,
    pub failure: Option<PipelineSetupError>,
}
