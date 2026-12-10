//
// Copyright (c) 2024-2026, Daily
//
// SPDX-License-Identifier: BSD 2-Clause License
//

//! Pipeline observers for monitoring frame flow.
//!
//! This module provides the foundation for observing frame transfers between
//! processors without modifying the pipeline structure. Observers can be used
//! for logging, debugging, analytics, and monitoring pipeline behavior.
//!
//! Use [`crate::pipeline::PipelineOptions`] to register observers. Callbacks run
//! outside processor tasks. If the observer queue fills, newer events are skipped
//! and the pipeline logs how many were lost.

pub mod base_observer;
mod latency;
mod signals;
mod startup;
mod turn_trace;
mod turn_tracking;

pub use base_observer::{Endpoint, FrameProcessed, FramePushed, Observer};
pub use latency::{
    LatencyContribution, LatencyOwnerKind, MeasuredFrom, ServiceLatency, ToolCallLatency,
    TurnLatency, TurnLatencyBreakdown, TurnLatencyTimeline, UserBotLatencyObserver,
};
pub use signals::{FrameSignal, SpeechEvent, ToolCallEvent, ToolCallPhase};
pub use startup::{
    ProcessorStartupTiming, StartupTimingObserver, StartupTimingReport, TransportTimingReport,
};
pub use turn_trace::{TracingContext, TurnTraceObserver};
pub use turn_tracking::{TurnTrackingEvent, TurnTrackingObserver};
