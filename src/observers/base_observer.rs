//
// Copyright (c) 2024-2026, Daily
//
// SPDX-License-Identifier: BSD 2-Clause License
//

//! Base observer types for monitoring frame flow in the Pipecat pipeline.
//!
//! This module provides the core trait and data structures for observing frame
//! transfers between processors without modifying the pipeline structure.
//! Observers enable non-intrusive monitoring capabilities such as frame logging,
//! debugging, performance analysis, and analytics collection.
//!
//! # Example
//!
//! ```rust
//! use async_trait::async_trait;
//! use pipecat::observers::{Observer, FrameProcessed, FramePushed};
//!
//! struct DebugObserver;
//!
//! #[async_trait]
//! impl Observer for DebugObserver {
//!     async fn on_push_frame(&self, data: &FramePushed) {
//!         println!(
//!             "{} -> {}: {} ({:?})",
//!             data.source, data.destination, data.frame_name, data.direction
//!         );
//!     }
//! }
//! ```

use std::fmt;
use std::sync::Arc;

use async_trait::async_trait;

use crate::frames::{FrameKind, FrameType};
use crate::processors::FrameDirection;

use super::FrameSignal;

/// One end of an observed transfer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Endpoint {
    /// The pipeline's input, where callers inject frames.
    PipelineSource,
    /// A processor in the pipeline.
    Processor {
        /// The processor's unique identifier.
        id: u64,
        /// The processor's name, shared between events.
        name: Arc<str>,
    },
    /// The pipeline's output, where callers receive frames.
    PipelineSink,
}

impl Endpoint {
    /// A human-readable name for logs and timelines.
    pub fn name(&self) -> &str {
        match self {
            Self::PipelineSource => "pipeline source",
            Self::Processor { name, .. } => name,
            Self::PipelineSink => "pipeline sink",
        }
    }

    /// The processor's identifier, or `None` at a pipeline boundary.
    pub fn processor_id(&self) -> Option<u64> {
        match self {
            Self::Processor { id, .. } => Some(*id),
            Self::PipelineSource | Self::PipelineSink => None,
        }
    }

    /// Whether this is the pipeline's output.
    pub fn is_sink(&self) -> bool {
        matches!(self, Self::PipelineSink)
    }

    /// Whether this is the pipeline's input.
    pub fn is_source(&self) -> bool {
        matches!(self, Self::PipelineSource)
    }
}

impl fmt::Display for Endpoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

/// A frame arriving at a processor, reported before the processor handles it.
#[derive(Debug, Clone)]
pub struct FrameProcessed {
    /// Unique identifier of the processor processing the frame.
    pub processor_id: u64,
    /// Name of the processor processing the frame, shared between events.
    pub processor_name: Arc<str>,
    /// Unique identifier of the frame being processed.
    pub frame_id: u64,
    /// The frame's type. Match on this rather than on `frame_name`.
    pub frame_type: FrameType,
    /// The frame's display name. Extension frames report their own name here.
    pub frame_name: &'static str,
    /// The direction of the frame (downstream or upstream).
    pub direction: FrameDirection,
    /// Nanoseconds since the pipeline was created.
    pub timestamp: u64,
}

/// A frame moving from one processor to the next.
#[derive(Debug, Clone)]
pub struct FramePushed {
    /// Where the frame came from.
    pub source: Endpoint,
    /// Where the frame is going.
    pub destination: Endpoint,
    /// Unique identifier of the frame being transferred.
    pub frame_id: u64,
    /// The frame's type. Match on this rather than on `frame_name`.
    pub frame_type: FrameType,
    /// The frame's display name. Extension frames report their own name here.
    pub frame_name: &'static str,
    /// The direction of the transfer (downstream or upstream).
    pub direction: FrameDirection,
    /// Nanoseconds since the pipeline was created.
    pub timestamp: u64,
    /// The kind (category) of the frame: System, Data, or Control.
    pub frame_kind: FrameKind,
}

/// Base trait for pipeline observers that monitor frame flow without modifying it.
///
/// Observers can view all frames that flow through the pipeline without needing
/// to inject processors into the pipeline structure. This enables non-intrusive
/// monitoring capabilities such as:
///
/// - Frame logging and debugging
/// - Performance analysis and metrics collection
/// - Analytics and telemetry
/// - Testing and verification
///
/// Register observers using `ChannelPipeline::with_options`.
///
/// Methods have default no-op implementations, so observers only need to
/// implement the callbacks they care about.
#[async_trait]
pub trait Observer: Send + Sync {
    /// Supply the conversation context for automatic service tracing.
    /// The pipeline uses the first observer that supplies a context.
    fn tracing_context(&self) -> Option<super::TracingContext> {
        None
    }

    /// Called when a frame is being processed by a processor.
    ///
    /// This method is invoked before a processor handles the frame. Implement
    /// this to define specific behavior (e.g., logging, monitoring, debugging)
    /// when a frame enters a processor.
    ///
    /// # Arguments
    ///
    /// * `data` - Event data containing details about the frame processing,
    ///   including the processor identity, frame identity, direction, and timestamp.
    async fn on_process_frame(&self, _data: &FrameProcessed) {}

    /// Report the duration of a processor's successful setup.
    async fn on_processor_setup(&self, _data: &crate::pipeline::ProcessorSetup) {}

    /// Report the completed pipeline setup and its component timings.
    async fn on_pipeline_setup(&self, _data: &crate::pipeline::PipelineSetup) {}

    /// Called when a frame is pushed from one processor to another.
    ///
    /// This method is invoked when a frame transfer occurs between two
    /// processors in the pipeline. Implement this to define specific behavior
    /// (e.g., logging, monitoring, debugging) when a frame moves through
    /// the pipeline.
    ///
    /// # Arguments
    ///
    /// * `data` - Event data containing details about the frame transfer,
    ///   including source and destination processors, frame identity, direction,
    ///   timestamp, and the frame kind.
    async fn on_push_frame(&self, _data: &FramePushed) {}

    /// Report a typed speech, error, metrics or tool event on its first observed transfer.
    async fn on_signal(&self, _transfer: &FramePushed, _signal: &FrameSignal) {}

    /// Release observer resources when observation ends. This callback must return promptly.
    fn on_pipeline_shutdown(&self) {}
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};

    /// A test observer that counts how many times each callback is invoked.
    struct CountingObserver {
        process_count: AtomicU64,
        push_count: AtomicU64,
    }

    impl CountingObserver {
        fn new() -> Self {
            Self {
                process_count: AtomicU64::new(0),
                push_count: AtomicU64::new(0),
            }
        }
    }

    #[async_trait]
    impl Observer for CountingObserver {
        async fn on_process_frame(&self, _data: &FrameProcessed) {
            self.process_count.fetch_add(1, Ordering::SeqCst);
        }

        async fn on_push_frame(&self, _data: &FramePushed) {
            self.push_count.fetch_add(1, Ordering::SeqCst);
        }
    }

    /// A no-op observer that relies on the default trait implementations.
    struct NoOpObserver;

    #[async_trait]
    impl Observer for NoOpObserver {}

    #[tokio::test]
    async fn test_counting_observer() {
        let observer = CountingObserver::new();

        let data = FrameProcessed {
            processor_id: 1,
            processor_name: "test_processor".into(),
            frame_id: 100,
            frame_type: FrameType::Text,
            frame_name: "TextFrame",
            direction: FrameDirection::Downstream,
            timestamp: 1234567890,
        };

        observer.on_process_frame(&data).await;
        observer.on_process_frame(&data).await;
        assert_eq!(observer.process_count.load(Ordering::SeqCst), 2);
        assert_eq!(observer.push_count.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn test_noop_observer() {
        let observer = NoOpObserver;

        let data = FrameProcessed {
            processor_id: 1,
            processor_name: "test_processor".into(),
            frame_id: 100,
            frame_type: FrameType::Text,
            frame_name: "TextFrame",
            direction: FrameDirection::Downstream,
            timestamp: 0,
        };

        // Should not panic - default implementations are no-ops.
        observer.on_process_frame(&data).await;
    }

    #[test]
    fn test_observer_is_object_safe() {
        // Verify that Observer can be used as a trait object.
        fn _accept_observer(_obs: &dyn Observer) {}
    }

    #[test]
    fn test_frame_processed_clone() {
        let data = FrameProcessed {
            processor_id: 1,
            processor_name: "proc".into(),
            frame_id: 42,
            frame_type: FrameType::OutputAudioRaw,
            frame_name: "OutputAudioRawFrame",
            direction: FrameDirection::Upstream,
            timestamp: 999,
        };
        let cloned = data.clone();
        assert_eq!(cloned.processor_id, 1);
        assert_eq!(cloned.frame_type, FrameType::OutputAudioRaw);
    }

    #[test]
    fn test_frame_pushed_clone() {
        let data = FramePushed {
            source: Endpoint::Processor {
                id: 1,
                name: "src".into(),
            },
            destination: Endpoint::PipelineSink,
            frame_id: 42,
            frame_type: FrameType::Text,
            frame_name: "TextFrame",
            direction: FrameDirection::Downstream,
            timestamp: 999,
            frame_kind: FrameKind::Data,
        };
        let cloned = data.clone();
        assert_eq!(cloned.source.processor_id(), Some(1));
        assert_eq!(cloned.source.name(), "src");
        assert!(cloned.destination.is_sink());
        assert_eq!(cloned.destination.processor_id(), None);
        assert_eq!(cloned.frame_kind, FrameKind::Data);
    }
}
