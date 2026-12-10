// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! Common re-exports for convenient use of the pipecat framework.
//!
//! ```
//! use pipecat::prelude::*;
//! ```

pub use std::sync::Arc;

pub use async_trait::async_trait;

pub use crate::frames::{
    AudioRawData, CancelFrame, EndFrame, ErrorCategory, ErrorFrame, ExtensionFrame, Frame,
    FrameEnum, FrameFields, FrameKind, FrameType, InputAudioRawFrame, InterimTranscriptionFrame,
    InterruptionFrame, LLMFullResponseEndFrame, LLMFullResponseStartFrame, LLMMessagesAppendFrame,
    LLMMessagesTransformFrame, LLMTextFrame, MetricsFrame, OutputAudioRawFrame, PipelineFlushFrame,
    StartFrame, StopFrame, TTSAudioRawFrame, TTSStartedFrame, TTSStoppedFrame, TextFrame,
    TranscriptionFrame, UserStartedSpeakingFrame, UserStoppedSpeakingFrame, VolumeFrame,
    VolumeGainFrame,
};
pub use crate::impl_processor;
pub use crate::observers::{
    Endpoint, FrameProcessed, FramePushed, FrameSignal, Observer, StartupTimingObserver,
    TracingContext, TurnTraceObserver, TurnTrackingObserver, UserBotLatencyObserver,
};
pub use crate::pipeline::{ChannelPipeline, PipelineOptions};
pub use crate::processors::aggregators::context_aggregator_pair::LLMContextAggregatorPair;
pub use crate::processors::aggregators::llm_context::LLMContext;
pub use crate::processors::aggregators::sentence::SentenceAggregator;
pub use crate::processors::audio::input_mute::UserInputMuteProcessor;
pub use crate::processors::tools::{ToolExecutor, ToolOptions};
pub use crate::processors::{FrameDirection, Processor, ProcessorContext, ProcessorWeight};
pub use crate::serializers::{
    Deserialized, FrameSerializer, SerializedFrame, SerializerError, WireData,
};
pub use crate::services::{AIService, LLMService, LlmError, ServiceError, TTSService, TtsError};
pub use crate::session::SessionParams;
pub use crate::turns::user_start::vad_strategy::VADUserTurnStartStrategy;
pub use crate::turns::user_start::wake_phrase::WakePhraseUserTurnStartStrategy;
pub use crate::utils::id::obj_id;

#[cfg(feature = "telephony")]
pub use crate::session::telephony::{TelephonyError, TelephonyMetadata, TelephonySession};

#[cfg(feature = "silero-vad")]
pub use crate::audio::vad::VADParams;
#[cfg(feature = "silero-vad")]
pub use crate::processors::audio::silero_vad::SileroVADProcessor;
#[cfg(feature = "smart-turn")]
pub use crate::processors::audio::smart_turn_processor::SmartTurnProcessor;
