// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use std::time::Duration;

use serde_json::Value;

use crate::frames::FrameEnum;
use crate::metrics::MetricRecord;
use crate::utils::errors::ErrorCategory;

/// A user, bot or voice activity transition observed in the pipeline.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum SpeechEvent {
    UserStarted,
    UserStopped,
    BotStarted,
    BotStopped,
    VadStarted { confirmation_secs: f64 },
    VadStopped { confirmation_secs: f64 },
}

/// The current phase of a function call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ToolCallPhase {
    Scheduled,
    InProgress,
    Intermediate,
    Completed,
    Cancelled,
}

/// A function call's identity and phase. Result payloads use the tool's schema.
#[derive(Debug, Clone)]
pub struct ToolCallEvent {
    pub phase: ToolCallPhase,
    pub name: String,
    pub id: String,
    pub result: Option<Value>,
}

/// Typed payloads for selected frames, delivered once per observed frame identity.
#[derive(Debug, Clone)]
pub enum FrameSignal {
    /// A transport connection milestone with optional elapsed time from session entry.
    TransportConnected {
        bot: bool,
        elapsed: Option<Duration>,
    },
    Speech(SpeechEvent),
    Error {
        message: String,
        fatal: bool,
        category: ErrorCategory,
    },
    Metrics(Vec<MetricRecord>),
    ToolCalls(Vec<ToolCallEvent>),
    /// An incomplete verdict holds the turn open for more speech.
    LlmMarker {
        incomplete: bool,
    },
}

impl FrameSignal {
    pub(crate) fn from_frame(frame: &FrameEnum) -> Option<Self> {
        let signal = match frame {
            FrameEnum::BotConnected(event) => Self::TransportConnected {
                bot: true,
                elapsed: event.elapsed,
            },
            FrameEnum::ClientConnected(event) => Self::TransportConnected {
                bot: false,
                elapsed: event.elapsed,
            },
            FrameEnum::UserStartedSpeaking(_) => Self::Speech(SpeechEvent::UserStarted),
            FrameEnum::UserStoppedSpeaking(_) => Self::Speech(SpeechEvent::UserStopped),
            FrameEnum::BotStartedSpeaking(_) => Self::Speech(SpeechEvent::BotStarted),
            FrameEnum::BotStoppedSpeaking(_) => Self::Speech(SpeechEvent::BotStopped),
            FrameEnum::VADUserStartedSpeaking(event) => Self::Speech(SpeechEvent::VadStarted {
                confirmation_secs: event.start_secs,
            }),
            FrameEnum::VADUserStoppedSpeaking(event) => Self::Speech(SpeechEvent::VadStopped {
                confirmation_secs: event.stop_secs,
            }),
            FrameEnum::Error(error) => Self::Error {
                message: error.error.clone(),
                fatal: error.fatal,
                category: error.category,
            },
            FrameEnum::FatalError(error) => Self::Error {
                message: error.error.clone(),
                fatal: true,
                category: ErrorCategory::Unknown,
            },
            FrameEnum::Metrics(metrics) => Self::Metrics(metrics.records.clone()),
            FrameEnum::LLMMarker(marker) => Self::LlmMarker {
                incomplete: marker.append_to_context_immediately,
            },
            FrameEnum::FunctionCallsStarted(started) => Self::ToolCalls(
                started
                    .function_calls
                    .iter()
                    .map(|call| ToolCallEvent {
                        phase: ToolCallPhase::Scheduled,
                        name: call.function_name.clone(),
                        id: call.tool_call_id.clone(),
                        result: None,
                    })
                    .collect(),
            ),
            FrameEnum::FunctionCallInProgress(in_progress) => {
                Self::ToolCalls(vec![ToolCallEvent {
                    phase: ToolCallPhase::InProgress,
                    name: in_progress.function_name.clone(),
                    id: in_progress.tool_call_id.clone(),
                    result: None,
                }])
            }
            FrameEnum::FunctionCallResult(result) => Self::ToolCalls(vec![ToolCallEvent {
                phase: if result.properties.as_ref().is_some_and(|p| !p.is_final) {
                    ToolCallPhase::Intermediate
                } else {
                    ToolCallPhase::Completed
                },
                name: result.function_name.clone(),
                id: result.tool_call_id.clone(),
                result: Some(result.result.clone()),
            }]),
            FrameEnum::FunctionCallCancel(cancelled) => Self::ToolCalls(vec![ToolCallEvent {
                phase: ToolCallPhase::Cancelled,
                name: cancelled.function_name.clone(),
                id: cancelled.tool_call_id.clone(),
                result: None,
            }]),
            _ => return None,
        };
        Some(signal)
    }
}
