// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! Typed RTVI protocol messages. JSON appears only where a message crosses
//! the transport boundary.

use std::borrow::Cow;
use std::sync::atomic::{AtomicU8, Ordering};

use serde::de::{value::Error as ValueError, IgnoredAny, IntoDeserializer};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use super::error::RtviError;
use super::file::SendFile;
use super::ui::{CancelData, EventData, RtviUiCommand, RtviUiJobGroup, SnapshotData, UiRequest};
use super::BotCapabilities;
use crate::frames::{
    InputAudioRawFrame, KeypadEntry, OutputTransportMessageUrgentFrame, RtviFlowNode,
};
use crate::metrics::MetricRecord;
use crate::utils::helpers::decode_base64;

/// Marks a transport message as RTVI.
pub(super) const LABEL: &str = "rtvi-ai";
/// The newest protocol version this server speaks.
pub(super) const VERSION: &str = "2.4.0";

/// The feature level negotiated with a client, oldest first.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
#[repr(u8)]
pub(super) enum ProtocolLevel {
    V1,
    /// RTVI 2.0 and 2.1.
    V2_0,
    V2_2,
    V2_3,
    /// RTVI 2.4 and every later 2.x release.
    V2_4,
}

impl ProtocolLevel {
    /// Assumed until a client announces a version this server can speak.
    pub(super) const DEFAULT: Self = Self::V2_3;

    /// The level for a client's `major.minor.patch`, if this server can speak it.
    pub(super) fn negotiate(advertised: &str) -> Option<Self> {
        let mut parts = advertised.split('.').map(str::parse::<u32>);
        let version = [
            parts.next()?.ok()?,
            parts.next()?.ok()?,
            parts.next()?.ok()?,
        ];
        if parts.next().is_some() {
            return None;
        }
        match version {
            [1, _, _] => Some(Self::V1),
            [2, 0 | 1, _] => Some(Self::V2_0),
            [2, 2, _] => Some(Self::V2_2),
            [2, 3, _] => Some(Self::V2_3),
            [2, _, _] => Some(Self::V2_4),
            _ => None,
        }
    }

    /// Whether clients at this level know an aggregated text type.
    pub(super) fn supports_text_type(self, text_type: &str) -> bool {
        match text_type {
            "backchannel" => self >= Self::V2_2,
            "expression_sound" | "expression_pause" => self >= Self::V2_3,
            _ => true,
        }
    }

    fn from_repr(level: u8) -> Self {
        match level {
            0 => Self::V1,
            1 => Self::V2_0,
            2 => Self::V2_2,
            3 => Self::V2_3,
            _ => Self::V2_4,
        }
    }
}

/// A [`ProtocolLevel`] shared between a session's reader and writer.
pub(super) struct AtomicProtocolLevel(AtomicU8);

impl AtomicProtocolLevel {
    pub(super) fn new(level: ProtocolLevel) -> Self {
        Self(AtomicU8::new(level as u8))
    }

    pub(super) fn load(&self) -> ProtocolLevel {
        ProtocolLevel::from_repr(self.0.load(Ordering::Acquire))
    }

    pub(super) fn store(&self, level: ProtocolLevel) {
        self.0.store(level as u8, Ordering::Release);
    }
}

/// Whether a transport message is addressed to the RTVI layer.
pub(super) fn carries_label(message: &Value) -> bool {
    message.get("label").and_then(Value::as_str) == Some(LABEL)
}

/// The routing fields of a client envelope. The payload stays in the
/// transport message until its type is known.
#[derive(Deserialize)]
pub(super) struct ClientEnvelope<'a> {
    pub id: &'a str,
    #[serde(rename = "type")]
    pub kind: &'a str,
}

/// The request types a client may send.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub(super) enum ClientMessageType {
    ClientReady,
    DisconnectBot,
    SendText,
    SendFile,
    RawAudio,
    RawAudioBatch,
    Dtmf,
    LlmFunctionCallResult,
    ClientMessage,
    UiEvent,
    UiSnapshot,
    UiCancelJobGroup,
}

impl ClientMessageType {
    pub(super) fn parse(kind: &str) -> Option<Self> {
        Self::deserialize(IntoDeserializer::<ValueError>::into_deserializer(kind)).ok()
    }
}

/// A client request with its payload decoded.
pub(super) enum ClientMessage<'a> {
    ClientReady(ClientReady<'a>),
    DisconnectBot,
    SendText(SendText),
    SendFile(SendFile<'a>),
    /// The PCM frames of a `raw-audio` or `raw-audio-batch` request.
    RawAudio(Vec<InputAudioRawFrame>),
    Dtmf(Vec<KeypadEntry>),
    LlmFunctionCallResult(FunctionCallResult),
    /// An application request. Its payload stays in the envelope for the
    /// application's processors.
    Application,
    Ui(UiRequest),
}

impl<'a> ClientMessage<'a> {
    pub(super) fn decode(kind: ClientMessageType, data: &'a Value) -> Result<Self, RtviError> {
        use ClientMessageType as Kind;
        Ok(match kind {
            // A client without a usable version is answered as incompatible.
            Kind::ClientReady => Self::ClientReady(object(data).unwrap_or_default()),
            Kind::DisconnectBot => Self::DisconnectBot,
            Kind::SendText => Self::SendText(SendText::deserialize(data)?),
            Kind::SendFile => Self::SendFile(SendFile::deserialize(data)?),
            Kind::RawAudio => Self::RawAudio(RawAudio::deserialize(data)?.single()?),
            Kind::RawAudioBatch => Self::RawAudio(RawAudio::deserialize(data)?.batch()?),
            Kind::Dtmf => Self::Dtmf(Dtmf::decode(data)?),
            Kind::LlmFunctionCallResult => Self::LlmFunctionCallResult(
                object(data).ok_or(RtviError::InvalidFunctionCallResult)?,
            ),
            Kind::ClientMessage => {
                object::<AppRequest>(data).ok_or(RtviError::MissingClientMessageType)?;
                Self::Application
            }
            Kind::UiEvent => Self::Ui(UiRequest::Event(EventData::deserialize(data)?)),
            Kind::UiSnapshot => Self::Ui(UiRequest::Snapshot(SnapshotData::deserialize(data)?)),
            Kind::UiCancelJobGroup => {
                Self::Ui(UiRequest::CancelJobGroup(CancelData::deserialize(data)?))
            }
        })
    }
}

/// Decode a payload that is rejected with a fixed reason instead of serde's.
/// Only JSON objects qualify: a derived struct on its own would also accept
/// a positional array.
pub(super) fn object<'a, T: Deserialize<'a>>(data: &'a Value) -> Option<T> {
    data.is_object()
        .then(|| T::deserialize(data).ok())
        .flatten()
}

/// A string borrowed from the transport message.
#[derive(Debug, Deserialize)]
pub(super) struct WireStr<'a>(#[serde(borrow)] pub Cow<'a, str>);

#[derive(Debug, Default, Deserialize)]
pub(super) struct ClientReady<'a> {
    #[serde(borrow, default)]
    pub version: Option<&'a str>,
}

#[derive(Debug, Deserialize)]
pub(super) struct SendText {
    pub content: String,
    pub options: Option<TextOptions>,
}

/// How the bot should respond to text or a file from the client.
#[derive(Debug, Clone, Copy, Deserialize)]
pub(super) struct TextOptions {
    #[serde(default = "enabled")]
    pub run_immediately: bool,
    #[serde(default = "enabled")]
    pub audio_response: bool,
}

impl Default for TextOptions {
    fn default() -> Self {
        Self {
            run_immediately: true,
            audio_response: true,
        }
    }
}

fn enabled() -> bool {
    true
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawAudio<'a> {
    sample_rate: u32,
    num_channels: u32,
    #[serde(borrow, default)]
    base64_audio: Option<WireStr<'a>>,
    #[serde(borrow, default)]
    base64_audio_batch: Option<Vec<WireStr<'a>>>,
}

impl RawAudio<'_> {
    fn single(mut self) -> Result<Vec<InputAudioRawFrame>, RtviError> {
        let stride = self.stride()?;
        let chunk = self.base64_audio.take().ok_or(RtviError::MissingAudio)?;
        Ok(vec![self.frame(&chunk, stride)?])
    }

    fn batch(mut self) -> Result<Vec<InputAudioRawFrame>, RtviError> {
        let stride = self.stride()?;
        let chunks = self
            .base64_audio_batch
            .take()
            .ok_or(RtviError::MissingAudioBatch)?;
        chunks
            .iter()
            .map(|chunk| self.frame(chunk, stride))
            .collect()
    }

    /// Bytes per PCM16 sample frame, after validating the stream format.
    fn stride(&self) -> Result<usize, RtviError> {
        let stride = self
            .num_channels
            .checked_mul(2)
            .and_then(|stride| usize::try_from(stride).ok())
            .filter(|&stride| stride > 0)
            .ok_or(RtviError::InvalidChannelCount)?;
        if self.sample_rate == 0 {
            return Err(RtviError::InvalidSampleRate);
        }
        Ok(stride)
    }

    fn frame(&self, chunk: &WireStr<'_>, stride: usize) -> Result<InputAudioRawFrame, RtviError> {
        let pcm = decode_base64(&chunk.0).ok_or(RtviError::InvalidAudioEncoding)?;
        if !pcm.len().is_multiple_of(stride) {
            return Err(RtviError::MisalignedAudio);
        }
        Ok(InputAudioRawFrame::new(
            pcm,
            self.sample_rate,
            self.num_channels,
        ))
    }
}

#[derive(Deserialize)]
struct Dtmf {
    buttons: Vec<DtmfButton>,
}

/// Anything that is not a string is reported as an invalid button rather
/// than as a missing list.
#[derive(Deserialize)]
#[serde(untagged)]
enum DtmfButton {
    Symbol(String),
    Other(IgnoredAny),
}

impl Dtmf {
    fn decode(data: &Value) -> Result<Vec<KeypadEntry>, RtviError> {
        let Self { buttons } = object(data).ok_or(RtviError::MissingDtmfButtons)?;
        if buttons.is_empty() {
            return Err(RtviError::MissingDtmfButtons);
        }
        buttons
            .into_iter()
            .map(|button| match button {
                DtmfButton::Symbol(symbol) => symbol.parse().ok(),
                DtmfButton::Other(_) => None,
            })
            .collect::<Option<_>>()
            .ok_or(RtviError::InvalidDtmfButton)
    }
}

/// A function result computed by the client. Arguments and results are
/// defined by the application's tools.
#[derive(Debug, Deserialize)]
pub(super) struct FunctionCallResult {
    pub function_name: String,
    pub tool_call_id: String,
    pub arguments: Map<String, Value>,
    pub result: FunctionResult,
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
pub(super) enum FunctionResult {
    Object(Map<String, Value>),
    Text(String),
}

impl From<FunctionResult> for Value {
    fn from(result: FunctionResult) -> Self {
        match result {
            FunctionResult::Object(object) => Self::Object(object),
            FunctionResult::Text(text) => Self::String(text),
        }
    }
}

/// The application-defined type of a `client-message` request.
#[derive(Deserialize)]
pub(super) struct AppRequest<'a> {
    pub t: &'a str,
}

/// A message for the client. Variant and field names are the wire format.
#[derive(Debug, Serialize)]
#[serde(tag = "type", content = "data", rename_all = "kebab-case")]
pub(in crate::session) enum ServerMessage<'a> {
    BotReady {
        #[serde(skip)]
        id: &'a str,
        version: &'a str,
        capabilities: BotCapabilities,
        about: About,
    },
    ErrorResponse {
        #[serde(skip)]
        id: &'a str,
        error: &'a str,
    },
    ServerResponse {
        #[serde(skip)]
        id: &'a str,
        t: &'a str,
        d: &'a Value,
    },
    Error {
        error: &'a str,
        fatal: bool,
    },
    BotLlmStarted,
    BotLlmStopped,
    BotTtsStarted,
    BotTtsStopped,
    BotStartedSpeaking,
    BotStoppedSpeaking,
    BotInterrupted,
    UserStartedSpeaking,
    UserStoppedSpeaking,
    UserMuteStarted,
    UserMuteStopped,
    BotLlmText {
        text: &'a str,
    },
    LlmRawText {
        text: &'a str,
    },
    BotLlmMarker {
        text: &'a str,
        raw: &'a str,
        markers: &'a [String],
        #[serde(skip_serializing_if = "Option::is_none")]
        kind: Option<&'a str>,
    },
    UserInput(UserInput<'a>),
    SttRawText(Transcript<'a>),
    UserTranscription(Transcript<'a>),
    BotOutput(BotOutput<'a>),
    LlmFunctionCallStarted {},
    LlmFunctionCallInProgress {
        tool_call_id: &'a str,
    },
    LlmFunctionCallStopped {
        tool_call_id: &'a str,
        cancelled: bool,
    },
    Metrics(Metrics<'a>),
    FlowNodeEntered(&'a RtviFlowNode),
    BotAudioLevel {
        value: f64,
    },
    UserAudioLevel {
        value: f64,
    },
    UiCommand(&'a RtviUiCommand),
    UiJobGroup(&'a RtviUiJobGroup),
}

impl ServerMessage<'_> {
    /// The client request this message answers.
    fn id(&self) -> Option<&str> {
        match self {
            Self::BotReady { id, .. }
            | Self::ErrorResponse { id, .. }
            | Self::ServerResponse { id, .. } => Some(id),
            _ => None,
        }
    }

    /// Encode the wire envelope: the label, the answered request's id, the
    /// message type and its payload.
    pub(in crate::session) fn to_value(&self) -> Value {
        #[derive(Serialize)]
        struct Envelope<'a> {
            label: &'static str,
            #[serde(skip_serializing_if = "Option::is_none")]
            id: Option<&'a str>,
            #[serde(flatten)]
            message: &'a ServerMessage<'a>,
        }
        serde_json::to_value(Envelope {
            label: LABEL,
            id: self.id(),
            message: self,
        })
        .expect("RTVI payloads hold only strings, numbers, booleans and JSON values")
    }

    pub(super) fn into_frame(self) -> OutputTransportMessageUrgentFrame {
        OutputTransportMessageUrgentFrame::new(self.to_value())
    }
}

/// Whether a transport message is this server's handshake reply. Transport
/// frames carry JSON, so the session recognises the reply it queued earlier
/// by its envelope.
pub(super) fn is_bot_ready(message: &Value) -> bool {
    #[derive(Deserialize)]
    struct ServerEnvelope<'a> {
        #[serde(borrow)]
        label: Cow<'a, str>,
        #[serde(rename = "type")]
        kind: ServerMessageType,
    }
    #[derive(Deserialize)]
    #[serde(rename_all = "kebab-case")]
    enum ServerMessageType {
        BotReady,
        #[serde(other)]
        Other,
    }
    matches!(
        ServerEnvelope::deserialize(message),
        Ok(ServerEnvelope { label, kind: ServerMessageType::BotReady }) if label == LABEL
    )
}

/// The server implementation reported in the handshake.
#[derive(Debug, Serialize)]
pub(in crate::session) struct About {
    library: &'static str,
    library_version: &'static str,
}

impl Default for About {
    fn default() -> Self {
        Self {
            library: "pipecat-rust",
            library_version: env!("CARGO_PKG_VERSION"),
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
pub(in crate::session) enum UserInputType {
    Transcription,
    Backchannel,
    Chat,
}

/// Anything the user contributed to the conversation, spoken or typed.
#[derive(Debug, Serialize)]
pub(in crate::session) struct UserInput<'a> {
    pub text: &'a str,
    pub input_type: UserInputType,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub user_id: Option<&'a str>,
    pub timestamp: &'a str,
    #[serde(rename = "final")]
    pub is_final: bool,
    /// The `send-text` request a chat message arrived in.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub msg_id: Option<&'a str>,
}

#[derive(Debug, Clone, Copy, Serialize)]
pub(in crate::session) struct Transcript<'a> {
    pub text: &'a str,
    pub user_id: &'a str,
    pub timestamp: &'a str,
    #[serde(rename = "final")]
    pub is_final: bool,
}

#[derive(Debug, Clone, Copy, Serialize)]
#[serde(rename_all = "kebab-case")]
pub(in crate::session) enum SpokenStatus {
    New,
    InProgress,
    Completed,
}

#[derive(Debug, Serialize)]
pub(in crate::session) struct SpokenProgress<'a> {
    accumulated_text: &'a str,
    remaining_text: &'a str,
}

/// A segment of bot text and how much of it has been spoken.
#[derive(Debug, Serialize)]
pub(in crate::session) struct BotOutput<'a> {
    text: &'a str,
    output_type: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    text_type: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    aggregated_by: Option<&'a str>,
    segment_id: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    spoken: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    spoken_status: Option<SpokenStatus>,
    #[serde(skip_serializing_if = "Option::is_none")]
    will_be_spoken: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    spoken_progress: Option<SpokenProgress<'a>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    delivery: Option<&'a [String]>,
}

impl<'a> BotOutput<'a> {
    /// A new segment as RTVI 1.x clients expect it.
    pub(super) fn legacy(text: &'a str, text_type: &'a str, segment_id: u64) -> Self {
        Self {
            text,
            output_type: text_type,
            text_type: Some(text_type),
            aggregated_by: Some(text_type),
            segment_id,
            spoken: Some(false),
            spoken_status: None,
            will_be_spoken: None,
            spoken_progress: None,
            delivery: None,
        }
    }

    /// A new segment, with its spoken progress when it will be synthesized.
    pub(super) fn segment(
        text: &'a str,
        text_type: &'a str,
        segment_id: u64,
        will_be_spoken: bool,
    ) -> Self {
        Self {
            spoken: None,
            spoken_status: Some(SpokenStatus::New),
            will_be_spoken: Some(will_be_spoken),
            spoken_progress: will_be_spoken.then_some(SpokenProgress {
                accumulated_text: "",
                remaining_text: text,
            }),
            ..Self::legacy(text, text_type, segment_id)
        }
    }

    /// Playback progress within a segment reported earlier.
    pub(super) fn progress(
        text: &'a str,
        text_type: &'a str,
        segment_id: u64,
        accumulated_text: &'a str,
        remaining_text: &'a str,
        delivery: Option<&'a [String]>,
    ) -> Self {
        Self {
            text,
            output_type: text_type,
            text_type: None,
            aggregated_by: None,
            segment_id,
            spoken: None,
            spoken_status: Some(if remaining_text.is_empty() {
                SpokenStatus::Completed
            } else {
                SpokenStatus::InProgress
            }),
            will_be_spoken: Some(true),
            spoken_progress: Some(SpokenProgress {
                accumulated_text,
                remaining_text,
            }),
            delivery,
        }
    }
}

/// Service measurements grouped the way RTVI clients chart them.
#[derive(Debug, Default, Serialize)]
pub(in crate::session) struct Metrics<'a> {
    #[serde(skip_serializing_if = "Vec::is_empty")]
    ttfb: Vec<Timing<'a>>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    processing: Vec<Timing<'a>>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    tokens: Vec<TokenUsage>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    characters: Vec<Characters<'a>>,
}

#[derive(Debug, Serialize)]
struct Timing<'a> {
    processor: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    model: Option<&'a str>,
    /// Seconds. A measurement JSON cannot represent is left out.
    #[serde(skip_serializing_if = "Option::is_none")]
    value: Option<f64>,
}

impl<'a> Timing<'a> {
    fn new(processor: &'a str, model: Option<&'a str>, seconds: f64) -> Self {
        Self {
            processor,
            model,
            value: Some(seconds).filter(|seconds| seconds.is_finite()),
        }
    }
}

#[derive(Debug, Serialize)]
struct TokenUsage {
    prompt_tokens: u64,
    completion_tokens: u64,
    total_tokens: u64,
    cache_read_input_tokens: u64,
    cache_creation_input_tokens: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    reasoning_tokens: Option<u64>,
}

#[derive(Debug, Serialize)]
struct Characters<'a> {
    processor: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    model: Option<&'a str>,
    value: u64,
}

impl<'a> Metrics<'a> {
    pub(super) fn from_records(records: &'a [MetricRecord]) -> Self {
        let mut metrics = Self::default();
        for record in records {
            match record {
                MetricRecord::Ttfb(m) => {
                    metrics
                        .ttfb
                        .push(Timing::new(&m.processor, m.model.as_deref(), m.value));
                }
                MetricRecord::Processing(m) => {
                    metrics
                        .processing
                        .push(Timing::new(&m.processor, m.model.as_deref(), m.value));
                }
                MetricRecord::LlmUsage(m) => metrics.tokens.push(TokenUsage {
                    prompt_tokens: m.value.prompt_tokens,
                    completion_tokens: m.value.completion_tokens,
                    total_tokens: m.value.total_tokens,
                    cache_read_input_tokens: m.value.cache_read_input_tokens,
                    cache_creation_input_tokens: m.value.cache_creation_input_tokens,
                    reasoning_tokens: m.value.reasoning_tokens,
                }),
                MetricRecord::TtsUsage(m) => metrics.characters.push(Characters {
                    processor: &m.processor,
                    model: m.model.as_deref(),
                    value: m.value,
                }),
                MetricRecord::Turn(_) | MetricRecord::TextAggregation(_) => {}
            }
        }
        metrics
    }
}
