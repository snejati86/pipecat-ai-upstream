// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! RTVI messages carried inside a Pipecat WebSocket session.

mod audio_level;
mod error;
mod file;
#[cfg(test)]
mod golden_tests;
mod messages;
#[cfg(test)]
mod tests;
mod ui;
use audio_level::AudioLevelReporter;
pub use audio_level::RtviAudioLevelOptions;
use error::RtviError;
pub(super) use messages::ServerMessage;
use messages::{
    AppRequest, AtomicProtocolLevel, BotOutput, ClientEnvelope, ClientMessage, ClientMessageType,
    ClientReady, Metrics, ProtocolLevel, SendText, TextOptions, Transcript, UserInput,
    UserInputType, VERSION,
};
pub use ui::{RtviUiCommand, RtviUiJobGroup, RtviUiJobStatus};

use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::time::Instant;

use crate::frames::{
    AudioRawData, EndFrame, Frame, FrameEnum, FunctionCallResultFrame, InputDTMFFrame,
    InputTransportMessageFrame, InterruptionFrame, LLMConfigureOutputFrame, LLMMessagesAppendFrame,
    OutputTransportMessageUrgentFrame,
};
use crate::pipeline::ChannelPipeline;
use crate::utils::helpers::now_iso8601;

/// Metadata key containing the original send-file request ID on a typed attachment.
pub const RTVI_FILE_REQUEST_ID: &str = "rtvi_request_id";

/// Media available in this session, as advertised in the bot-ready handshake.
/// Leave a field unset when application processors determine its availability.
#[derive(Debug, Clone, Default, Serialize)]
pub struct BotCapabilities {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub audio_in: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub audio_out: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub video_in: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub video_out: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub screen_in: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub metrics: Option<bool>,
}

/// Options for a native RTVI session. Raw text events are opt-in.
#[derive(Debug, Clone)]
pub struct RtviOptions {
    pub capabilities: BotCapabilities,
    pub stt_raw_text: bool,
    pub llm_raw_text: bool,
    pub bot_llm_marker: bool,
}

impl Default for RtviOptions {
    fn default() -> Self {
        Self {
            capabilities: BotCapabilities {
                audio_in: Some(true), // raw-audio is supported independently of the codec
                ..Default::default()
            },
            stt_raw_text: false,
            llm_raw_text: false,
            bot_llm_marker: false,
        }
    }
}

/// Adjusts the advertised media each time a handshake reply is built.
#[derive(Clone)]
struct CapabilityHook(Arc<dyn Fn(&mut BotCapabilities) + Send + Sync>);

impl fmt::Debug for CapabilityHook {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("CapabilityHook")
    }
}

/// Extended session options. Existing RTVI option literals continue to work.
#[derive(Debug, Clone, Default)]
pub struct RtviSessionOptions {
    pub(super) protocol: RtviOptions,
    raw_file_envelopes: bool,
    raw_ui_envelopes: bool,
    audio_levels: RtviAudioLevelOptions,
    capability_hook: Option<CapabilityHook>,
}

impl From<RtviOptions> for RtviSessionOptions {
    fn from(protocol: RtviOptions) -> Self {
        Self {
            protocol,
            raw_file_envelopes: false,
            raw_ui_envelopes: false,
            audio_levels: RtviAudioLevelOptions::default(),
            capability_hook: None,
        }
    }
}

impl RtviOptions {
    /// Forward the original send-file envelope to application processors.
    pub fn with_raw_file_envelopes(self) -> RtviSessionOptions {
        RtviSessionOptions::from(self).with_raw_file_envelopes()
    }

    /// Forward the original client UI envelopes to application processors.
    pub fn with_raw_ui_envelopes(self) -> RtviSessionOptions {
        RtviSessionOptions::from(self).with_raw_ui_envelopes()
    }
}

impl RtviSessionOptions {
    /// Forward the original send-file envelope to application processors.
    pub fn with_raw_file_envelopes(mut self) -> Self {
        self.raw_file_envelopes = true;
        self
    }

    /// Forward the original UI event, snapshot, and cancellation envelopes.
    pub fn with_raw_ui_envelopes(mut self) -> Self {
        self.raw_ui_envelopes = true;
        self
    }

    /// Enable periodic user and/or bot loudness events.
    pub fn with_audio_levels(mut self, levels: RtviAudioLevelOptions) -> Self {
        self.audio_levels = levels;
        self
    }

    /// Adjust the configured capabilities each time a client handshakes, for
    /// transports whose media can change between handshakes.
    pub fn with_capability_hook(
        mut self,
        hook: impl Fn(&mut BotCapabilities) + Send + Sync + 'static,
    ) -> Self {
        self.capability_hook = Some(CapabilityHook(Arc::new(hook)));
        self
    }
}

/// Application-defined request carried by an RTVI `client-message` envelope.
#[derive(Debug, Clone, PartialEq)]
pub struct RtviClientMessage<'a> {
    pub id: &'a str,
    pub kind: &'a str,
    pub data: Option<&'a Value>,
}

impl<'a> RtviClientMessage<'a> {
    /// Inspect an input transport frame in an application processor.
    pub fn from_message(message: &'a Value) -> Option<Self> {
        if !messages::carries_label(message) {
            return None;
        }
        let envelope = ClientEnvelope::deserialize(message).ok()?;
        if ClientMessageType::parse(envelope.kind) != Some(ClientMessageType::ClientMessage) {
            return None;
        }
        let data = message.get("data")?;
        let AppRequest { t } = messages::object(data)?;
        Some(Self {
            id: envelope.id,
            kind: t,
            // The payload is defined by the application.
            data: data.get("d"),
        })
    }

    /// Send an application response correlated with this request.
    pub fn respond(&self, data: Value) -> OutputTransportMessageUrgentFrame {
        ServerMessage::ServerResponse {
            id: self.id,
            t: self.kind,
            d: &data,
        }
        .into_frame()
    }
}

pub(super) struct Rtvi {
    options: RtviOptions,
    raw_file_envelopes: bool,
    raw_ui_envelopes: bool,
    capability_hook: Option<CapabilityHook>,
    user_audio_level: Option<Mutex<AudioLevelReporter>>,
    bot_audio_level: Option<Mutex<AudioLevelReporter>>,
    level: AtomicProtocolLevel,
    skip_tts: AtomicBool,
    speaking: AtomicBool,
    ready: AtomicBool,
    allow_interruptions: bool,
}

/// What becomes of a client envelope after the session has handled it.
enum Handled {
    /// The session acted on the request.
    Consumed,
    /// A typed frame takes the envelope's place in the pipeline.
    Replaced(Box<FrameEnum>),
    /// Application processors receive the envelope with its request ID intact.
    Forwarded,
}

impl Handled {
    fn replaced(frame: impl Into<FrameEnum>) -> Self {
        Self::Replaced(Box::new(frame.into()))
    }
}

impl Rtvi {
    pub(super) fn new(allow_interruptions: bool, options: impl Into<RtviSessionOptions>) -> Self {
        let options = options.into();
        let create_reporter = || Mutex::new(AudioLevelReporter::new(options.audio_levels.period));
        Self {
            options: options.protocol,
            raw_file_envelopes: options.raw_file_envelopes,
            raw_ui_envelopes: options.raw_ui_envelopes,
            capability_hook: options.capability_hook,
            user_audio_level: options.audio_levels.user.then(create_reporter),
            bot_audio_level: options.audio_levels.bot.then(create_reporter),
            level: AtomicProtocolLevel::new(ProtocolLevel::DEFAULT),
            skip_tts: AtomicBool::new(false),
            speaking: AtomicBool::new(false),
            ready: AtomicBool::new(false),
            allow_interruptions,
        }
    }

    pub(super) async fn receive(
        &self,
        pipeline: &ChannelPipeline,
        frame: FrameEnum,
    ) -> Option<FrameEnum> {
        if let FrameEnum::LLMConfigureOutput(config) = &frame {
            self.skip_tts.store(config.skip_tts, Ordering::Release);
        }
        if let FrameEnum::InputAudioRaw(audio) = &frame {
            self.report_user_audio(pipeline, &audio.audio).await;
        }
        let FrameEnum::InputTransportMessage(input) = &frame else {
            return Some(frame);
        };
        if !messages::carries_label(&input.message) {
            return Some(frame);
        }
        let envelope = match ClientEnvelope::deserialize(&input.message) {
            Ok(envelope) => envelope,
            Err(err) => {
                let error = RtviError::Envelope(err).to_string();
                let report = ServerMessage::Error {
                    error: &error,
                    fatal: false,
                };
                Self::send(pipeline, report).await;
                return None;
            }
        };
        match self.handle(pipeline, input, &envelope).await {
            Ok(Handled::Consumed) => None,
            Ok(Handled::Replaced(frame)) => Some(*frame),
            Ok(Handled::Forwarded) => Some(frame),
            Err(error) => {
                Self::reject(pipeline, envelope.id, &error).await;
                None
            }
        }
    }

    async fn handle(
        &self,
        pipeline: &ChannelPipeline,
        input: &InputTransportMessageFrame,
        envelope: &ClientEnvelope<'_>,
    ) -> Result<Handled, RtviError> {
        static NO_DATA: Value = Value::Null;
        let id = envelope.id;
        let kind = ClientMessageType::parse(envelope.kind)
            .ok_or_else(|| RtviError::UnsupportedType(envelope.kind.to_owned()))?;
        let raw_envelope = match kind {
            ClientMessageType::SendFile => self.raw_file_envelopes,
            ClientMessageType::UiEvent
            | ClientMessageType::UiSnapshot
            | ClientMessageType::UiCancelJobGroup => self.raw_ui_envelopes,
            _ => false,
        };
        if raw_envelope {
            return Ok(Handled::Forwarded);
        }
        let data = input.message.get("data").unwrap_or(&NO_DATA);
        match ClientMessage::decode(kind, data)? {
            ClientMessage::ClientReady(client) => self.handshake(pipeline, id, client).await,
            ClientMessage::DisconnectBot => return Ok(Handled::replaced(EndFrame::new())),
            ClientMessage::SendText(text) => self.send_text(pipeline, id, text).await?,
            ClientMessage::SendFile(file) => {
                let (frame, options) = file.into_frame(id)?;
                self.send_input(pipeline, frame, options, None).await?;
            }
            ClientMessage::RawAudio(frames) => {
                for frame in frames {
                    self.report_user_audio(pipeline, &frame.audio).await;
                    pipeline.send(frame.into()).await;
                }
            }
            ClientMessage::Dtmf(buttons) => {
                for button in buttons {
                    pipeline.send(InputDTMFFrame::new(button).into()).await;
                }
            }
            ClientMessage::LlmFunctionCallResult(call) => {
                return Ok(Handled::replaced(FunctionCallResultFrame::new(
                    call.function_name,
                    call.tool_call_id,
                    Value::Object(call.arguments),
                    call.result.into(),
                )));
            }
            ClientMessage::Application => return Ok(Handled::Forwarded),
            ClientMessage::Ui(request) => {
                return Ok(Handled::replaced(
                    request.into_frame(id.to_owned(), input.fields.clone()),
                ));
            }
        }
        Ok(Handled::Consumed)
    }

    async fn handshake(&self, pipeline: &ChannelPipeline, id: &str, client: ClientReady<'_>) {
        let advertised = client.version.unwrap_or_default();
        let level = match ProtocolLevel::negotiate(advertised) {
            Some(level) => level,
            None => {
                // The reference server reports the mismatch, then continues its handshake.
                Self::reject(pipeline, id, &RtviError::IncompatibleVersion).await;
                ProtocolLevel::DEFAULT
            }
        };
        self.level.store(level);
        let mut capabilities = self.options.capabilities.clone();
        if let Some(CapabilityHook(adjust)) = &self.capability_hook {
            adjust(&mut capabilities);
        }
        let reply = ServerMessage::BotReady {
            id,
            // RTVI 1.x clients expect their own version back.
            version: if level == ProtocolLevel::V1 {
                advertised
            } else {
                VERSION
            },
            capabilities,
            about: Default::default(),
        };
        Self::send(pipeline, reply).await;
    }

    pub(super) fn output_events<'a>(&self, frame: &'a FrameEnum) -> Vec<ServerMessage<'a>> {
        match frame {
            FrameEnum::Error(f) => {
                return vec![ServerMessage::Error {
                    error: &f.error,
                    fatal: f.fatal,
                }]
            }
            FrameEnum::FatalError(f) => {
                return vec![ServerMessage::Error {
                    error: &f.error,
                    fatal: true,
                }]
            }
            FrameEnum::TTSAudioRaw(f) => {
                return self
                    .audio_level(&self.bot_audio_level, &f.audio)
                    .map(|value| ServerMessage::BotAudioLevel { value })
                    .into_iter()
                    .collect();
            }
            FrameEnum::OutputTransportMessageUrgent(f)
                if !self.ready.load(Ordering::Acquire) && messages::is_bot_ready(&f.message) =>
            {
                self.ready.store(true, Ordering::Release);
            }
            _ => {}
        }
        if !self.ready.load(Ordering::Acquire) {
            return vec![];
        }
        let level = self.level.load();
        let message = match frame {
            FrameEnum::RtviFlowNodeEntered(f) if level >= ProtocolLevel::V2_4 => {
                ServerMessage::FlowNodeEntered(&f.data)
            }
            FrameEnum::LLMFullResponseStart(_) => ServerMessage::BotLlmStarted,
            FrameEnum::LLMFullResponseEnd(_) => ServerMessage::BotLlmStopped,
            FrameEnum::TTSStarted(_) => ServerMessage::BotTtsStarted,
            FrameEnum::TTSStopped(_) => ServerMessage::BotTtsStopped,
            FrameEnum::UserStartedSpeaking(_) => ServerMessage::UserStartedSpeaking,
            FrameEnum::UserStoppedSpeaking(_) => ServerMessage::UserStoppedSpeaking,
            FrameEnum::UserMuteStarted(_) => ServerMessage::UserMuteStarted,
            FrameEnum::UserMuteStopped(_) => ServerMessage::UserMuteStopped,
            FrameEnum::BotStartedSpeaking(_) => {
                return self.speaking_event(true).into_iter().collect()
            }
            FrameEnum::BotStoppedSpeaking(_) => {
                return self.speaking_event(false).into_iter().collect()
            }
            FrameEnum::Interruption(_) => ServerMessage::BotInterrupted,
            FrameEnum::LLMText(f) => {
                let mut events = vec![];
                if self.options.llm_raw_text && level >= ProtocolLevel::V2_2 {
                    events.push(ServerMessage::LlmRawText { text: &f.text });
                }
                events.push(ServerMessage::BotLlmText { text: &f.text });
                return events;
            }
            FrameEnum::LLMMarkerResponse(f) if self.options.bot_llm_marker => {
                ServerMessage::BotLlmMarker {
                    text: f.marker.as_deref().unwrap_or(""),
                    raw: &f.raw,
                    markers: &f.markers,
                    kind: f.kind.as_deref(),
                }
            }
            FrameEnum::UserBackchannel(f) => ServerMessage::UserInput(UserInput {
                text: &f.text,
                input_type: UserInputType::Backchannel,
                user_id: Some(&f.user_id),
                timestamp: &f.timestamp,
                is_final: true,
                msg_id: None,
            }),
            FrameEnum::Transcription(f) => {
                return self.transcription(level, &f.text, &f.user_id, &f.timestamp, true)
            }
            FrameEnum::InterimTranscription(f) => {
                return self.transcription(level, &f.text, &f.user_id, &f.timestamp, false)
            }
            FrameEnum::AggregatedText(f) => {
                let kind = f.text_type.as_str();
                if f.text.trim().is_empty()
                    || (level >= ProtocolLevel::V2_0 && matches!(kind, "word" | "token"))
                    || !level.supports_text_type(kind)
                {
                    return vec![];
                }
                ServerMessage::BotOutput(if level == ProtocolLevel::V1 {
                    BotOutput::legacy(&f.text, kind, f.id())
                } else {
                    BotOutput::segment(&f.text, kind, f.id(), f.will_be_spoken)
                })
            }
            FrameEnum::AggregatedTextProgress(f)
                if level >= ProtocolLevel::V2_0 && level.supports_text_type(&f.text_type) =>
            {
                ServerMessage::BotOutput(BotOutput::progress(
                    &f.text,
                    &f.text_type,
                    f.segment_id,
                    &f.accumulated_text,
                    &f.remaining_text,
                    f.delivery.as_deref(),
                ))
            }
            // The upstream default reports call lifecycle without arguments or results.
            FrameEnum::FunctionCallsStarted(f) => {
                return f
                    .function_calls
                    .iter()
                    .map(|_| ServerMessage::LlmFunctionCallStarted {})
                    .collect()
            }
            FrameEnum::FunctionCallInProgress(f) => ServerMessage::LlmFunctionCallInProgress {
                tool_call_id: &f.tool_call_id,
            },
            FrameEnum::FunctionCallCancel(f) => ServerMessage::LlmFunctionCallStopped {
                tool_call_id: &f.tool_call_id,
                cancelled: true,
            },
            FrameEnum::FunctionCallResult(f)
                if f.properties.as_ref().is_none_or(|props| props.is_final) =>
            {
                ServerMessage::LlmFunctionCallStopped {
                    tool_call_id: &f.tool_call_id,
                    cancelled: false,
                }
            }
            FrameEnum::Metrics(f) => ServerMessage::Metrics(Metrics::from_records(&f.records)),
            _ => return vec![],
        };
        vec![message]
    }

    fn audio_level(
        &self,
        reporter: &Option<Mutex<AudioLevelReporter>>,
        audio: &AudioRawData,
    ) -> Option<f64> {
        reporter.as_ref()?.lock().unwrap().update(
            audio,
            Instant::now(),
            self.ready.load(Ordering::Acquire),
        )
    }

    async fn report_user_audio(&self, pipeline: &ChannelPipeline, audio: &AudioRawData) {
        if let Some(value) = self.audio_level(&self.user_audio_level, audio) {
            Self::send(pipeline, ServerMessage::UserAudioLevel { value }).await;
        }
    }

    pub(super) fn speaking_event(&self, speaking: bool) -> Option<ServerMessage<'static>> {
        if !self.ready.load(Ordering::Acquire)
            || self.speaking.swap(speaking, Ordering::AcqRel) == speaking
        {
            return None;
        }
        Some(if speaking {
            ServerMessage::BotStartedSpeaking
        } else {
            ServerMessage::BotStoppedSpeaking
        })
    }

    fn transcription<'a>(
        &self,
        level: ProtocolLevel,
        text: &'a str,
        user_id: &'a str,
        timestamp: &'a str,
        is_final: bool,
    ) -> Vec<ServerMessage<'a>> {
        let transcript = Transcript {
            text,
            user_id,
            timestamp,
            is_final,
        };
        let mut events = vec![ServerMessage::UserInput(UserInput {
            text,
            input_type: UserInputType::Transcription,
            user_id: Some(user_id),
            timestamp,
            is_final,
            msg_id: None,
        })];
        if self.options.stt_raw_text && level >= ProtocolLevel::V2_2 {
            events.push(ServerMessage::SttRawText(transcript));
        }
        events.push(ServerMessage::UserTranscription(transcript));
        events
    }

    async fn send_text(
        &self,
        pipeline: &ChannelPipeline,
        id: &str,
        text: SendText,
    ) -> Result<(), RtviError> {
        let options = text.options.unwrap_or_default();
        let mut append =
            LLMMessagesAppendFrame::new(vec![json!({"role":"user","content":text.content})]);
        append.run_llm = Some(options.run_immediately);
        self.send_input(pipeline, append.into(), options, Some((id, &text.content)))
            .await
    }

    /// Queue client text or a file with the requested response options. A
    /// `chat` request ID and text are echoed to the client as user input.
    async fn send_input(
        &self,
        pipeline: &ChannelPipeline,
        frame: FrameEnum,
        options: TextOptions,
        chat: Option<(&str, &str)>,
    ) -> Result<(), RtviError> {
        let context_pdf =
            matches!(&frame, FrameEnum::UserFileRaw(file) if file.context_pdf().is_some());
        if options.run_immediately && self.allow_interruptions {
            pipeline.send(InterruptionFrame::new().into()).await;
            if let Err(err) = pipeline.flush_pipeline(Duration::from_secs(5)).await {
                tracing::warn!(%err, "Could not drain the interrupted RTVI turn");
            }
        }
        let previous_skip_tts = self.skip_tts.load(Ordering::Acquire);
        let requested_skip_tts = !options.audio_response;
        if requested_skip_tts != previous_skip_tts {
            pipeline
                .send(LLMConfigureOutputFrame::new(requested_skip_tts).into())
                .await;
        }
        // File input is a system frame. Earlier images, text and output settings
        // use the ordinary queue and must reach the service before this document.
        if context_pdf
            && (!options.run_immediately
                || !self.allow_interruptions
                || requested_skip_tts != previous_skip_tts)
        {
            if let Err(err) = pipeline.flush_pipeline(Duration::from_secs(5)).await {
                tracing::warn!(%err, "Could not order RTVI document after preceding input");
                if requested_skip_tts != previous_skip_tts {
                    pipeline
                        .send(LLMConfigureOutputFrame::new(previous_skip_tts).into())
                        .await;
                }
                return Err(RtviError::DocumentOrdering);
            }
        }
        pipeline.send(frame).await;
        if let Some((id, text)) = chat.filter(|_| self.ready.load(Ordering::Acquire)) {
            let timestamp = now_iso8601();
            let echo = ServerMessage::UserInput(UserInput {
                text,
                input_type: UserInputType::Chat,
                user_id: None,
                timestamp: &timestamp,
                is_final: true,
                msg_id: Some(id),
            });
            Self::send(pipeline, echo).await;
        }
        if requested_skip_tts != previous_skip_tts {
            pipeline
                .send(LLMConfigureOutputFrame::new(previous_skip_tts).into())
                .await;
        }
        if context_pdf && !options.run_immediately {
            // The model mirrors deferred documents into the assistant-side shared
            // history. A following user-side image must observe that commit.
            if let Err(err) = pipeline.flush_pipeline(Duration::from_secs(5)).await {
                tracing::warn!(%err, "Could not drain the deferred RTVI document");
            }
        }
        Ok(())
    }

    /// Tell the client why request `id` was not carried out.
    async fn reject(pipeline: &ChannelPipeline, id: &str, error: &RtviError) {
        let error = error.to_string();
        Self::send(pipeline, ServerMessage::ErrorResponse { id, error: &error }).await;
    }

    async fn send(pipeline: &ChannelPipeline, message: ServerMessage<'_>) {
        pipeline.send(message.into_frame().into()).await;
    }
}
