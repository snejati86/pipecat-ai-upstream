// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! RTVI messages carried inside a Pipecat WebSocket session.

mod audio_level;
mod file;
#[cfg(test)]
mod golden_tests;
mod ui;
use audio_level::AudioLevelReporter;
pub use audio_level::RtviAudioLevelOptions;
pub use ui::{RtviUiCommand, RtviUiJobGroup};

use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::Mutex;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::time::Instant;

use crate::frames::{
    AudioRawData, EndFrame, Frame, FrameEnum, FunctionCallResultFrame, InputAudioRawFrame,
    InputDTMFFrame, InterruptionFrame, KeypadEntry, LLMConfigureOutputFrame,
    LLMMessagesAppendFrame, OutputTransportMessageUrgentFrame,
};
use crate::pipeline::ChannelPipeline;
use crate::utils::helpers::decode_base64;

/// Metadata key containing the original send-file request ID on a typed attachment.
pub const RTVI_FILE_REQUEST_ID: &str = "rtvi_request_id";

const LABEL: &str = "rtvi-ai";
const VERSION: &str = "2.4.0";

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

/// Options for a native RTVI session. Raw text events are opt-in, like the Python observer.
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

/// Extended session options. Existing RTVI option literals continue to work.
#[derive(Debug, Clone, Default)]
pub struct RtviSessionOptions {
    pub(super) protocol: RtviOptions,
    raw_file_envelopes: bool,
    raw_ui_envelopes: bool,
    audio_levels: RtviAudioLevelOptions,
}

impl From<RtviOptions> for RtviSessionOptions {
    fn from(protocol: RtviOptions) -> Self {
        Self {
            protocol,
            raw_file_envelopes: false,
            raw_ui_envelopes: false,
            audio_levels: RtviAudioLevelOptions::default(),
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
        if message["label"] != LABEL || message["type"] != "client-message" {
            return None;
        }
        Some(Self {
            id: message["id"].as_str()?,
            kind: message["data"]["t"].as_str()?,
            data: message["data"].get("d"),
        })
    }

    /// Send an application response correlated with this request.
    pub fn respond(&self, data: Value) -> OutputTransportMessageUrgentFrame {
        OutputTransportMessageUrgentFrame::new(json!({
            "label": LABEL, "type": "server-response", "id": self.id,
            "data": {"t": self.kind, "d": data}
        }))
    }
}

pub(super) struct Rtvi {
    options: RtviOptions,
    raw_file_envelopes: bool,
    raw_ui_envelopes: bool,
    user_audio_level: Option<Mutex<AudioLevelReporter>>,
    bot_audio_level: Option<Mutex<AudioLevelReporter>>,
    // Negotiated feature level: 1.x, 2.0/2.1, 2.2, 2.3, 2.4+.
    level: AtomicU8,
    skip_tts: AtomicBool,
    speaking: AtomicBool,
    ready: AtomicBool,
    allow_interruptions: bool,
}

#[derive(Deserialize)]
struct Message<'a> {
    id: &'a str,
    #[serde(rename = "type")]
    kind: &'a str,
    data: Option<Value>,
}

#[derive(Deserialize)]
struct SendText {
    content: String,
    options: Option<TextOptions>,
}

#[derive(Deserialize)]
struct TextOptions {
    #[serde(default = "enabled")]
    run_immediately: bool,
    #[serde(default = "enabled")]
    audio_response: bool,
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
struct RawAudio {
    sample_rate: u32,
    num_channels: u32,
    #[serde(default)]
    base64_audio: Option<String>,
    #[serde(default)]
    base64_audio_batch: Option<Vec<String>>,
}

impl Rtvi {
    pub(super) fn new(allow_interruptions: bool, options: impl Into<RtviSessionOptions>) -> Self {
        let options = options.into();
        let create_reporter = || Mutex::new(AudioLevelReporter::new(options.audio_levels.period));
        Self {
            options: options.protocol,
            raw_file_envelopes: options.raw_file_envelopes,
            raw_ui_envelopes: options.raw_ui_envelopes,
            user_audio_level: options.audio_levels.user.then(create_reporter),
            bot_audio_level: options.audio_levels.bot.then(create_reporter),
            level: AtomicU8::new(23),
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
        if input.message["label"] != LABEL {
            return Some(frame);
        }
        let message = match Message::deserialize(&input.message) {
            Ok(message) => message,
            Err(err) => {
                Self::send(pipeline, event("error", &json!({"error": format!("Invalid RTVI transport message: {err}"), "fatal":false}))).await;
                return None;
            }
        };
        let id = message.id;
        let data = message.data.unwrap_or_default();

        match message.kind {
            "client-ready" => {
                let advertised = data["version"].as_str().unwrap_or("");
                let (version, level) = match parse_version(advertised) {
                    Some([1, _, _]) => (advertised, 10),
                    Some([2, 0 | 1, _]) => (VERSION, 20),
                    Some([2, 2, _]) => (VERSION, 22),
                    Some([2, 3, _]) => (VERSION, 23),
                    Some([2, _, _]) => (VERSION, 24),
                    _ => {
                        // The reference server reports the mismatch, then continues its handshake.
                        Self::error(
                            pipeline,
                            id,
                            "Missing or incompatible RTVI protocol version",
                        )
                        .await;
                        (VERSION, 23)
                    }
                };
                self.level.store(level, Ordering::Release);
                Self::send(pipeline, json!({
                    "label": LABEL,
                    "type": "bot-ready",
                    "id": id,
                    "data": {
                        "version": version,
                        "capabilities": self.options.capabilities,
                        "about": {"library": "pipecat-rust", "library_version": env!("CARGO_PKG_VERSION")}
                    }
                })).await;
            }
            "disconnect-bot" => return Some(EndFrame::new().into()),
            "send-text" => match serde_json::from_value::<SendText>(data) {
                Ok(text) => self.send_text(pipeline, id, text).await,
                Err(err) => Self::error(pipeline, id, &err.to_string()).await,
            },
            "send-file" if !self.raw_file_envelopes => match file::parse(data, id) {
                Ok((frame, options)) => self.send_input(pipeline, frame, options, None).await,
                Err(error) => Self::error(pipeline, id, &error).await,
            },
            "raw-audio" | "raw-audio-batch" => match parse_audio(message.kind, data) {
                Ok(frames) => {
                    for frame in frames {
                        self.report_user_audio(pipeline, &frame.audio).await;
                        pipeline.send(frame.into()).await;
                    }
                }
                Err(err) => Self::error(pipeline, id, &err).await,
            },
            "dtmf" => match parse_buttons(&data) {
                Ok(buttons) => {
                    for button in buttons {
                        pipeline.send(InputDTMFFrame::new(button).into()).await;
                    }
                }
                Err(err) => Self::error(pipeline, id, err).await,
            },
            "llm-function-call-result" => {
                match (
                    &data["function_name"],
                    &data["tool_call_id"],
                    &data["arguments"],
                    &data["result"],
                ) {
                    (
                        Value::String(name),
                        Value::String(call_id),
                        Value::Object(args),
                        result @ (Value::Object(_) | Value::String(_)),
                    ) => {
                        return Some(
                            FunctionCallResultFrame::new(
                                name.clone(),
                                call_id.clone(),
                                Value::Object(args.clone()),
                                result.clone(),
                            )
                            .into(),
                        );
                    }
                    _ => Self::error(pipeline, id, "Invalid function call result").await,
                }
            }
            "client-message" if !data["t"].is_string() => {
                Self::error(pipeline, id, "Missing client-message type").await
            }
            kind @ ("ui-event" | "ui-snapshot" | "ui-cancel-job-group")
                if !self.raw_ui_envelopes =>
            {
                match ui::input_frame(kind, id.to_owned(), data, input.fields.clone()) {
                    Ok(frame) => return Some(frame),
                    Err(err) => Self::error(pipeline, id, &err.to_string()).await,
                }
            }
            // Applications receive these extension envelopes with their request IDs intact.
            "client-message" | "ui-event" | "ui-snapshot" | "ui-cancel-job-group" | "send-file" => {
                return Some(frame)
            }
            _ => Self::error(pipeline, id, &format!("Unsupported type {}", message.kind)).await,
        }
        None
    }

    pub(super) fn output_events(&self, frame: &FrameEnum) -> Vec<Value> {
        match frame {
            FrameEnum::Error(f) => {
                return vec![event("error", &json!({"error":f.error, "fatal":f.fatal}))]
            }
            FrameEnum::FatalError(f) => {
                return vec![event("error", &json!({"error":f.error, "fatal":true}))]
            }
            FrameEnum::TTSAudioRaw(frame) => {
                return self
                    .audio_level(&self.bot_audio_level, &frame.audio, "bot-audio-level")
                    .into_iter()
                    .collect();
            }
            _ => {}
        }
        if let FrameEnum::OutputTransportMessageUrgent(message) = frame {
            if message.message["label"] == LABEL && message.message["type"] == "bot-ready" {
                self.ready.store(true, Ordering::Release);
            }
        }
        if !self.ready.load(Ordering::Acquire) {
            return vec![];
        }
        let level = self.level.load(Ordering::Acquire);
        let simple = match frame {
            FrameEnum::RtviFlowNodeEntered(frame) if level >= 24 => {
                return vec![event("flow-node-entered", &json!(frame.data))];
            }
            FrameEnum::LLMFullResponseStart(_) => "bot-llm-started",
            FrameEnum::LLMFullResponseEnd(_) => "bot-llm-stopped",
            FrameEnum::TTSStarted(_) => "bot-tts-started",
            FrameEnum::TTSStopped(_) => "bot-tts-stopped",
            FrameEnum::UserStartedSpeaking(_) => "user-started-speaking",
            FrameEnum::UserStoppedSpeaking(_) => "user-stopped-speaking",
            FrameEnum::UserMuteStarted(_) => "user-mute-started",
            FrameEnum::UserMuteStopped(_) => "user-mute-stopped",
            FrameEnum::BotStartedSpeaking(_) => {
                return self.speaking_event(true).into_iter().collect()
            }
            FrameEnum::BotStoppedSpeaking(_) => {
                return self.speaking_event(false).into_iter().collect()
            }
            FrameEnum::Interruption(_) => "bot-interrupted",
            FrameEnum::LLMText(text) => {
                let data = json!({"text": text.text});
                let mut events = vec![];
                if self.options.llm_raw_text && level >= 22 {
                    events.push(event("llm-raw-text", &data));
                }
                events.push(event("bot-llm-text", &data));
                return events;
            }
            FrameEnum::LLMMarkerResponse(f) if self.options.bot_llm_marker => {
                let mut data = json!({"text": f.marker.as_deref().unwrap_or(""), "raw": f.raw, "markers": f.markers});
                if let Some(kind) = &f.kind {
                    data["kind"] = kind.clone().into();
                }
                return vec![event("bot-llm-marker", &data)];
            }
            FrameEnum::UserBackchannel(f) => {
                return vec![event(
                    "user-input",
                    &json!({"text": f.text, "input_type":"backchannel",
                    "user_id":f.user_id, "timestamp":f.timestamp, "final":true}),
                )];
            }
            FrameEnum::Transcription(f) => {
                return self.transcription(&f.text, &f.user_id, &f.timestamp, true)
            }
            FrameEnum::InterimTranscription(f) => {
                return self.transcription(&f.text, &f.user_id, &f.timestamp, false)
            }
            FrameEnum::AggregatedText(f) => {
                let kind = f.text_type.as_str();
                if f.text.trim().is_empty()
                    || (level >= 20 && matches!(kind, "word" | "token"))
                    || !supports_text_type(level, kind)
                {
                    return vec![];
                }
                let mut data = json!({"text": f.text, "output_type": kind, "text_type": kind, "aggregated_by":kind, "segment_id": f.id()});
                if level == 10 {
                    data["spoken"] = false.into();
                } else {
                    data["spoken_status"] = "new".into();
                    data["will_be_spoken"] = f.will_be_spoken.into();
                    if f.will_be_spoken {
                        data["spoken_progress"] =
                            json!({"accumulated_text":"", "remaining_text":f.text});
                    }
                }
                return vec![event("bot-output", &data)];
            }
            FrameEnum::AggregatedTextProgress(f)
                if level >= 20 && supports_text_type(level, &f.text_type) =>
            {
                let status = if f.remaining_text.is_empty() {
                    "completed"
                } else {
                    "in-progress"
                };
                let mut data = json!({
                    "text": f.text,
                    "output_type": f.text_type,
                    "segment_id": f.segment_id,
                    "will_be_spoken": true,
                    "spoken_status": status,
                    "spoken_progress": {
                        "accumulated_text": f.accumulated_text,
                        "remaining_text": f.remaining_text,
                    },
                });
                if let Some(delivery) = &f.delivery {
                    data["delivery"] = json!(delivery);
                }
                return vec![event("bot-output", &data)];
            }
            // The upstream default reports call lifecycle without arguments or results.
            FrameEnum::FunctionCallsStarted(f) => {
                return f
                    .function_calls
                    .iter()
                    .map(|_| event("llm-function-call-started", &json!({})))
                    .collect()
            }
            FrameEnum::FunctionCallInProgress(f) => {
                return vec![event(
                    "llm-function-call-in-progress",
                    &json!({"tool_call_id": f.tool_call_id}),
                )]
            }
            FrameEnum::FunctionCallCancel(f) => {
                return vec![event(
                    "llm-function-call-stopped",
                    &json!({"tool_call_id": f.tool_call_id, "cancelled": true}),
                )]
            }
            FrameEnum::FunctionCallResult(f)
                if f.properties.as_ref().is_none_or(|props| props.is_final) =>
            {
                return vec![event(
                    "llm-function-call-stopped",
                    &json!({"tool_call_id": f.tool_call_id, "cancelled": false}),
                )];
            }
            FrameEnum::Metrics(f) => {
                use crate::metrics::MetricRecord;
                let mut groups = std::collections::BTreeMap::<&str, Vec<Value>>::new();
                for record in &f.records {
                    let (kind, mut value) = match record {
                        MetricRecord::Ttfb(metric) => ("ttfb", json!(metric)),
                        MetricRecord::Processing(metric) => ("processing", json!(metric)),
                        MetricRecord::LlmUsage(metric) => ("tokens", json!(metric.value)),
                        MetricRecord::TtsUsage(metric) => ("characters", json!(metric)),
                        MetricRecord::Turn(_) | MetricRecord::TextAggregation(_) => continue,
                    };
                    if let Some(object) = value.as_object_mut() {
                        object.retain(|_, field| !field.is_null());
                    }
                    groups.entry(kind).or_default().push(value);
                }
                return vec![event("metrics", &json!(groups))];
            }
            _ => return vec![],
        };
        vec![json!({"label": LABEL, "type": simple})]
    }

    fn audio_level(
        &self,
        reporter: &Option<Mutex<AudioLevelReporter>>,
        audio: &AudioRawData,
        kind: &str,
    ) -> Option<Value> {
        let level = reporter.as_ref()?.lock().unwrap().update(
            audio,
            Instant::now(),
            self.ready.load(Ordering::Acquire),
        )?;
        Some(event(kind, &json!({"value": level})))
    }

    async fn report_user_audio(&self, pipeline: &ChannelPipeline, audio: &AudioRawData) {
        if let Some(message) = self.audio_level(&self.user_audio_level, audio, "user-audio-level") {
            Self::send(pipeline, message).await;
        }
    }

    pub(super) fn speaking_event(&self, speaking: bool) -> Option<Value> {
        if !self.ready.load(Ordering::Acquire)
            || self.speaking.swap(speaking, Ordering::AcqRel) == speaking
        {
            return None;
        }
        Some(json!({
            "label": LABEL, "type": if speaking { "bot-started-speaking" } else { "bot-stopped-speaking" }
        }))
    }

    fn transcription(
        &self,
        text: &str,
        user_id: &str,
        timestamp: &str,
        is_final: bool,
    ) -> Vec<Value> {
        let data = json!({"text":text, "user_id":user_id, "timestamp":timestamp, "final":is_final});
        let mut input = data.clone();
        input["input_type"] = "transcription".into();
        let mut events = vec![event("user-input", &input)];
        if self.options.stt_raw_text && self.level.load(Ordering::Acquire) >= 22 {
            events.push(event("stt-raw-text", &data));
        }
        events.push(event("user-transcription", &data));
        events
    }

    async fn send_text(&self, pipeline: &ChannelPipeline, id: &str, text: SendText) {
        let options = text.options.unwrap_or_default();
        let mut append =
            LLMMessagesAppendFrame::new(vec![json!({"role":"user","content":text.content})]);
        append.run_llm = Some(options.run_immediately);
        self.send_input(pipeline, append.into(), options, Some((id, &text.content)))
            .await;
    }

    async fn send_input(
        &self,
        pipeline: &ChannelPipeline,
        frame: FrameEnum,
        options: TextOptions,
        chat: Option<(&str, &str)>,
    ) {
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
                if let Some(id) = frame
                    .metadata()
                    .get(RTVI_FILE_REQUEST_ID)
                    .and_then(Value::as_str)
                {
                    Self::error(
                        pipeline,
                        id,
                        "Could not apply preceding input and output settings before the document",
                    )
                    .await;
                }
                return;
            }
        }
        pipeline.send(frame).await;
        if let Some((id, text)) = chat.filter(|_| self.ready.load(Ordering::Acquire)) {
            Self::send(pipeline, event("user-input", &json!({
                "text":text, "input_type":"chat", "timestamp":crate::utils::helpers::now_iso8601(),
                "final":true, "msg_id": id
            }))).await;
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
    }

    async fn error(pipeline: &ChannelPipeline, id: &str, error: &str) {
        Self::send(
            pipeline,
            json!({"label": LABEL, "type": "error-response", "id": id, "data": {"error": error}}),
        )
        .await;
    }

    async fn send(pipeline: &ChannelPipeline, data: Value) {
        pipeline
            .send(OutputTransportMessageUrgentFrame::new(data).into())
            .await;
    }
}

fn supports_text_type(level: u8, kind: &str) -> bool {
    match kind {
        "backchannel" => level >= 22,
        "expression_sound" | "expression_pause" => level >= 23,
        _ => true,
    }
}

fn event(kind: &str, data: &Value) -> Value {
    json!({"label":LABEL, "type":kind, "data":data})
}

fn parse_version(version: &str) -> Option<[u32; 3]> {
    let mut parts = version.split('.');
    let version = [
        parts.next()?.parse().ok()?,
        parts.next()?.parse().ok()?,
        parts.next()?.parse().ok()?,
    ];
    parts.next().is_none().then_some(version)
}

fn parse_buttons(data: &Value) -> Result<Vec<KeypadEntry>, &'static str> {
    let buttons = data["buttons"]
        .as_array()
        .filter(|buttons| !buttons.is_empty())
        .ok_or("dtmf requires a nonempty list of buttons")?;
    buttons
        .iter()
        .map(|button| match button.as_str() {
            Some("0") => Ok(KeypadEntry::Zero),
            Some("1") => Ok(KeypadEntry::One),
            Some("2") => Ok(KeypadEntry::Two),
            Some("3") => Ok(KeypadEntry::Three),
            Some("4") => Ok(KeypadEntry::Four),
            Some("5") => Ok(KeypadEntry::Five),
            Some("6") => Ok(KeypadEntry::Six),
            Some("7") => Ok(KeypadEntry::Seven),
            Some("8") => Ok(KeypadEntry::Eight),
            Some("9") => Ok(KeypadEntry::Nine),
            Some("#") => Ok(KeypadEntry::Pound),
            Some("*") => Ok(KeypadEntry::Star),
            _ => Err("invalid dtmf button"),
        })
        .collect()
}

fn parse_audio(kind: &str, data: Value) -> Result<Vec<InputAudioRawFrame>, String> {
    let audio: RawAudio = serde_json::from_value(data).map_err(|err| err.to_string())?;
    let channels = audio
        .num_channels
        .checked_mul(2)
        .filter(|&width| width > 0)
        .ok_or("invalid channel count")?;
    if audio.sample_rate == 0 {
        return Err("invalid sample rate".into());
    }
    let chunks = if kind == "raw-audio" {
        vec![audio.base64_audio.ok_or("missing base64Audio")?]
    } else {
        audio.base64_audio_batch.ok_or("missing base64AudioBatch")?
    };
    chunks
        .into_iter()
        .map(|chunk| {
            let pcm = decode_base64(&chunk).ok_or("invalid Base64 audio")?;
            if !pcm.len().is_multiple_of(channels as usize) {
                return Err("audio must be sample-aligned PCM16".into());
            }
            Ok(InputAudioRawFrame::new(
                pcm,
                audio.sample_rate,
                audio.num_channels,
            ))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::frames::{
        AggregatedTextFrame, AggregatedTextProgressFrame, InputTransportMessageFrame,
        InterimTranscriptionFrame, RtviFlowNode, RtviFlowNodeEnteredFrame,
    };

    #[tokio::test]
    async fn flow_transitions_require_a_negotiated_rtvi_24_client() {
        let mut pipeline = ChannelPipeline::new(vec![]);
        let mut output = pipeline.take_output().unwrap();
        let rtvi = Rtvi::new(false, RtviOptions::default());
        let flow: FrameEnum = RtviFlowNodeEnteredFrame::new(RtviFlowNode {
            node: "welcome.confirm".into(),
            previous_node: None,
            function: None,
            metadata: None,
            function_metadata: None,
            parent: Some("welcome".into()),
        })
        .into();
        assert!(rtvi.output_events(&flow).is_empty());
        for (version, sends_flow) in [("2.3.1", false), ("2.4.0", true)] {
            rtvi.receive(
                &pipeline,
                InputTransportMessageFrame::new(json!({
                    "label": "rtvi-ai", "type": "client-ready", "id": "ready",
                    "data": {"version": version}
                }))
                .into(),
            )
            .await;
            let ready = output.recv().await.unwrap();
            rtvi.output_events(&ready.frame);
            let events = rtvi.output_events(&flow);
            if sends_flow {
                assert_eq!(
                    events,
                    [
                        json!({"label":"rtvi-ai", "type":"flow-node-entered", "data":{"node":"welcome.confirm", "parent":"welcome"}})
                    ]
                );
            } else {
                assert!(events.is_empty());
            }
        }
        pipeline.shutdown().await;
    }

    #[tokio::test]
    async fn typed_ui_preserves_sender_and_raw_dispatch_preserves_the_envelope() {
        let pipeline = ChannelPipeline::new(vec![]);
        let mut input = InputTransportMessageFrame::new(json!({
            "label": "rtvi-ai", "type": "ui-event", "id": "button-1",
            "data": {"event": "click", "extra": "app value"},
        }));
        input.set_transport_source(Some("participant".into()));
        let decoded = Rtvi::new(false, RtviOptions::default())
            .receive(&pipeline, input.clone().into())
            .await
            .unwrap();
        assert_eq!(decoded.id(), input.id());
        assert_eq!(decoded.transport_source(), Some("participant"));
        let FrameEnum::RtviUiEvent(event) = decoded else {
            panic!("expected a typed UI event");
        };
        assert_eq!(event.msg_id, "button-1");
        assert_eq!(event.event, "click");
        assert_eq!(event.payload, None);

        let raw = Rtvi::new(
            false,
            RtviOptions::default()
                .with_raw_file_envelopes()
                .with_raw_ui_envelopes(),
        )
        .receive(&pipeline, input.clone().into())
        .await;
        let Some(FrameEnum::InputTransportMessage(raw)) = raw else {
            panic!("expected the unmodified UI envelope");
        };
        assert_eq!(raw.message, input.message);
        assert_eq!(raw.transport_source(), input.transport_source());
        pipeline.shutdown().await;
    }

    #[test]
    fn negotiation_gates_segment_fields_and_optional_transcripts() {
        let rtvi = Rtvi::new(
            false,
            RtviOptions {
                stt_raw_text: true,
                ..RtviOptions::default()
            },
        );
        let segment: FrameEnum =
            AggregatedTextFrame::new("hello".into(), "sentence".into(), true).into();
        assert!(rtvi.output_events(&segment).is_empty());
        rtvi.ready.store(true, Ordering::Release);
        let events = rtvi.output_events(&segment);
        assert_eq!(events[0]["data"]["segment_id"], segment.id());
        assert_eq!(
            events[0]["data"]["spoken_progress"]["remaining_text"],
            "hello"
        );
        assert!(events[0]["data"].get("spoken").is_none());

        let transcript = InterimTranscriptionFrame::new("wo", "user", "now").into();
        let events = rtvi.output_events(&transcript);
        assert_eq!(events.len(), 3);
        assert_eq!(events[0]["type"], "user-input");
        assert_eq!(events[0]["data"]["final"], false);
        assert_eq!(events[1]["type"], "stt-raw-text");

        rtvi.level.store(10, Ordering::Release);
        let events = rtvi.output_events(&segment);
        assert_eq!(events[0]["data"]["spoken"], false);
        assert!(events[0]["data"].get("spoken_status").is_none());
        assert!(rtvi
            .output_events(&transcript)
            .iter()
            .all(|event| event["type"] != "stt-raw-text"));
    }

    #[test]
    fn progress_keeps_segment_identity_and_reports_the_spoken_boundary() {
        let rtvi = Rtvi::new(false, RtviOptions::default());
        rtvi.ready.store(true, Ordering::Release);
        let text = AggregatedTextFrame::new("Hello world".into(), "sentence".into(), true);
        let mut progress = AggregatedTextProgressFrame::new(&text, "Hello", " world");
        progress.delivery = Some(vec!["warm".into()]);
        let progress = FrameEnum::from(progress);
        let complete = AggregatedTextProgressFrame::new(&text, "Hello world", "").into();
        let events = rtvi.output_events(&progress);
        assert_eq!(events[0]["type"], "bot-output");
        assert_eq!(events[0]["data"]["segment_id"], text.id());
        assert_eq!(events[0]["data"]["spoken_status"], "in-progress");
        assert_eq!(
            events[0]["data"]["spoken_progress"]["accumulated_text"],
            "Hello"
        );
        assert_eq!(
            events[0]["data"]["spoken_progress"]["remaining_text"],
            " world"
        );
        assert_eq!(events[0]["data"]["delivery"], json!(["warm"]));
        let events = rtvi.output_events(&complete);
        assert_eq!(events[0]["data"]["segment_id"], text.id());
        assert_eq!(events[0]["data"]["spoken_status"], "completed");
        rtvi.level.store(10, Ordering::Release);
        assert!(rtvi.output_events(&progress).is_empty());
    }
}
