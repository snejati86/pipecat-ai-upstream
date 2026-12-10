// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! ElevenLabs text-to-speech service implementations.
//!
//! Provides two TTS service variants:
//!
//! - [`ElevenLabsTTSService`]: WebSocket-based streaming TTS with low latency and
//!   incremental audio delivery. Connects to
//!   `wss://api.elevenlabs.io/v1/text-to-speech/{voice_id}/multi-stream-input` using
//!   the multi-context API for persistent connections and per-context cancellation.
//!
//! - [`ElevenLabsHttpTTSService`]: HTTP-based TTS using
//!   `POST /v1/text-to-speech/{voice_id}/stream`. Simpler integration but higher
//!   latency since it buffers the complete audio response.
//!
//! # Example
//!
//! ```no_run
//! use pipecat::services::elevenlabs::{ElevenLabsHttpTTSService, ElevenLabsTTSService};
//! use pipecat::services::{TTSService, TtsError};
//!
//! # async fn example() -> Result<(), TtsError> {
//! // HTTP-based (simpler, higher latency)
//! let mut http_tts = ElevenLabsHttpTTSService::new("your-api-key", "voice-id-here");
//! let frames = http_tts.run_tts("Hello, world!").await?;
//!
//! // WebSocket-based (streaming, lower latency). The connection opens on the
//! // first request and is kept alive for later ones.
//! let mut ws_tts = ElevenLabsTTSService::new("your-api-key", "voice-id-here");
//! let frames = ws_tts.run_tts("Hello, world!").await?;
//! # Ok(())
//! # }
//! ```

use std::borrow::Cow;
use std::fmt;
use std::str::FromStr;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use base64::Engine;
use futures_util::stream::{SplitSink, SplitStream};
use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Deserializer, Serialize};
use tokio::sync::Mutex;
use tokio_tungstenite::tungstenite::Message as WsMessage;
use tracing;

use crate::audio::codec::mulaw_to_pcm;
use crate::frames::{FrameEnum, OutputAudioRawFrame, TTSStartedFrame, TTSStoppedFrame};
use crate::processors::processor::{Processor, ProcessorContext, ProcessorWeight};
use crate::processors::FrameDirection;
use crate::services::shared::tts_text::{PronunciationProvider, TtsTextTransforms};
use crate::services::{
    collect_utterance, connect_ws, endpoint_url, lock, AIService, Collected, ServiceError,
    TTSMetrics, TTSService, TaskGuard, TtsBinding, TtsError, TtsOutputs, WsStream,
};
use crate::utils::base_object::obj_id;

fn reads_phoneme_tags(model: &str) -> bool {
    matches!(model, "eleven_flash_v2" | "eleven_turbo_v2")
}

/// Generate a unique context ID using the shared utility.
fn generate_context_id() -> String {
    crate::utils::helpers::generate_unique_id("elevenlabs-ctx")
}

/// How long a one-shot synthesis may take before it is abandoned.
const ONE_SHOT_TIMEOUT: Duration = Duration::from_secs(30);
/// How long the reader may take to observe a close the service requested.
const CLOSE_GRACE: Duration = Duration::from_secs(5);
/// How often a message is sent to stop ElevenLabs closing a silent socket.
/// The connection asks for an inactivity timeout of 180 seconds.
const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(15);
/// The message that resets ElevenLabs' inactivity timer.
const KEEPALIVE_MESSAGE: &str = r#"{"text":" "}"#;

// ---------------------------------------------------------------------------
// Configuration types
// ---------------------------------------------------------------------------

/// Voice settings for ElevenLabs TTS.
///
/// Controls voice characteristics including stability, similarity boost, style
/// expressiveness, and speaker boost enhancement.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ElevenLabsVoiceSettings {
    /// How stable the voice is (0.0-1.0). Higher values produce more consistent speech.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stability: Option<f64>,
    /// How closely the AI matches the original voice (0.0-1.0).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub similarity_boost: Option<f64>,
    /// Expressiveness of the voice style (0.0-1.0).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub style: Option<f64>,
    /// Whether to apply speaker boost enhancement.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub use_speaker_boost: Option<bool>,
}

/// How ElevenLabs encodes the samples of an [`ElevenLabsOutputFormat`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ElevenLabsAudioEncoding {
    /// Signed 16-bit little-endian PCM.
    PcmS16le,
    /// 8-bit G.711 mu-law.
    Mulaw,
}

/// Audio format requested from ElevenLabs.
///
/// Whatever the wire encoding, the services emit 16-bit PCM frames at
/// [`sample_rate`](Self::sample_rate).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ElevenLabsOutputFormat {
    /// `pcm_8000`
    Pcm8000,
    /// `pcm_16000`
    Pcm16000,
    /// `pcm_22050`
    Pcm22050,
    /// `pcm_24000`
    #[default]
    Pcm24000,
    /// `pcm_44100`
    Pcm44100,
    /// `ulaw_8000`
    Ulaw8000,
}

impl ElevenLabsOutputFormat {
    /// Samples per second.
    pub fn sample_rate(self) -> u32 {
        match self {
            Self::Pcm8000 | Self::Ulaw8000 => 8000,
            Self::Pcm16000 => 16000,
            Self::Pcm22050 => 22050,
            Self::Pcm24000 => 24000,
            Self::Pcm44100 => 44100,
        }
    }

    /// Sample encoding ElevenLabs uses on the wire.
    pub fn encoding(self) -> ElevenLabsAudioEncoding {
        match self {
            Self::Ulaw8000 => ElevenLabsAudioEncoding::Mulaw,
            _ => ElevenLabsAudioEncoding::PcmS16le,
        }
    }

    /// The name ElevenLabs gives this format.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pcm8000 => "pcm_8000",
            Self::Pcm16000 => "pcm_16000",
            Self::Pcm22050 => "pcm_22050",
            Self::Pcm24000 => "pcm_24000",
            Self::Pcm44100 => "pcm_44100",
            Self::Ulaw8000 => "ulaw_8000",
        }
    }

    /// Wire bytes in 20 ms of audio, the frame size telephony transports expect.
    fn frame_bytes(self) -> usize {
        let samples = self.sample_rate() as usize / 50;
        match self.encoding() {
            ElevenLabsAudioEncoding::PcmS16le => samples * 2,
            ElevenLabsAudioEncoding::Mulaw => samples,
        }
    }

    /// Convert wire audio to 16-bit PCM.
    fn into_pcm(self, audio: Vec<u8>) -> Vec<u8> {
        match self.encoding() {
            ElevenLabsAudioEncoding::PcmS16le => audio,
            ElevenLabsAudioEncoding::Mulaw => mulaw_to_pcm(&audio),
        }
    }
}

impl fmt::Display for ElevenLabsOutputFormat {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// The name of an output format these services cannot decode.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("unsupported ElevenLabs output format {0:?}")]
pub struct UnsupportedOutputFormat(pub String);

impl FromStr for ElevenLabsOutputFormat {
    type Err = UnsupportedOutputFormat;

    fn from_str(name: &str) -> Result<Self, Self::Err> {
        [
            Self::Pcm8000,
            Self::Pcm16000,
            Self::Pcm22050,
            Self::Pcm24000,
            Self::Pcm44100,
            Self::Ulaw8000,
        ]
        .into_iter()
        .find(|format| format.as_str() == name)
        .ok_or_else(|| UnsupportedOutputFormat(name.to_owned()))
    }
}

/// Synthesis settings shared by the WebSocket and HTTP services.
#[derive(Debug, Clone)]
struct ElevenLabsConfig {
    api_key: String,
    voice_id: String,
    model: String,
    output_format: ElevenLabsOutputFormat,
    voice_settings: ElevenLabsVoiceSettings,
    optimize_streaming_latency: Option<u32>,
    language_code: Option<String>,
}

impl ElevenLabsConfig {
    const DEFAULT_MODEL: &'static str = "eleven_turbo_v2_5";

    fn new(api_key: String, voice_id: String) -> Self {
        Self {
            api_key,
            voice_id,
            model: Self::DEFAULT_MODEL.to_string(),
            output_format: ElevenLabsOutputFormat::default(),
            voice_settings: ElevenLabsVoiceSettings::default(),
            optimize_streaming_latency: None,
            language_code: None,
        }
    }

    /// The voice settings to send, if any of them is set.
    fn voice_settings(&self) -> Option<&ElevenLabsVoiceSettings> {
        let settings = &self.voice_settings;
        (settings.stability.is_some()
            || settings.similarity_boost.is_some()
            || settings.style.is_some()
            || settings.use_speaker_boost.is_some())
        .then_some(settings)
    }
}

/// Builder methods for the settings both ElevenLabs services share.
macro_rules! elevenlabs_builders {
    ($service:ty) => {
        impl $service {
            /// Default TTS model.
            pub const DEFAULT_MODEL: &'static str = ElevenLabsConfig::DEFAULT_MODEL;
            /// Default output format (PCM 16-bit, 24kHz).
            pub const DEFAULT_OUTPUT_FORMAT: ElevenLabsOutputFormat =
                ElevenLabsOutputFormat::Pcm24000;

            /// Configure transforms applied to the text sent to ElevenLabs.
            pub fn text_transforms(&self) -> TtsTextTransforms {
                self.text_transforms.clone()
            }

            /// Builder method: set the TTS model (e.g., "eleven_turbo_v2_5", "eleven_flash_v2_5").
            pub fn with_model(mut self, model: impl Into<String>) -> Self {
                self.config.model = model.into();
                self.refresh_pronunciation_support();
                self
            }

            /// Builder method: set the voice identifier.
            pub fn with_voice_id(mut self, voice_id: impl Into<String>) -> Self {
                self.config.voice_id = voice_id.into();
                self
            }

            /// Builder method: set the output format, and with it the sample rate.
            pub fn with_output_format(mut self, format: ElevenLabsOutputFormat) -> Self {
                self.config.output_format = format;
                self
            }

            /// Builder method: set the voice stability (0.0-1.0).
            pub fn with_stability(mut self, stability: f64) -> Self {
                self.config.voice_settings.stability = Some(stability);
                self
            }

            /// Builder method: set the similarity boost (0.0-1.0).
            pub fn with_similarity_boost(mut self, similarity_boost: f64) -> Self {
                self.config.voice_settings.similarity_boost = Some(similarity_boost);
                self
            }

            /// Builder method: set the style expressiveness (0.0-1.0).
            pub fn with_style(mut self, style: f64) -> Self {
                self.config.voice_settings.style = Some(style);
                self
            }

            /// Builder method: set the speaker boost enhancement.
            pub fn with_use_speaker_boost(mut self, use_speaker_boost: bool) -> Self {
                self.config.voice_settings.use_speaker_boost = Some(use_speaker_boost);
                self
            }

            /// Builder method: set the streaming latency optimization level (0-4).
            pub fn with_optimize_streaming_latency(mut self, level: u32) -> Self {
                self.config.optimize_streaming_latency = Some(level);
                self
            }

            /// Builder method: set the language code for multilingual models.
            pub fn with_language_code(mut self, code: impl Into<String>) -> Self {
                self.config.language_code = Some(code.into());
                self
            }
        }
    };
}

fn encode<T: Serialize>(message: &T) -> Result<String, ServiceError> {
    serde_json::to_string(message).map_err(ServiceError::Encode)
}

// ---------------------------------------------------------------------------
// WebSocket message types (ElevenLabs protocol)
// ---------------------------------------------------------------------------

/// Generation config for controlling audio chunking behavior.
#[derive(Debug, Serialize)]
struct ElevenLabsGenerationConfig<'a> {
    /// Minimum characters before generating each successive audio chunk.
    /// Lower values = faster first audio but potentially lower quality.
    /// Default: [120, 160, 250, 290]. Aggressive: [50].
    chunk_length_schedule: &'a [u32],
}

/// Context initialization message for the multi-context WebSocket API.
///
/// Sent as the first message for each new context to configure voice settings
/// and generation behavior.
#[derive(Debug, Serialize)]
struct ElevenLabsWsContextInit<'a> {
    text: &'static str,
    context_id: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    voice_settings: Option<&'a ElevenLabsVoiceSettings>,
    #[serde(skip_serializing_if = "Option::is_none")]
    generation_config: Option<ElevenLabsGenerationConfig<'a>>,
}

/// Text message for the multi-context WebSocket API.
#[derive(Debug, Serialize)]
struct ElevenLabsWsText<'a> {
    text: &'a str,
    context_id: &'a str,
}

/// Flush message sent to signal end of text input for a context.
#[derive(Debug, Serialize)]
struct ElevenLabsWsFlush<'a> {
    text: &'static str,
    context_id: &'a str,
    flush: bool,
}

impl<'a> ElevenLabsWsFlush<'a> {
    fn new(context_id: &'a str) -> Self {
        Self {
            text: " ",
            context_id,
            flush: true,
        }
    }
}

/// Close a specific context, cancelling any in-flight audio generation.
#[derive(Debug, Serialize)]
struct ElevenLabsWsCloseContext<'a> {
    context_id: &'a str,
    close_context: bool,
}

/// Close the entire WebSocket connection gracefully.
#[derive(Debug, Serialize)]
struct ElevenLabsWsCloseSocket {
    close_socket: bool,
}

/// JSON message received from the ElevenLabs multi-context WebSocket API.
#[derive(Debug, Deserialize)]
struct ElevenLabsWsResponse<'a> {
    /// Base64-encoded audio data (present when audio is generated).
    #[serde(borrow, default, deserialize_with = "borrowed_or_null")]
    audio: Option<Cow<'a, str>>,
    /// Whether this is the final message for this context.
    #[serde(default, rename = "isFinal")]
    is_final: Option<bool>,
    /// The context ID this response belongs to.
    #[serde(
        borrow,
        default,
        rename = "contextId",
        deserialize_with = "borrowed_or_null"
    )]
    context_id: Option<Cow<'a, str>>,
    /// Error message if something went wrong.
    #[serde(default)]
    error: Option<String>,
}

/// A string that borrows from the message unless it contains escapes;
/// `null` is `None`.
fn borrowed_or_null<'de: 'a, 'a, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Cow<'a, str>>, D::Error> {
    #[derive(Deserialize)]
    struct Text<'a>(#[serde(borrow)] Cow<'a, str>);

    Ok(Option::<Text<'a>>::deserialize(deserializer)?.map(|text| text.0))
}

/// Decode base64 `data` into chunks of `chunk` bytes, the last one possibly
/// shorter. Each chunk is decoded straight into its own buffer.
fn decode_chunks(data: &str, chunk: usize) -> Result<Vec<Vec<u8>>, base64::DecodeError> {
    let engine = &base64::engine::general_purpose::STANDARD;
    let mut encoded = data.as_bytes();
    let mut chunks = Vec::with_capacity(encoded.len() / 4 * 3 / chunk + 1);
    // Bytes of a base64 quantum that straddles two chunks.
    let mut carry = Vec::new();
    while !encoded.is_empty() {
        let mut audio = Vec::with_capacity(chunk + 2);
        audio.append(&mut carry);
        let quanta = (chunk - audio.len()).div_ceil(3);
        let (head, tail) = encoded.split_at((quanta * 4).min(encoded.len()));
        engine.decode_vec(head, &mut audio)?;
        encoded = tail;
        if audio.len() > chunk {
            carry = audio.split_off(chunk);
        }
        chunks.push(audio);
    }
    if !carry.is_empty() {
        chunks.push(carry);
    }
    Ok(chunks)
}

// ---------------------------------------------------------------------------
// HTTP request types
// ---------------------------------------------------------------------------

/// JSON body for the ElevenLabs HTTP TTS endpoint.
#[derive(Debug, Serialize)]
struct ElevenLabsHttpRequest<'a> {
    text: &'a str,
    model_id: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    voice_settings: Option<&'a ElevenLabsVoiceSettings>,
    #[serde(skip_serializing_if = "Option::is_none")]
    language_code: Option<&'a str>,
}

// ---------------------------------------------------------------------------
// WebSocket connection
// ---------------------------------------------------------------------------

type WsWriter = SplitSink<WsStream, WsMessage>;
type WsReader = SplitStream<WsStream>;

/// Whether the connection a [`Shared`] belongs to can still carry requests.
#[derive(Clone, Copy, PartialEq, Eq)]
enum LinkPhase {
    Open,
    /// The service is closing the connection or has given up on it.
    Closing,
    /// The connection failed or ElevenLabs closed it, and that was reported.
    /// The next request opens a new connection.
    Lost,
}

/// A context ElevenLabs may still send audio for.
struct LiveContext {
    id: String,
    opened: Instant,
    /// Delay from opening the context to its first audio.
    ttfb: Option<Duration>,
}

/// State shared between the service and the tasks of one connection.
struct Shared {
    phase: LinkPhase,
    /// Contexts whose audio is still wanted, oldest first. Audio for any
    /// other context is dropped.
    live: Vec<LiveContext>,
    /// Delay to first audio of the context that most recently completed.
    /// `None` while a newer context is still in progress.
    ttfb: Option<Duration>,
}

/// Send `messages` in order as one uninterrupted write.
async fn send(writer: &Mutex<WsWriter>, messages: Vec<String>) -> Result<(), ServiceError> {
    let failed = |error| ServiceError::Send(Box::new(error));
    let mut writer = writer.lock().await;
    for message in messages {
        writer
            .feed(WsMessage::Text(message))
            .await
            .map_err(failed)?;
    }
    writer.flush().await.map_err(failed)
}

/// Mark the connection lost and report why, ending the contexts that can no
/// longer finish. Does nothing if the service is closing the connection or
/// the loss was already reported.
fn report_lost(name: &str, shared: &StdMutex<Shared>, outputs: &TtsOutputs, reason: ServiceError) {
    let interrupted = {
        let mut state = lock(shared);
        if state.phase != LinkPhase::Open {
            return;
        }
        state.phase = LinkPhase::Lost;
        std::mem::take(&mut state.live)
    };
    tracing::warn!(service = %name, error = %reason, "ElevenLabs connection lost");
    for context in interrupted {
        outputs.frame(TTSStoppedFrame::new(Some(context.id)).into());
    }
    outputs.error(reason, "ElevenLabs connection lost");
}

/// Keep an idle connection open until it is closed or fails.
async fn keepalive(
    name: String,
    writer: Arc<Mutex<WsWriter>>,
    shared: Arc<StdMutex<Shared>>,
    outputs: TtsOutputs,
) {
    let first = tokio::time::Instant::now() + KEEPALIVE_INTERVAL;
    let mut interval = tokio::time::interval_at(first, KEEPALIVE_INTERVAL);
    loop {
        interval.tick().await;
        if lock(&shared).phase != LinkPhase::Open {
            return;
        }
        if let Err(error) = send(&writer, vec![KEEPALIVE_MESSAGE.to_owned()]).await {
            report_lost(&name, &shared, &outputs, error);
            return;
        }
        tracing::trace!(service = %name, "Sent keepalive");
    }
}

/// Reads one connection and turns provider messages into frames.
struct Reader {
    name: String,
    format: ElevenLabsOutputFormat,
    shared: Arc<StdMutex<Shared>>,
    outputs: TtsOutputs,
}

impl Reader {
    async fn run(self, mut stream: WsReader) {
        let reason = loop {
            let text = match stream.next().await {
                Some(Ok(WsMessage::Text(text))) => text,
                Some(Ok(WsMessage::Close(_))) | None => break ServiceError::Closed,
                Some(Ok(_)) => continue,
                Some(Err(error)) => break ServiceError::Receive(Box::new(error)),
            };
            match serde_json::from_str::<ElevenLabsWsResponse>(&text) {
                Ok(response) => {
                    if !self.handle(response) {
                        tracing::warn!(service = %self.name, "Receiver dropped, stopping reader");
                        return;
                    }
                }
                Err(error) => {
                    tracing::warn!(service = %self.name, "Failed to parse WS message: {error}");
                }
            }
        };
        report_lost(&self.name, &self.shared, &self.outputs, reason);
    }

    /// Publish what `response` carries for a live context. Returns `false`
    /// once nothing is listening.
    ///
    /// The state stays locked while frames are published, so an interruption
    /// that closes a context is never followed by that context's audio.
    fn handle(&self, response: ElevenLabsWsResponse<'_>) -> bool {
        let mut state = lock(&self.shared);
        let live = response
            .context_id
            .as_deref()
            .and_then(|id| state.live.iter().position(|context| context.id == id));

        if let Some(error) = response.error {
            // A failure that names a context only matters while it is live.
            if response.context_id.is_none() || live.is_some() {
                tracing::error!(service = %self.name, "ElevenLabs WS error: {error}");
                self.outputs
                    .error(ServiceError::Provider(error), "ElevenLabs error");
            }
            return true;
        }
        let Some(index) = live else {
            return true;
        };

        if let Some(data) = response.audio.as_deref().filter(|data| !data.is_empty()) {
            match decode_chunks(data, self.format.frame_bytes()) {
                Ok(chunks) => {
                    let context = &mut state.live[index];
                    if !chunks.is_empty() && context.ttfb.is_none() {
                        context.ttfb = Some(context.opened.elapsed());
                    }
                    for chunk in chunks {
                        let audio = self.format.into_pcm(chunk);
                        let frame = OutputAudioRawFrame::new(audio, self.format.sample_rate(), 1);
                        if !self.outputs.frame(frame.into()) {
                            return false;
                        }
                    }
                }
                Err(error) => {
                    tracing::warn!(service = %self.name, "Failed to decode base64 audio: {error}");
                }
            }
        }

        if response.is_final == Some(true) {
            let context = state.live.remove(index);
            state.ttfb = context.ttfb;
            tracing::debug!(service = %self.name, context_id = %context.id, "TTS generation complete");
            return self
                .outputs
                .frame(TTSStoppedFrame::new(Some(context.id)).into());
        }
        true
    }
}

/// An open WebSocket and the tasks serving it.
struct Link {
    /// Shared with the keepalive task.
    writer: Arc<Mutex<WsWriter>>,
    shared: Arc<StdMutex<Shared>>,
    outputs: TtsOutputs,
    /// Receives what the reader produces for one-shot synthesis.
    collector: Option<Collected>,
    reader: TaskGuard,
    _keepalive: TaskGuard,
}

enum Connection {
    Closed,
    Open(Link),
}

// ---------------------------------------------------------------------------
// ElevenLabsTTSService (WebSocket streaming)
// ---------------------------------------------------------------------------

/// ElevenLabs TTS service using WebSocket streaming.
///
/// Uses a single persistent WebSocket connection for the entire call duration.
/// One ElevenLabs "context" is opened per LLM turn (not per sentence), keeping
/// concurrent context count low and avoiding the `max_active_conversations`
/// limit (5 per connection).
///
/// Frame flow (with SentenceAggregator upstream):
/// - `LLMFullResponseStart` → open context (init message), emit `TTSStarted`
/// - `TextFrame` (per sentence) → append text to the turn's context
/// - `LLMFullResponseEnd` → flush context, audio continues via reader task
/// - `InterruptionFrame` → close every live context to cancel generation
///
/// A `TextFrame` outside an LLM turn is synthesized in a context of its own.
/// Text frames are forwarded downstream once their text has been sent.
///
/// A background reader task decodes audio from the WebSocket and sends
/// `OutputAudioRawFrame`s downstream, dropping audio for contexts that were
/// closed. A keepalive task writes every 15s so the connection survives
/// silence. A connection that fails or is closed by ElevenLabs is reported
/// upstream and replaced on the next request.
pub struct ElevenLabsTTSService {
    id: u64,
    name: String,
    config: ElevenLabsConfig,
    ws_url: String,
    chunk_length_schedule: Option<Vec<u32>>,
    enable_ssml_parsing: Option<bool>,
    connection: Connection,
    /// The context collecting the text of the LLM response in progress.
    turn: Option<String>,
    text_transforms: TtsTextTransforms,

    /// Timing of the most recent `run_tts` call.
    pub last_metrics: Option<TTSMetrics>,
}

elevenlabs_builders!(ElevenLabsTTSService);

impl ElevenLabsTTSService {
    /// Default WebSocket base URL.
    pub const DEFAULT_WS_BASE_URL: &'static str = "wss://api.elevenlabs.io";

    /// Create a new ElevenLabs WebSocket TTS service.
    ///
    /// Uses sensible defaults: model `eleven_turbo_v2_5`, output format `pcm_24000`.
    ///
    /// # Arguments
    ///
    /// * `api_key` - ElevenLabs API key for authentication.
    /// * `voice_id` - ID of the voice to use for synthesis.
    pub fn new(api_key: impl Into<String>, voice_id: impl Into<String>) -> Self {
        Self {
            id: obj_id(),
            name: "ElevenLabsTTSService".into(),
            config: ElevenLabsConfig::new(api_key.into(), voice_id.into()),
            ws_url: Self::DEFAULT_WS_BASE_URL.to_string(),
            chunk_length_schedule: None,
            enable_ssml_parsing: None,
            connection: Connection::Closed,
            turn: None,
            text_transforms: TtsTextTransforms::for_provider(
                PronunciationProvider::ElevenLabs,
                false,
            ),
            last_metrics: None,
        }
    }

    /// Set ElevenLabs WebSocket SSML parsing, including its connection query parameter.
    pub fn with_enable_ssml_parsing(mut self, enabled: bool) -> Self {
        self.enable_ssml_parsing = Some(enabled);
        self.refresh_pronunciation_support();
        self
    }

    fn refresh_pronunciation_support(&self) {
        self.text_transforms.set_pronunciation_enabled(
            self.enable_ssml_parsing == Some(true) && reads_phoneme_tags(&self.config.model),
        );
    }

    /// Builder method: set the chunk length schedule for audio generation.
    ///
    /// Controls when ElevenLabs generates audio chunks during streaming.
    /// Each value is the minimum character count before generating the Nth chunk.
    /// Default: `[120, 160, 250, 290]`. For low-latency: `[50]`.
    pub fn with_chunk_length_schedule(mut self, schedule: Vec<u32>) -> Self {
        self.chunk_length_schedule = Some(schedule);
        self
    }

    /// Builder method: set the WebSocket base URL.
    pub fn with_ws_url(mut self, url: impl Into<String>) -> Self {
        self.ws_url = url.into();
        self
    }

    /// Build the WebSocket connection URL with query parameters.
    ///
    /// Uses the multi-context `/multi-stream-input` endpoint. The API key
    /// travels in the `xi-api-key` header, not in the URL.
    fn build_ws_url(&self) -> Result<reqwest::Url, ServiceError> {
        let mut url = endpoint_url(
            &self.ws_url,
            &[
                "v1",
                "text-to-speech",
                &self.config.voice_id,
                "multi-stream-input",
            ],
        )?;
        {
            let mut query = url.query_pairs_mut();
            query
                .append_pair("model_id", &self.config.model)
                .append_pair("output_format", self.config.output_format.as_str())
                .append_pair("auto_mode", "true")
                .append_pair("inactivity_timeout", "180");
            if let Some(level) = self.config.optimize_streaming_latency {
                query.append_pair("optimize_streaming_latency", &level.to_string());
            }
            if let Some(code) = &self.config.language_code {
                query.append_pair("language_code", code);
            }
            if let Some(enabled) = self.enable_ssml_parsing {
                query.append_pair(
                    "enable_ssml_parsing",
                    if enabled { "true" } else { "false" },
                );
            }
        }
        Ok(url)
    }

    fn context_init<'a>(&'a self, context_id: &'a str) -> ElevenLabsWsContextInit<'a> {
        ElevenLabsWsContextInit {
            text: " ",
            context_id,
            voice_settings: self.config.voice_settings(),
            generation_config: self.chunk_length_schedule.as_deref().map(|schedule| {
                ElevenLabsGenerationConfig {
                    chunk_length_schedule: schedule,
                }
            }),
        }
    }

    /// Whether an open connection already serves `binding`.
    fn serves(&self, binding: &TtsBinding<'_>) -> bool {
        let Connection::Open(link) = &self.connection else {
            return false;
        };
        let one_shot = matches!(binding, TtsBinding::OneShot);
        link.collector.is_some() == one_shot && lock(&link.shared).phase == LinkPhase::Open
    }

    /// Make sure a live connection delivers to `binding`, opening one if the
    /// current connection is closed, lost or bound elsewhere.
    async fn ensure_link(&mut self, binding: TtsBinding<'_>) -> Result<(), ServiceError> {
        if self.serves(&binding) {
            return Ok(());
        }
        self.disconnect().await;

        let url = self.build_ws_url()?;
        tracing::debug!(service = %self.name, "Connecting to ElevenLabs WebSocket");
        let (writer, stream) = connect_ws(&url, &[("xi-api-key", self.config.api_key.as_str())])
            .await?
            .split();
        tracing::info!(service = %self.name, "Connected to ElevenLabs WebSocket");

        let (outputs, collector) = TtsOutputs::bind(&binding);
        let writer = Arc::new(Mutex::new(writer));
        let shared = Arc::new(StdMutex::new(Shared {
            phase: LinkPhase::Open,
            live: Vec::new(),
            ttfb: None,
        }));
        let reader = Reader {
            name: self.name.clone(),
            format: self.config.output_format,
            shared: shared.clone(),
            outputs: outputs.clone(),
        };
        self.connection = Connection::Open(Link {
            reader: TaskGuard::spawn(reader.run(stream)),
            _keepalive: TaskGuard::spawn(keepalive(
                self.name.clone(),
                writer.clone(),
                shared.clone(),
                outputs.clone(),
            )),
            writer,
            shared,
            outputs,
            collector,
        });
        Ok(())
    }

    /// Open the WebSocket ahead of the first one-shot synthesis. Optional:
    /// `run_tts` connects on demand.
    pub async fn connect(&mut self) -> Result<(), ServiceError> {
        self.ensure_link(TtsBinding::OneShot).await
    }

    /// Close the WebSocket and stop its tasks. Contexts that were still
    /// producing audio are abandoned.
    pub async fn disconnect(&mut self) {
        self.turn = None;
        let Connection::Open(link) = std::mem::replace(&mut self.connection, Connection::Closed)
        else {
            return;
        };
        let was_open = {
            let mut state = lock(&link.shared);
            let was_open = state.phase == LinkPhase::Open;
            state.phase = LinkPhase::Closing;
            state.live.clear();
            was_open
        };
        if !was_open {
            return;
        }
        tracing::debug!(service = %self.name, "Disconnecting from ElevenLabs WebSocket");
        let closed = match encode(&ElevenLabsWsCloseSocket { close_socket: true }) {
            Ok(close) => send(&link.writer, vec![close]).await,
            Err(error) => Err(error),
        };
        if let Err(error) = closed {
            tracing::debug!(service = %self.name, %error, "Error closing ElevenLabs WebSocket");
        }
        if let Err(error) = link.writer.lock().await.close().await {
            tracing::debug!(service = %self.name, %error, "Error closing ElevenLabs WebSocket");
        }
        link.reader.finish(CLOSE_GRACE).await;
    }

    /// Give up on a connection that can no longer be written to, ending the
    /// contexts it was serving.
    fn abandon_link(&mut self) {
        self.turn = None;
        let Connection::Open(link) = std::mem::replace(&mut self.connection, Connection::Closed)
        else {
            return;
        };
        let interrupted = {
            let mut state = lock(&link.shared);
            state.phase = LinkPhase::Closing;
            std::mem::take(&mut state.live)
        };
        for context in interrupted {
            link.outputs
                .frame(TTSStoppedFrame::new(Some(context.id)).into());
        }
    }

    /// Send `messages` in order. A failed write ends the connection, so the
    /// next request opens a new one.
    async fn write(&mut self, messages: Vec<String>) -> Result<(), ServiceError> {
        let Connection::Open(link) = &self.connection else {
            return Err(ServiceError::Closed);
        };
        let sent = send(&link.writer, messages).await;
        if let Err(error) = &sent {
            tracing::error!(service = %self.name, %error, "Failed to write to ElevenLabs");
            self.abandon_link();
        }
        sent
    }

    /// Register `context_id` as live, announce it and send the messages that
    /// open it.
    async fn open_context(
        &mut self,
        context_id: &str,
        messages: Vec<String>,
    ) -> Result<(), ServiceError> {
        let Connection::Open(link) = &self.connection else {
            return Err(ServiceError::Closed);
        };
        {
            let mut state = lock(&link.shared);
            if state.phase != LinkPhase::Open {
                return Err(ServiceError::Closed);
            }
            state.ttfb = None;
            state.live.push(LiveContext {
                id: context_id.to_owned(),
                opened: Instant::now(),
                ttfb: None,
            });
        }
        link.outputs
            .frame(TTSStartedFrame::new(Some(context_id.to_owned())).into());
        self.write(messages).await
    }

    fn is_live(&self, context_id: &str) -> bool {
        let Connection::Open(link) = &self.connection else {
            return false;
        };
        let state = lock(&link.shared);
        state.phase == LinkPhase::Open && state.live.iter().any(|context| context.id == context_id)
    }

    /// Synthesize `speech` as a complete utterance in a context of its own,
    /// on a connection that delivers to `binding`, and return the context ID.
    /// This is the only way a whole utterance reaches ElevenLabs: `process`
    /// and `run_tts` differ only in the binding.
    async fn speak(
        &mut self,
        speech: &str,
        binding: TtsBinding<'_>,
    ) -> Result<String, ServiceError> {
        self.ensure_link(binding).await?;
        let context_id = generate_context_id();
        let messages = vec![
            encode(&self.context_init(&context_id))?,
            encode(&ElevenLabsWsText {
                text: speech,
                context_id: &context_id,
            })?,
            encode(&ElevenLabsWsFlush::new(&context_id))?,
        ];
        self.open_context(&context_id, messages).await?;
        tracing::debug!(service = %self.name, %context_id, "Sent one-shot TTS request");
        Ok(context_id)
    }

    /// Open the context that collects the text of one LLM response.
    async fn open_turn(&mut self, ctx: &ProcessorContext) -> Result<(), ServiceError> {
        // A response that never ended must not hold its context open.
        self.flush_turn().await?;
        self.ensure_link(TtsBinding::Pipeline(ctx)).await?;
        let context_id = generate_context_id();
        let init = encode(&self.context_init(&context_id))?;
        self.open_context(&context_id, vec![init]).await?;
        tracing::debug!(service = %self.name, %context_id, "Opened TTS context for LLM turn");
        self.turn = Some(context_id);
        Ok(())
    }

    /// Tell ElevenLabs that the LLM response in progress has no more text.
    async fn flush_turn(&mut self) -> Result<(), ServiceError> {
        let Some(context_id) = self.turn.take() else {
            return Ok(());
        };
        if !self.is_live(&context_id) {
            return Ok(());
        }
        let flush = encode(&ElevenLabsWsFlush::new(&context_id))?;
        self.write(vec![flush]).await?;
        tracing::debug!(service = %self.name, %context_id, "Flushed TTS context (LLM turn complete)");
        Ok(())
    }

    /// Send one sentence from the pipeline: appended to the context of the
    /// LLM response in progress, or as an utterance of its own outside one.
    async fn speak_in_pipeline(
        &mut self,
        speech: &str,
        ctx: &ProcessorContext,
    ) -> Result<(), ServiceError> {
        if let Some(context_id) = self.turn.as_deref().filter(|id| self.is_live(id)) {
            let text = encode(&ElevenLabsWsText {
                text: speech,
                context_id,
            })?;
            return self.write(vec![text]).await;
        }
        self.turn = None;
        self.speak(speech, TtsBinding::Pipeline(ctx)).await?;
        Ok(())
    }

    /// Close every live context so that its audio stops (e.g., on interruption).
    async fn cancel_contexts(&mut self) -> Result<(), ServiceError> {
        self.turn = None;
        let Connection::Open(link) = &self.connection else {
            return Ok(());
        };
        let cancelled = std::mem::take(&mut lock(&link.shared).live);
        if cancelled.is_empty() {
            return Ok(());
        }
        let messages = cancelled
            .iter()
            .map(|context| {
                encode(&ElevenLabsWsCloseContext {
                    context_id: &context.id,
                    close_context: true,
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        self.write(messages).await
    }

    /// The delay to first audio of the most recent context, in milliseconds.
    /// Zero unless that context completed with audio.
    fn last_ttfb_ms(&self) -> f64 {
        let Connection::Open(link) = &self.connection else {
            return 0.0;
        };
        let ttfb = lock(&link.shared).ttfb;
        ttfb.map_or(0.0, |ttfb| ttfb.as_secs_f64() * 1000.0)
    }
}

impl fmt::Debug for ElevenLabsTTSService {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ElevenLabsTTSService")
            .field("id", &self.id)
            .field("name", &self.name)
            .field("voice_id", &self.config.voice_id)
            .field("model", &self.config.model)
            .field("output_format", &self.config.output_format)
            .field("connected", &matches!(self.connection, Connection::Open(_)))
            .field("turn", &self.turn)
            .finish()
    }
}

impl fmt::Display for ElevenLabsTTSService {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.name)
    }
}

#[async_trait]
impl Processor for ElevenLabsTTSService {
    fn name(&self) -> &str {
        &self.name
    }

    fn id(&self) -> u64 {
        self.id
    }

    fn weight(&self) -> ProcessorWeight {
        ProcessorWeight::Heavy
    }

    /// Process incoming frames. Synthesis does not block: the reader task
    /// pushes audio into the pipeline as ElevenLabs produces it. Every frame
    /// is forwarded whether or not ElevenLabs could be reached; failures
    /// travel upstream as non-fatal `ErrorFrame`s.
    async fn process(
        &mut self,
        frame: FrameEnum,
        direction: FrameDirection,
        ctx: &ProcessorContext,
    ) {
        const FAILED: &str = "ElevenLabs synthesis failed";
        match frame {
            FrameEnum::LLMFullResponseStart(ref start) => {
                if start.skip_tts != Some(true) {
                    if let Err(error) = self.open_turn(ctx).await {
                        ctx.send_upstream(error.error_frame(FAILED).into());
                    }
                }
                ctx.send_downstream(frame);
            }
            FrameEnum::Text(mut text)
                if direction == FrameDirection::Downstream
                    && !text.text.is_empty()
                    && text.skip_tts != Some(true) =>
            {
                let prepared = self
                    .text_transforms
                    .prepare_pipeline(&text.text, "sentence", ctx)
                    .await;
                match prepared {
                    Some(speech) => {
                        if let Err(error) = self.speak_in_pipeline(&speech, ctx).await {
                            ctx.send_upstream(error.error_frame(FAILED).into());
                        }
                    }
                    None => text.skip_tts = Some(true),
                }
                ctx.send_downstream(text.into());
            }
            FrameEnum::LLMFullResponseEnd(_) => {
                if let Err(error) = self.flush_turn().await {
                    ctx.send_upstream(error.error_frame(FAILED).into());
                }
                ctx.send_downstream(frame);
            }
            FrameEnum::Start(_) => {
                self.disconnect().await;
                if let Err(error) = self.ensure_link(TtsBinding::Pipeline(ctx)).await {
                    ctx.send_upstream(error.error_frame("ElevenLabs connection failed").into());
                }
                ctx.send_downstream(frame);
            }
            FrameEnum::End(_) | FrameEnum::Cancel(_) => {
                self.disconnect().await;
                ctx.send_downstream(frame);
            }
            FrameEnum::Interruption(_) => {
                if let Err(error) = self.cancel_contexts().await {
                    ctx.send_upstream(error.error_frame("ElevenLabs cancellation failed").into());
                }
                ctx.send_downstream(frame);
            }
            other => ctx.send(other, direction),
        }
    }

    async fn cleanup(&mut self) {
        self.disconnect().await;
    }
}

#[async_trait]
impl AIService for ElevenLabsTTSService {
    fn model(&self) -> Option<&str> {
        Some(&self.config.model)
    }

    async fn stop(&mut self) {
        self.disconnect().await;
    }
}

#[async_trait]
impl TTSService for ElevenLabsTTSService {
    async fn run_tts(&mut self, text: &str) -> Result<Vec<FrameEnum>, TtsError> {
        self.run_tts_with_text_type(text, "sentence").await
    }

    /// Synthesize `source` over the WebSocket and return the utterance once
    /// ElevenLabs reports it complete.
    async fn run_tts_with_text_type(
        &mut self,
        source: &str,
        text_type: &str,
    ) -> Result<Vec<FrameEnum>, TtsError> {
        let prepared = self.text_transforms.prepare(source, text_type).await;
        let Some(text) = prepared.map_err(|frame| TtsError::TextTransform(frame.error))? else {
            return Ok(Vec::new());
        };
        tracing::debug!(service = %self.name, text = %text, "Generating TTS (WebSocket)");

        let context_id = self.speak(&text, TtsBinding::OneShot).await?;
        let collected = match &mut self.connection {
            Connection::Open(Link {
                collector: Some(collected),
                ..
            }) => collect_utterance(collected, &context_id, ONE_SHOT_TIMEOUT).await,
            _ => Err(ServiceError::Closed),
        };
        self.last_metrics = Some(TTSMetrics {
            ttfb_ms: self.last_ttfb_ms(),
            character_count: text.len(),
        });
        if collected.is_err() {
            // A late chunk or stop from a failed synthesis cannot belong to
            // the next call.
            self.disconnect().await;
        }
        Ok(collected?)
    }
}

// ---------------------------------------------------------------------------
// ElevenLabsHttpTTSService (HTTP-only)
// ---------------------------------------------------------------------------

/// ElevenLabs TTS service using the HTTP REST API.
///
/// Makes a `POST` request to `/v1/text-to-speech/{voice_id}/stream` for each
/// synthesis request. The entire audio is returned in a single HTTP response,
/// making this simpler to use but with higher latency compared to the
/// WebSocket variant.
pub struct ElevenLabsHttpTTSService {
    id: u64,
    name: String,
    config: ElevenLabsConfig,
    base_url: String,
    client: reqwest::Client,
    text_transforms: TtsTextTransforms,

    /// Timing of the most recent successful synthesis.
    pub last_metrics: Option<TTSMetrics>,
}

elevenlabs_builders!(ElevenLabsHttpTTSService);

impl ElevenLabsHttpTTSService {
    /// Default HTTP base URL.
    pub const DEFAULT_BASE_URL: &'static str = "https://api.elevenlabs.io";

    /// Create a new ElevenLabs HTTP TTS service.
    ///
    /// Uses sensible defaults: model `eleven_turbo_v2_5`, output format `pcm_24000`.
    ///
    /// # Arguments
    ///
    /// * `api_key` - ElevenLabs API key for authentication.
    /// * `voice_id` - ID of the voice to use for synthesis.
    pub fn new(api_key: impl Into<String>, voice_id: impl Into<String>) -> Self {
        Self {
            id: obj_id(),
            name: "ElevenLabsHttpTTSService".into(),
            config: ElevenLabsConfig::new(api_key.into(), voice_id.into()),
            base_url: Self::DEFAULT_BASE_URL.to_string(),
            client: reqwest::Client::builder()
                .timeout(std::time::Duration::from_secs(30))
                .connect_timeout(std::time::Duration::from_secs(10))
                .build()
                .expect("failed to build HTTP client"),
            text_transforms: TtsTextTransforms::for_provider(
                PronunciationProvider::ElevenLabs,
                reads_phoneme_tags(Self::DEFAULT_MODEL),
            ),
            last_metrics: None,
        }
    }

    fn refresh_pronunciation_support(&self) {
        self.text_transforms
            .set_pronunciation_enabled(reads_phoneme_tags(&self.config.model));
    }

    /// Builder method: set the base URL for the ElevenLabs HTTP API.
    pub fn with_base_url(mut self, url: impl Into<String>) -> Self {
        self.base_url = url.into();
        self
    }

    fn build_url(&self) -> Result<reqwest::Url, ServiceError> {
        let mut url = endpoint_url(
            &self.base_url,
            &["v1", "text-to-speech", &self.config.voice_id, "stream"],
        )?;
        {
            let mut query = url.query_pairs_mut();
            query.append_pair("output_format", self.config.output_format.as_str());
            if let Some(level) = self.config.optimize_streaming_latency {
                query.append_pair("optimize_streaming_latency", &level.to_string());
            }
        }
        Ok(url)
    }

    /// Request the complete audio for `text` and wrap it as one utterance.
    async fn synthesize(&mut self, text: &str) -> Result<Vec<FrameEnum>, ServiceError> {
        let url = self.build_url()?;
        let body = ElevenLabsHttpRequest {
            text,
            model_id: &self.config.model,
            voice_settings: self.config.voice_settings(),
            language_code: self.config.language_code.as_deref(),
        };
        let sent = Instant::now();
        let response = self
            .client
            .post(url)
            .header("xi-api-key", &self.config.api_key)
            .header("Content-Type", "application/json")
            .json(&body)
            .send()
            .await?;
        let ttfb = sent.elapsed();
        let status = response.status();
        tracing::debug!(
            service = %self.name,
            ttfb_ms = %ttfb.as_millis(),
            %status,
            "Received HTTP response"
        );
        if !status.is_success() {
            let body = response.text().await.unwrap_or_default();
            return Err(ServiceError::http(status.as_u16(), body));
        }
        let audio = response.bytes().await?;
        self.last_metrics = Some(TTSMetrics {
            ttfb_ms: ttfb.as_secs_f64() * 1000.0,
            character_count: text.len(),
        });
        tracing::debug!(service = %self.name, audio_bytes = audio.len(), "Received TTS audio");

        let format = self.config.output_format;
        let context_id = generate_context_id();
        Ok(vec![
            TTSStartedFrame::new(Some(context_id.clone())).into(),
            OutputAudioRawFrame::new(format.into_pcm(audio.into()), format.sample_rate(), 1).into(),
            TTSStoppedFrame::new(Some(context_id)).into(),
        ])
    }
}

impl fmt::Debug for ElevenLabsHttpTTSService {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ElevenLabsHttpTTSService")
            .field("id", &self.id)
            .field("name", &self.name)
            .field("voice_id", &self.config.voice_id)
            .field("model", &self.config.model)
            .field("output_format", &self.config.output_format)
            .field("base_url", &self.base_url)
            .finish()
    }
}

impl fmt::Display for ElevenLabsHttpTTSService {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.name)
    }
}

#[async_trait]
impl Processor for ElevenLabsHttpTTSService {
    fn name(&self) -> &str {
        &self.name
    }

    fn id(&self) -> u64 {
        self.id
    }

    fn weight(&self) -> ProcessorWeight {
        ProcessorWeight::Heavy
    }

    /// Synthesize downstream text and forward it once its audio has been
    /// sent. An interruption or cancellation abandons the request in flight
    /// together with its text.
    async fn process(
        &mut self,
        frame: FrameEnum,
        direction: FrameDirection,
        ctx: &ProcessorContext,
    ) {
        match frame {
            FrameEnum::Text(mut text)
                if direction == FrameDirection::Downstream
                    && !text.text.is_empty()
                    && text.skip_tts != Some(true) =>
            {
                let prepared = self
                    .text_transforms
                    .prepare_pipeline(&text.text, "sentence", ctx)
                    .await;
                match prepared {
                    Some(speech) => {
                        let result = tokio::select! {
                            biased;
                            _ = ctx.interruption_token().cancelled() => return,
                            _ = ctx.cancel_token().cancelled() => return,
                            result = self.synthesize(&speech) => result,
                        };
                        match result {
                            Ok(frames) => {
                                for frame in frames {
                                    ctx.send_downstream(frame);
                                }
                            }
                            Err(error) => {
                                tracing::error!(service = %self.name, %error, "TTS request failed");
                                ctx.send_upstream(
                                    error.error_frame("ElevenLabs synthesis failed").into(),
                                );
                            }
                        }
                    }
                    None => text.skip_tts = Some(true),
                }
                ctx.send_downstream(text.into());
            }
            FrameEnum::LLMFullResponseStart(_) | FrameEnum::LLMFullResponseEnd(_) => {
                ctx.send_downstream(frame);
            }
            other => ctx.send(other, direction),
        }
    }
}

#[async_trait]
impl AIService for ElevenLabsHttpTTSService {
    fn model(&self) -> Option<&str> {
        Some(&self.config.model)
    }
}

#[async_trait]
impl TTSService for ElevenLabsHttpTTSService {
    async fn run_tts(&mut self, text: &str) -> Result<Vec<FrameEnum>, TtsError> {
        self.run_tts_with_text_type(text, "sentence").await
    }

    /// Synthesize `source` with `POST /v1/text-to-speech/{voice_id}/stream`
    /// and return the complete audio as one `OutputAudioRawFrame` between
    /// `TTSStartedFrame` and `TTSStoppedFrame`.
    async fn run_tts_with_text_type(
        &mut self,
        source: &str,
        text_type: &str,
    ) -> Result<Vec<FrameEnum>, TtsError> {
        let prepared = self.text_transforms.prepare(source, text_type).await;
        let Some(text) = prepared.map_err(|frame| TtsError::TextTransform(frame.error))? else {
            return Ok(Vec::new());
        };
        tracing::debug!(service = %self.name, text = %text, "Generating TTS (HTTP)");
        Ok(self.synthesize(&text).await?)
    }
}

// ===========================================================================
// Tests
// ===========================================================================

#[cfg(test)]
mod tests {
    use super::*;

    // -----------------------------------------------------------------------
    // Default configuration tests
    // -----------------------------------------------------------------------

    #[test]
    fn test_ws_tts_default_config() {
        let service = ElevenLabsTTSService::new("test-key", "test-voice");
        assert_eq!(service.config.model, "eleven_turbo_v2_5");
        assert_eq!(service.config.output_format.as_str(), "pcm_24000");
        assert_eq!(service.config.output_format.sample_rate(), 24000);
        assert_eq!(service.config.voice_id, "test-voice");
        assert_eq!(service.config.api_key, "test-key");
        assert_eq!(service.ws_url, "wss://api.elevenlabs.io");
    }

    #[test]
    fn test_http_tts_default_config() {
        let service = ElevenLabsHttpTTSService::new("test-key", "test-voice");
        assert_eq!(service.config.model, "eleven_turbo_v2_5");
        assert_eq!(service.config.output_format.as_str(), "pcm_24000");
        assert_eq!(service.config.output_format.sample_rate(), 24000);
        assert_eq!(service.config.voice_id, "test-voice");
        assert_eq!(service.config.api_key, "test-key");
        assert_eq!(service.base_url, "https://api.elevenlabs.io");
    }

    // -----------------------------------------------------------------------
    // Builder pattern tests (WebSocket)
    // -----------------------------------------------------------------------

    #[test]
    fn test_ws_builder_model() {
        let service = ElevenLabsTTSService::new("key", "voice").with_model("eleven_flash_v2_5");
        assert_eq!(service.config.model, "eleven_flash_v2_5");
    }

    #[test]
    fn test_ws_builder_voice_id() {
        let service = ElevenLabsTTSService::new("key", "voice").with_voice_id("new-voice-id");
        assert_eq!(service.config.voice_id, "new-voice-id");
    }

    #[test]
    fn test_ws_builder_output_format() {
        let service = ElevenLabsTTSService::new("key", "voice")
            .with_output_format(ElevenLabsOutputFormat::Pcm16000);
        assert_eq!(service.config.output_format.as_str(), "pcm_16000");
        assert_eq!(service.config.output_format.sample_rate(), 16000);
    }

    #[test]
    fn test_ws_builder_output_format_22050() {
        let service = ElevenLabsTTSService::new("key", "voice")
            .with_output_format(ElevenLabsOutputFormat::Pcm22050);
        assert_eq!(service.config.output_format.sample_rate(), 22050);
    }

    #[test]
    fn test_ws_builder_output_format_44100() {
        let service = ElevenLabsTTSService::new("key", "voice")
            .with_output_format(ElevenLabsOutputFormat::Pcm44100);
        assert_eq!(service.config.output_format.sample_rate(), 44100);
    }

    #[test]
    fn test_ws_builder_output_format_8000() {
        let service = ElevenLabsTTSService::new("key", "voice")
            .with_output_format(ElevenLabsOutputFormat::Pcm8000);
        assert_eq!(service.config.output_format.sample_rate(), 8000);
    }

    #[test]
    fn test_output_format_unknown_is_rejected() {
        assert_eq!(
            "unknown_format".parse::<ElevenLabsOutputFormat>(),
            Err(UnsupportedOutputFormat("unknown_format".to_owned()))
        );
    }

    #[test]
    fn test_ws_builder_stability() {
        let service = ElevenLabsTTSService::new("key", "voice").with_stability(0.75);
        assert_eq!(service.config.voice_settings.stability, Some(0.75));
    }

    #[test]
    fn test_ws_builder_similarity_boost() {
        let service = ElevenLabsTTSService::new("key", "voice").with_similarity_boost(0.8);
        assert_eq!(service.config.voice_settings.similarity_boost, Some(0.8));
    }

    #[test]
    fn test_ws_builder_style() {
        let service = ElevenLabsTTSService::new("key", "voice").with_style(0.5);
        assert_eq!(service.config.voice_settings.style, Some(0.5));
    }

    #[test]
    fn test_ws_builder_use_speaker_boost() {
        let service = ElevenLabsTTSService::new("key", "voice").with_use_speaker_boost(true);
        assert_eq!(service.config.voice_settings.use_speaker_boost, Some(true));
    }

    #[test]
    fn test_ws_builder_optimize_streaming_latency() {
        let service = ElevenLabsTTSService::new("key", "voice").with_optimize_streaming_latency(3);
        assert_eq!(service.config.optimize_streaming_latency, Some(3));
    }

    #[test]
    fn test_ws_builder_language_code() {
        let service = ElevenLabsTTSService::new("key", "voice").with_language_code("es");
        assert_eq!(service.config.language_code, Some("es".to_string()));
    }

    #[test]
    fn test_ws_builder_ws_url() {
        let service = ElevenLabsTTSService::new("key", "voice").with_ws_url("wss://custom.api.com");
        assert_eq!(service.ws_url, "wss://custom.api.com");
    }

    #[test]
    fn test_ws_builder_chaining() {
        let service = ElevenLabsTTSService::new("key", "voice")
            .with_model("eleven_flash_v2_5")
            .with_output_format(ElevenLabsOutputFormat::Pcm16000)
            .with_stability(0.5)
            .with_similarity_boost(0.7)
            .with_style(0.3)
            .with_use_speaker_boost(false)
            .with_optimize_streaming_latency(2)
            .with_language_code("fr")
            .with_ws_url("wss://custom.api.com");

        assert_eq!(service.config.model, "eleven_flash_v2_5");
        assert_eq!(service.config.output_format.as_str(), "pcm_16000");
        assert_eq!(service.config.output_format.sample_rate(), 16000);
        assert_eq!(service.config.voice_settings.stability, Some(0.5));
        assert_eq!(service.config.voice_settings.similarity_boost, Some(0.7));
        assert_eq!(service.config.voice_settings.style, Some(0.3));
        assert_eq!(service.config.voice_settings.use_speaker_boost, Some(false));
        assert_eq!(service.config.optimize_streaming_latency, Some(2));
        assert_eq!(service.config.language_code, Some("fr".to_string()));
        assert_eq!(service.ws_url, "wss://custom.api.com");
    }

    // -----------------------------------------------------------------------
    // Builder pattern tests (HTTP)
    // -----------------------------------------------------------------------

    #[test]
    fn test_http_builder_model() {
        let service = ElevenLabsHttpTTSService::new("key", "voice").with_model("eleven_flash_v2_5");
        assert_eq!(service.config.model, "eleven_flash_v2_5");
    }

    #[test]
    fn test_http_builder_voice_id() {
        let service = ElevenLabsHttpTTSService::new("key", "voice").with_voice_id("new-voice-id");
        assert_eq!(service.config.voice_id, "new-voice-id");
    }

    #[test]
    fn test_http_builder_output_format() {
        let service = ElevenLabsHttpTTSService::new("key", "voice")
            .with_output_format(ElevenLabsOutputFormat::Pcm16000);
        assert_eq!(service.config.output_format.as_str(), "pcm_16000");
        assert_eq!(service.config.output_format.sample_rate(), 16000);
    }

    #[test]
    fn test_http_builder_stability() {
        let service = ElevenLabsHttpTTSService::new("key", "voice").with_stability(0.6);
        assert_eq!(service.config.voice_settings.stability, Some(0.6));
    }

    #[test]
    fn test_http_builder_similarity_boost() {
        let service = ElevenLabsHttpTTSService::new("key", "voice").with_similarity_boost(0.9);
        assert_eq!(service.config.voice_settings.similarity_boost, Some(0.9));
    }

    #[test]
    fn test_http_builder_style() {
        let service = ElevenLabsHttpTTSService::new("key", "voice").with_style(0.4);
        assert_eq!(service.config.voice_settings.style, Some(0.4));
    }

    #[test]
    fn test_http_builder_use_speaker_boost() {
        let service = ElevenLabsHttpTTSService::new("key", "voice").with_use_speaker_boost(true);
        assert_eq!(service.config.voice_settings.use_speaker_boost, Some(true));
    }

    #[test]
    fn test_http_builder_base_url() {
        let service =
            ElevenLabsHttpTTSService::new("key", "voice").with_base_url("https://custom.api.com");
        assert_eq!(service.base_url, "https://custom.api.com");
    }

    #[test]
    fn test_http_builder_optimize_streaming_latency() {
        let service =
            ElevenLabsHttpTTSService::new("key", "voice").with_optimize_streaming_latency(4);
        assert_eq!(service.config.optimize_streaming_latency, Some(4));
    }

    #[test]
    fn test_http_builder_language_code() {
        let service = ElevenLabsHttpTTSService::new("key", "voice").with_language_code("de");
        assert_eq!(service.config.language_code, Some("de".to_string()));
    }

    #[test]
    fn test_http_builder_chaining() {
        let service = ElevenLabsHttpTTSService::new("key", "voice")
            .with_model("eleven_flash_v2_5")
            .with_output_format(ElevenLabsOutputFormat::Pcm44100)
            .with_stability(0.9)
            .with_similarity_boost(0.5)
            .with_style(0.1)
            .with_use_speaker_boost(true)
            .with_optimize_streaming_latency(1)
            .with_language_code("ja")
            .with_base_url("https://custom.api.com");

        assert_eq!(service.config.model, "eleven_flash_v2_5");
        assert_eq!(service.config.output_format.as_str(), "pcm_44100");
        assert_eq!(service.config.output_format.sample_rate(), 44100);
        assert_eq!(service.config.voice_settings.stability, Some(0.9));
        assert_eq!(service.config.voice_settings.similarity_boost, Some(0.5));
        assert_eq!(service.config.voice_settings.style, Some(0.1));
        assert_eq!(service.config.voice_settings.use_speaker_boost, Some(true));
        assert_eq!(service.config.optimize_streaming_latency, Some(1));
        assert_eq!(service.config.language_code, Some("ja".to_string()));
        assert_eq!(service.base_url, "https://custom.api.com");
    }

    // -----------------------------------------------------------------------
    // Voice settings tests
    // -----------------------------------------------------------------------

    #[test]
    fn test_voice_settings_default_is_none() {
        let settings = ElevenLabsVoiceSettings::default();
        assert!(settings.stability.is_none());
        assert!(settings.similarity_boost.is_none());
        assert!(settings.style.is_none());
        assert!(settings.use_speaker_boost.is_none());
    }

    #[test]
    fn test_voice_settings_serialization_full() {
        let settings = ElevenLabsVoiceSettings {
            stability: Some(0.5),
            similarity_boost: Some(0.75),
            style: Some(0.3),
            use_speaker_boost: Some(true),
        };
        let json = serde_json::to_string(&settings).unwrap();
        assert!(json.contains("\"stability\":0.5"));
        assert!(json.contains("\"similarity_boost\":0.75"));
        assert!(json.contains("\"style\":0.3"));
        assert!(json.contains("\"use_speaker_boost\":true"));
    }

    #[test]
    fn test_voice_settings_serialization_skip_none() {
        let settings = ElevenLabsVoiceSettings {
            stability: Some(0.5),
            similarity_boost: None,
            style: None,
            use_speaker_boost: None,
        };
        let json = serde_json::to_string(&settings).unwrap();
        assert!(json.contains("\"stability\":0.5"));
        assert!(!json.contains("similarity_boost"));
        assert!(!json.contains("style"));
        assert!(!json.contains("use_speaker_boost"));
    }

    #[test]
    fn test_voice_settings_deserialization() {
        let json = r#"{"stability":0.8,"similarity_boost":0.6}"#;
        let settings: ElevenLabsVoiceSettings = serde_json::from_str(json).unwrap();
        assert_eq!(settings.stability, Some(0.8));
        assert_eq!(settings.similarity_boost, Some(0.6));
        assert!(settings.style.is_none());
        assert!(settings.use_speaker_boost.is_none());
    }

    // -----------------------------------------------------------------------
    // Input params tests
    // -----------------------------------------------------------------------

    #[test]
    fn test_settings_default_to_unset() {
        let service = ElevenLabsTTSService::new("key", "voice");
        assert!(service.config.voice_settings.stability.is_none());
        assert!(service.config.optimize_streaming_latency.is_none());
        assert!(service.config.language_code.is_none());
        assert!(service.chunk_length_schedule.is_none());
    }

    #[test]
    fn test_ws_with_every_setting() {
        let service = ElevenLabsTTSService::new("key", "voice")
            .with_stability(0.9)
            .with_similarity_boost(0.8)
            .with_style(0.5)
            .with_use_speaker_boost(true)
            .with_optimize_streaming_latency(3)
            .with_language_code("en")
            .with_chunk_length_schedule(vec![50]);
        assert_eq!(service.config.voice_settings.stability, Some(0.9));
        assert_eq!(service.config.voice_settings.similarity_boost, Some(0.8));
        assert_eq!(service.config.voice_settings.style, Some(0.5));
        assert_eq!(service.config.voice_settings.use_speaker_boost, Some(true));
        assert_eq!(service.config.optimize_streaming_latency, Some(3));
        assert_eq!(service.config.language_code, Some("en".to_string()));
        let init = serde_json::to_value(service.context_init("ctx")).unwrap();
        assert_eq!(
            init,
            serde_json::json!({
                "text": " ",
                "context_id": "ctx",
                "voice_settings": {"stability": 0.9, "similarity_boost": 0.8, "style": 0.5,
                    "use_speaker_boost": true},
                "generation_config": {"chunk_length_schedule": [50]},
            })
        );
    }

    #[test]
    fn test_http_with_several_settings() {
        let service = ElevenLabsHttpTTSService::new("key", "voice")
            .with_stability(0.6)
            .with_optimize_streaming_latency(2)
            .with_language_code("fr");
        assert_eq!(service.config.voice_settings.stability, Some(0.6));
        assert_eq!(service.config.optimize_streaming_latency, Some(2));
        assert_eq!(service.config.language_code, Some("fr".to_string()));
    }

    // -----------------------------------------------------------------------
    // WebSocket URL construction tests
    // -----------------------------------------------------------------------

    #[test]
    fn test_ws_url_basic() {
        let service = ElevenLabsTTSService::new("test-key", "test-voice-id");
        let url = String::from(service.build_ws_url().unwrap());
        assert!(url.contains("/multi-stream-input?"));
        assert!(url.contains("model_id=eleven_turbo_v2_5"));
        assert!(url.contains("output_format=pcm_24000"));
        // API key is sent via header, not in the URL
        assert!(!url.contains("xi-api-key"));
    }

    #[test]
    fn test_ws_url_uses_multi_stream_input() {
        let service = ElevenLabsTTSService::new("key", "voice-id");
        let url = String::from(service.build_ws_url().unwrap());
        assert!(
            url.contains("/multi-stream-input"),
            "URL should use multi-stream-input endpoint, got: {url}"
        );
        assert!(
            !url.contains("/stream-input?"),
            "URL should NOT use old stream-input endpoint"
        );
    }

    #[test]
    fn test_ws_url_with_latency_optimization() {
        let service =
            ElevenLabsTTSService::new("key", "voice-123").with_optimize_streaming_latency(3);
        let url = String::from(service.build_ws_url().unwrap());
        assert!(url.contains("optimize_streaming_latency=3"));
    }

    #[test]
    fn test_ws_url_with_language_code() {
        let service = ElevenLabsTTSService::new("key", "voice-123").with_language_code("es");
        let url = String::from(service.build_ws_url().unwrap());
        assert!(url.contains("language_code=es"));
    }

    #[test]
    fn test_ws_url_with_custom_model_and_format() {
        let service = ElevenLabsTTSService::new("key", "voice-abc")
            .with_model("eleven_flash_v2_5")
            .with_output_format(ElevenLabsOutputFormat::Pcm16000);
        let url = String::from(service.build_ws_url().unwrap());
        assert!(url.contains("model_id=eleven_flash_v2_5"));
        assert!(url.contains("output_format=pcm_16000"));
    }

    #[test]
    fn test_ws_url_with_custom_base_url() {
        let service = ElevenLabsTTSService::new("key", "voice").with_ws_url("wss://custom.api.com");
        let url = String::from(service.build_ws_url().unwrap());
        assert!(url.starts_with("wss://custom.api.com/v1/text-to-speech/"));
    }

    #[test]
    fn test_ws_url_no_api_key_in_url() {
        // API key should be sent via header, not embedded in URL
        let service = ElevenLabsTTSService::new("secret-key", "voice");
        let url = String::from(service.build_ws_url().unwrap());
        assert!(!url.contains("secret-key"));
        assert!(!url.contains("xi-api-key"));
        assert!(!url.contains("authorization"));
    }

    // -----------------------------------------------------------------------
    // Multi-context WebSocket message serialization tests
    // -----------------------------------------------------------------------

    #[test]
    fn test_ws_context_init_serialization() {
        let init = ElevenLabsWsContextInit {
            text: " ",
            context_id: "ctx-123",
            voice_settings: None,
            generation_config: None,
        };
        let json = serde_json::to_string(&init).unwrap();
        assert!(json.contains("\"text\":\" \""));
        assert!(json.contains("\"context_id\":\"ctx-123\""));
        assert!(!json.contains("voice_settings"));
    }

    #[test]
    fn test_ws_context_init_with_voice_settings() {
        let settings = ElevenLabsVoiceSettings {
            stability: Some(0.5),
            similarity_boost: Some(0.7),
            style: None,
            use_speaker_boost: Some(true),
        };
        let init = ElevenLabsWsContextInit {
            text: " ",
            context_id: "ctx-456",
            voice_settings: Some(&settings),
            generation_config: None,
        };
        let json = serde_json::to_string(&init).unwrap();
        assert!(json.contains("\"voice_settings\""));
        assert!(json.contains("\"stability\":0.5"));
        assert!(json.contains("\"similarity_boost\":0.7"));
        assert!(json.contains("\"use_speaker_boost\":true"));
        assert!(!json.contains("\"style\""));
    }

    #[test]
    fn test_ws_text_serialization() {
        let text_msg = ElevenLabsWsText {
            text: "Hello world",
            context_id: "ctx-789",
        };
        let json = serde_json::to_string(&text_msg).unwrap();
        assert!(json.contains("\"text\":\"Hello world\""));
        assert!(json.contains("\"context_id\":\"ctx-789\""));
    }

    #[test]
    fn test_ws_flush_serialization() {
        let flush = ElevenLabsWsFlush::new("ctx-abc");
        let json = serde_json::to_string(&flush).unwrap();
        assert!(json.contains("\"text\":\" \""));
        assert!(json.contains("\"context_id\":\"ctx-abc\""));
        assert!(json.contains("\"flush\":true"));
    }

    #[test]
    fn test_ws_close_context_serialization() {
        let close = ElevenLabsWsCloseContext {
            context_id: "ctx-cancel",
            close_context: true,
        };
        let json = serde_json::to_string(&close).unwrap();
        assert!(json.contains("\"context_id\":\"ctx-cancel\""));
        assert!(json.contains("\"close_context\":true"));
    }

    #[test]
    fn test_ws_close_socket_serialization() {
        let close = ElevenLabsWsCloseSocket { close_socket: true };
        let json = serde_json::to_string(&close).unwrap();
        assert_eq!(json, r#"{"close_socket":true}"#);
    }

    // -----------------------------------------------------------------------
    // WebSocket response deserialization tests
    // -----------------------------------------------------------------------

    #[test]
    fn test_ws_response_audio_chunk() {
        let json = r#"{"audio":"SGVsbG8=","isFinal":false,"contextId":"ctx-123"}"#;
        let response: ElevenLabsWsResponse = serde_json::from_str(json).unwrap();
        // The base64 payload is read in place, not copied out of the message.
        assert!(matches!(response.audio, Some(Cow::Borrowed("SGVsbG8="))));
        assert_eq!(response.is_final, Some(false));
        assert_eq!(response.context_id.as_deref(), Some("ctx-123"));
        assert!(response.error.is_none());
    }

    #[test]
    fn test_ws_response_final_message() {
        for json in [
            r#"{"audio":"","isFinal":true,"contextId":"ctx-456"}"#,
            r#"{"audio":null,"isFinal":true,"contextId":"ctx-456"}"#,
        ] {
            let response: ElevenLabsWsResponse = serde_json::from_str(json).unwrap();
            assert_eq!(response.is_final, Some(true));
            assert_eq!(response.context_id.as_deref(), Some("ctx-456"));
        }
    }

    #[test]
    fn test_ws_response_error() {
        let json = r#"{"error":"Invalid API key"}"#;
        let response: ElevenLabsWsResponse = serde_json::from_str(json).unwrap();
        assert_eq!(response.error, Some("Invalid API key".to_string()));
        assert!(response.audio.is_none());
        assert!(response.context_id.is_none());
    }

    #[test]
    fn test_ws_response_minimal() {
        // Server may send messages with only some fields.
        let json = r#"{}"#;
        let response: ElevenLabsWsResponse = serde_json::from_str(json).unwrap();
        assert!(response.audio.is_none());
        assert!(response.is_final.is_none());
        assert!(response.context_id.is_none());
        assert!(response.error.is_none());
    }

    #[test]
    fn test_ws_response_with_context_id() {
        let json = r#"{"audio":"AQID","isFinal":false,"contextId":"elevenlabs-ctx-42"}"#;
        let response: ElevenLabsWsResponse = serde_json::from_str(json).unwrap();
        assert_eq!(response.context_id.as_deref(), Some("elevenlabs-ctx-42"));
        // A string with escapes cannot be borrowed but still parses.
        let json = r#"{"audio":"AQI\/","contextId":"ctx"}"#;
        let response: ElevenLabsWsResponse = serde_json::from_str(json).unwrap();
        assert_eq!(response.audio.as_deref(), Some("AQI/"));
    }

    // -----------------------------------------------------------------------
    // HTTP request serialization tests
    // -----------------------------------------------------------------------

    #[test]
    fn test_http_request_serialization_basic() {
        let request = ElevenLabsHttpRequest {
            text: "Hello world",
            model_id: "eleven_turbo_v2_5",
            voice_settings: None,
            language_code: None,
        };
        let json = serde_json::to_string(&request).unwrap();
        assert!(json.contains("\"text\":\"Hello world\""));
        assert!(json.contains("\"model_id\":\"eleven_turbo_v2_5\""));
        assert!(!json.contains("voice_settings"));
        assert!(!json.contains("language_code"));
    }

    #[test]
    fn test_http_request_serialization_full() {
        let settings = ElevenLabsVoiceSettings {
            stability: Some(0.5),
            similarity_boost: Some(0.7),
            style: Some(0.3),
            use_speaker_boost: Some(false),
        };
        let request = ElevenLabsHttpRequest {
            text: "Hello",
            model_id: "eleven_flash_v2_5",
            voice_settings: Some(&settings),
            language_code: Some("en"),
        };
        let json = serde_json::to_string(&request).unwrap();
        assert!(json.contains("\"model_id\":\"eleven_flash_v2_5\""));
        assert!(json.contains("\"voice_settings\""));
        assert!(json.contains("\"stability\":0.5"));
        assert!(json.contains("\"language_code\":\"en\""));
    }

    // -----------------------------------------------------------------------
    // Voice settings builder helper tests
    // -----------------------------------------------------------------------

    #[test]
    fn test_ws_build_voice_settings_none_when_empty() {
        let service = ElevenLabsTTSService::new("key", "voice");
        assert!(service.config.voice_settings().is_none());
    }

    #[test]
    fn test_ws_build_voice_settings_present_when_set() {
        let service = ElevenLabsTTSService::new("key", "voice").with_stability(0.5);
        let vs = service.config.voice_settings();
        assert!(vs.is_some());
        assert_eq!(vs.unwrap().stability, Some(0.5));
    }

    #[test]
    fn test_http_build_voice_settings_none_when_empty() {
        let service = ElevenLabsHttpTTSService::new("key", "voice");
        assert!(service.config.voice_settings().is_none());
    }

    #[test]
    fn test_http_build_voice_settings_present_when_set() {
        let service = ElevenLabsHttpTTSService::new("key", "voice")
            .with_similarity_boost(0.9)
            .with_use_speaker_boost(true);
        let vs = service.config.voice_settings();
        assert!(vs.is_some());
        let vs = vs.unwrap();
        assert_eq!(vs.similarity_boost, Some(0.9));
        assert_eq!(vs.use_speaker_boost, Some(true));
    }

    // -----------------------------------------------------------------------
    // Output format parsing tests
    // -----------------------------------------------------------------------

    #[test]
    fn test_sample_rate_from_output_format_pcm_8000() {
        let format: ElevenLabsOutputFormat = "pcm_8000".parse().unwrap();
        assert_eq!(format.sample_rate(), 8000);
        assert_eq!(format.encoding(), ElevenLabsAudioEncoding::PcmS16le);
        assert_eq!(format.to_string(), "pcm_8000");
    }

    #[test]
    fn test_sample_rate_from_output_format_pcm_16000() {
        let format: ElevenLabsOutputFormat = "pcm_16000".parse().unwrap();
        assert_eq!(format.sample_rate(), 16000);
        assert_eq!(format.encoding(), ElevenLabsAudioEncoding::PcmS16le);
        assert_eq!(format.to_string(), "pcm_16000");
    }

    #[test]
    fn test_sample_rate_from_output_format_pcm_22050() {
        let format: ElevenLabsOutputFormat = "pcm_22050".parse().unwrap();
        assert_eq!(format.sample_rate(), 22050);
        assert_eq!(format.encoding(), ElevenLabsAudioEncoding::PcmS16le);
        assert_eq!(format.to_string(), "pcm_22050");
    }

    #[test]
    fn test_sample_rate_from_output_format_pcm_24000() {
        let format: ElevenLabsOutputFormat = "pcm_24000".parse().unwrap();
        assert_eq!(format.sample_rate(), 24000);
        assert_eq!(format.encoding(), ElevenLabsAudioEncoding::PcmS16le);
        assert_eq!(format.to_string(), "pcm_24000");
    }

    #[test]
    fn test_sample_rate_from_output_format_pcm_44100() {
        let format: ElevenLabsOutputFormat = "pcm_44100".parse().unwrap();
        assert_eq!(format.sample_rate(), 44100);
        assert_eq!(format.encoding(), ElevenLabsAudioEncoding::PcmS16le);
        assert_eq!(format.to_string(), "pcm_44100");
    }

    #[test]
    fn test_output_format_that_is_not_pcm_is_rejected() {
        // MP3 cannot be delivered as raw PCM frames, so it is not accepted.
        assert!("mp3_44100".parse::<ElevenLabsOutputFormat>().is_err());
    }

    #[test]
    fn mulaw_output_is_delivered_as_pcm() {
        let format: ElevenLabsOutputFormat = "ulaw_8000".parse().unwrap();
        assert_eq!(format.sample_rate(), 8000);
        assert_eq!(format.encoding(), ElevenLabsAudioEncoding::Mulaw);
        assert_eq!(format.frame_bytes(), 160);
        assert_eq!(ElevenLabsOutputFormat::Pcm8000.frame_bytes(), 320);
        // 0xFF is mu-law silence.
        assert_eq!(format.into_pcm(vec![0xFF, 0xFF]), [0, 0, 0, 0]);
        assert_eq!(ElevenLabsOutputFormat::Pcm8000.into_pcm(vec![1, 2]), [1, 2]);
    }

    #[test]
    fn audio_is_decoded_into_frame_sized_chunks() {
        let engine = &base64::engine::general_purpose::STANDARD;
        // Chunk sizes that do and do not divide into base64 quanta.
        for (length, chunk) in [
            (0usize, 320),
            (5, 320),
            (320, 320),
            (1000, 320),
            (960, 160),
            (961, 7),
        ] {
            let audio: Vec<u8> = (0..length).map(|i| i as u8).collect();
            let chunks = decode_chunks(&engine.encode(&audio), chunk).unwrap();
            assert_eq!(
                chunks.concat(),
                audio,
                "{length} bytes in chunks of {chunk}"
            );
            assert_eq!(chunks.len(), length.div_ceil(chunk));
            if let Some((_, full)) = chunks.split_last() {
                assert!(full.iter().all(|part| part.len() == chunk));
            }
        }
        assert!(decode_chunks("not base64!", 320).is_err());
    }

    #[test]
    fn websocket_and_http_requests_share_the_configured_settings() {
        let ws = ElevenLabsTTSService::new("key", "voice id")
            .with_output_format(ElevenLabsOutputFormat::Ulaw8000)
            .with_stability(0.4)
            .with_optimize_streaming_latency(2);
        let http = ElevenLabsHttpTTSService::new("key", "voice id")
            .with_output_format(ElevenLabsOutputFormat::Ulaw8000)
            .with_stability(0.4)
            .with_optimize_streaming_latency(2);
        assert_eq!(
            serde_json::to_value(ws.config.voice_settings()).unwrap(),
            serde_json::to_value(http.config.voice_settings()).unwrap()
        );
        assert_eq!(
            http.build_url().unwrap().as_str(),
            "https://api.elevenlabs.io/v1/text-to-speech/voice%20id/stream\
             ?output_format=ulaw_8000&optimize_streaming_latency=2"
        );
        assert_eq!(
            ws.build_ws_url().unwrap().as_str(),
            "wss://api.elevenlabs.io/v1/text-to-speech/voice%20id/multi-stream-input\
             ?model_id=eleven_turbo_v2_5&output_format=ulaw_8000&auto_mode=true\
             &inactivity_timeout=180&optimize_streaming_latency=2"
        );
        assert!(matches!(
            ws.with_ws_url("not a url").build_ws_url(),
            Err(ServiceError::Config(_))
        ));
    }

    // -----------------------------------------------------------------------
    // Debug / Display trait tests
    // -----------------------------------------------------------------------

    #[test]
    fn test_ws_debug_format() {
        let service = ElevenLabsTTSService::new("key", "voice-123").with_model("eleven_flash_v2_5");
        let debug_str = format!("{:?}", service);
        assert!(debug_str.contains("ElevenLabsTTSService"));
        assert!(debug_str.contains("voice-123"));
        assert!(debug_str.contains("eleven_flash_v2_5"));
    }

    #[test]
    fn test_ws_display_format() {
        let service = ElevenLabsTTSService::new("key", "voice");
        let display_str = format!("{}", service);
        assert_eq!(display_str, "ElevenLabsTTSService");
    }

    #[test]
    fn test_http_debug_format() {
        let service =
            ElevenLabsHttpTTSService::new("key", "voice-456").with_model("eleven_turbo_v2_5");
        let debug_str = format!("{:?}", service);
        assert!(debug_str.contains("ElevenLabsHttpTTSService"));
        assert!(debug_str.contains("voice-456"));
        assert!(debug_str.contains("eleven_turbo_v2_5"));
    }

    #[test]
    fn test_http_display_format() {
        let service = ElevenLabsHttpTTSService::new("key", "voice");
        let display_str = format!("{}", service);
        assert_eq!(display_str, "ElevenLabsHttpTTSService");
    }

    // -----------------------------------------------------------------------
    // AIService trait tests
    // -----------------------------------------------------------------------

    #[test]
    fn test_ws_ai_service_model() {
        let service = ElevenLabsTTSService::new("key", "voice").with_model("eleven_flash_v2_5");
        assert_eq!(AIService::model(&service), Some("eleven_flash_v2_5"));
    }

    #[test]
    fn test_http_ai_service_model() {
        let service = ElevenLabsHttpTTSService::new("key", "voice");
        assert_eq!(AIService::model(&service), Some("eleven_turbo_v2_5"));
    }

    // -----------------------------------------------------------------------
    // Processor trait tests
    // -----------------------------------------------------------------------

    #[test]
    fn test_ws_processor_name() {
        let service = ElevenLabsTTSService::new("key", "voice");
        assert_eq!(Processor::name(&service), "ElevenLabsTTSService");
    }

    #[test]
    fn test_http_processor_name() {
        let service = ElevenLabsHttpTTSService::new("key", "voice");
        assert_eq!(Processor::name(&service), "ElevenLabsHttpTTSService");
    }

    // -----------------------------------------------------------------------
    // WebSocket run_tts without connection (error case)
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn test_ws_run_tts_without_connection() {
        // Nothing listens on this port, so the connection cannot be opened.
        let mut service = ElevenLabsTTSService::new("key", "voice").with_ws_url("ws://127.0.0.1:1");
        let error = service.run_tts("Hello").await.unwrap_err();
        assert!(matches!(error, TtsError::Service(ServiceError::Connect(_))));
        assert_eq!(
            error.category(),
            crate::utils::errors::ErrorCategory::Connectivity
        );
    }

    #[tokio::test]
    async fn test_http_run_tts_reports_request_failure() {
        let mut service =
            ElevenLabsHttpTTSService::new("key", "voice").with_base_url("http://127.0.0.1:1");
        assert!(matches!(
            service.run_tts("Hello").await,
            Err(TtsError::Service(ServiceError::Request(_)))
        ));
        assert!(service.last_metrics.is_none());
    }

    // -----------------------------------------------------------------------
    // Metrics test
    // -----------------------------------------------------------------------

    #[test]
    fn test_metrics_fields() {
        let metrics = TTSMetrics {
            ttfb_ms: 150.5,
            character_count: 42,
        };
        assert_eq!(metrics.ttfb_ms, 150.5);
        assert_eq!(metrics.character_count, 42);
    }

    #[test]
    fn test_ws_initial_metrics_none() {
        let service = ElevenLabsTTSService::new("key", "voice");
        assert!(service.last_metrics.is_none());
    }

    #[test]
    fn test_http_initial_metrics_none() {
        let service = ElevenLabsHttpTTSService::new("key", "voice");
        assert!(service.last_metrics.is_none());
    }

    // -----------------------------------------------------------------------
    // Context ID generation test
    // -----------------------------------------------------------------------

    #[test]
    fn test_context_id_generation() {
        let id1 = generate_context_id();
        let id2 = generate_context_id();
        assert!(id1.starts_with("elevenlabs-ctx-"));
        assert!(id2.starts_with("elevenlabs-ctx-"));
        assert_ne!(id1, id2);
    }

    // -----------------------------------------------------------------------
    // Default constants tests
    // -----------------------------------------------------------------------

    #[test]
    fn test_ws_default_constants() {
        assert_eq!(ElevenLabsTTSService::DEFAULT_MODEL, "eleven_turbo_v2_5");
        assert_eq!(
            ElevenLabsTTSService::DEFAULT_OUTPUT_FORMAT.as_str(),
            "pcm_24000"
        );
        assert_eq!(
            ElevenLabsTTSService::DEFAULT_WS_BASE_URL,
            "wss://api.elevenlabs.io"
        );
    }

    #[test]
    fn test_http_default_constants() {
        assert_eq!(ElevenLabsHttpTTSService::DEFAULT_MODEL, "eleven_turbo_v2_5");
        assert_eq!(
            ElevenLabsHttpTTSService::DEFAULT_OUTPUT_FORMAT.as_str(),
            "pcm_24000"
        );
        assert_eq!(
            ElevenLabsHttpTTSService::DEFAULT_BASE_URL,
            "https://api.elevenlabs.io"
        );
    }
}

#[cfg(test)]
mod pronunciation_tests {
    use super::*;

    #[tokio::test]
    async fn websocket_model_and_ssml_setting_control_ipa_markup() {
        let service = ElevenLabsTTSService::new("local", "voice");
        let transforms = service.text_transforms();
        transforms
            .add_pronunciations("*", [("test", "tɛst")])
            .unwrap();
        let markup = "<phoneme alphabet=\"ipa\" ph=\"tɛst\">TEST</phoneme>";
        assert!(!service
            .build_ws_url()
            .unwrap()
            .as_str()
            .contains("enable_ssml_parsing"));
        let service = service.with_model("eleven_flash_v2");
        assert_eq!(
            transforms
                .prepare("TEST", "sentence")
                .await
                .unwrap()
                .as_deref(),
            Some("TEST")
        );
        let service = service.with_enable_ssml_parsing(true);
        assert!(service
            .build_ws_url()
            .unwrap()
            .as_str()
            .contains("&enable_ssml_parsing=true"));
        assert_eq!(
            transforms
                .prepare("TEST", "sentence")
                .await
                .unwrap()
                .as_deref(),
            Some(markup)
        );
        let service = service.with_model("eleven_turbo_v2_5");
        assert_eq!(
            transforms
                .prepare("TEST", "sentence")
                .await
                .unwrap()
                .as_deref(),
            Some("TEST")
        );
        let service = service
            .with_enable_ssml_parsing(false)
            .with_model("eleven_turbo_v2");
        assert!(service
            .build_ws_url()
            .unwrap()
            .as_str()
            .contains("&enable_ssml_parsing=false"));
        assert_eq!(
            transforms
                .prepare("TEST", "sentence")
                .await
                .unwrap()
                .as_deref(),
            Some("TEST")
        );
    }
}

#[cfg(test)]
mod connection_tests {
    use super::*;
    use crate::frames::{
        InterruptionFrame, LLMFullResponseEndFrame, LLMFullResponseStartFrame, StartFrame,
        TextFrame,
    };
    use serde_json::{json, Value};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::mpsc;
    use tokio::time::timeout;
    use tokio_tungstenite::{accept_async, WebSocketStream};
    use tokio_util::sync::CancellationToken;

    type Peer = WebSocketStream<TcpStream>;

    async fn accept(listener: &TcpListener) -> Peer {
        accept_async(listener.accept().await.unwrap().0)
            .await
            .unwrap()
    }

    async fn receive(peer: &mut Peer) -> Value {
        let text = peer.next().await.unwrap().unwrap().into_text().unwrap();
        serde_json::from_str(&text).unwrap()
    }

    /// Read the three messages that open, fill and flush a one-shot context.
    async fn one_shot(peer: &mut Peer, text: &str) -> Value {
        let init = receive(peer).await;
        assert_eq!(init["text"], " ");
        assert_eq!(receive(peer).await["text"], text);
        assert_eq!(receive(peer).await["flush"], true);
        init["context_id"].clone()
    }

    async fn reply(peer: &mut Peer, message: Value) {
        peer.send(WsMessage::Text(message.to_string()))
            .await
            .unwrap();
    }

    fn audio(context: &Value, pcm: &[u8]) -> Value {
        json!({"contextId": context,
            "audio": base64::engine::general_purpose::STANDARD.encode(pcm)})
    }

    struct Harness {
        tts: ElevenLabsTTSService,
        ctx: ProcessorContext,
        out: mpsc::UnboundedReceiver<FrameEnum>,
        errors: mpsc::UnboundedReceiver<FrameEnum>,
    }

    impl Harness {
        fn new(address: std::net::SocketAddr) -> Self {
            let (down, out) = mpsc::unbounded_channel();
            let (up, errors) = mpsc::unbounded_channel();
            Self {
                tts: ElevenLabsTTSService::new("key", "voice")
                    .with_ws_url(format!("ws://{address}")),
                ctx: ProcessorContext::new(down, up, CancellationToken::new(), 1),
                out,
                errors,
            }
        }

        async fn connected(listener: &TcpListener) -> (Self, Peer) {
            let mut harness = Self::new(listener.local_addr().unwrap());
            let (peer, ()) =
                tokio::join!(accept(listener), harness.send(StartFrame::default().into()));
            (harness, peer)
        }

        async fn send(&mut self, frame: FrameEnum) {
            self.tts
                .process(frame, FrameDirection::Downstream, &self.ctx)
                .await;
        }

        /// The next audio or end-of-context frame, skipping everything else.
        async fn speech(&mut self) -> FrameEnum {
            loop {
                let frame = self.out.recv().await.unwrap();
                if matches!(
                    frame,
                    FrameEnum::OutputAudioRaw(_) | FrameEnum::TTSStopped(_)
                ) {
                    return frame;
                }
            }
        }

        async fn pcm(&mut self) -> Vec<u8> {
            match self.speech().await {
                FrameEnum::OutputAudioRaw(frame) => frame.audio.audio,
                other => panic!("expected audio, got {other:?}"),
            }
        }

        async fn stopped(&mut self) -> Value {
            match self.speech().await {
                FrameEnum::TTSStopped(frame) => json!(frame.context_id),
                other => panic!("expected the end of a context, got {other:?}"),
            }
        }
    }

    #[tokio::test]
    async fn audio_is_delivered_for_every_live_context_and_dropped_for_closed_ones() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let (mut harness, mut peer) = Harness::connected(&listener).await;
        timeout(Duration::from_secs(5), async {
            harness.send(TextFrame::new("one").into()).await;
            let first = one_shot(&mut peer, "one").await;
            harness.send(TextFrame::new("two").into()).await;
            let second = one_shot(&mut peer, "two").await;
            assert_ne!(first, second);

            // Both contexts are live, so audio for either one is delivered.
            reply(&mut peer, audio(&first, &[1, 1])).await;
            reply(&mut peer, audio(&second, &[2, 2])).await;
            assert_eq!(harness.pcm().await, [1, 1]);
            assert_eq!(harness.pcm().await, [2, 2]);

            // The older context ends under its own id, not the newest one.
            reply(&mut peer, json!({"contextId": first, "isFinal": true})).await;
            assert_eq!(harness.stopped().await, first);

            // An interruption closes what is still live. Audio the provider
            // had already queued for it must not reach the pipeline.
            harness.send(InterruptionFrame::new().into()).await;
            assert_eq!(
                receive(&mut peer).await,
                json!({"context_id": second, "close_context": true})
            );
            reply(&mut peer, audio(&second, &[9, 9])).await;

            harness.send(TextFrame::new("three").into()).await;
            let third = one_shot(&mut peer, "three").await;
            let mut last = audio(&third, &[3, 3]);
            last["isFinal"] = true.into();
            reply(&mut peer, last).await;
            assert_eq!(harness.pcm().await, [3, 3]);
            assert_eq!(harness.stopped().await, third);
        })
        .await
        .expect("mock exchange stalled");
    }

    #[tokio::test]
    async fn response_boundaries_pass_through_when_the_provider_is_unreachable() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let address = listener.local_addr().unwrap();
        drop(listener);
        let mut harness = Harness::new(address);
        harness.send(LLMFullResponseStartFrame::new().into()).await;
        assert!(matches!(
            harness.errors.recv().await.unwrap(),
            FrameEnum::Error(error) if !error.fatal
        ));
        assert!(matches!(
            harness.out.try_recv(),
            Ok(FrameEnum::LLMFullResponseStart(_))
        ));
        harness.send(LLMFullResponseEndFrame::new().into()).await;
        assert!(matches!(
            harness.out.try_recv(),
            Ok(FrameEnum::LLMFullResponseEnd(_))
        ));
    }

    #[tokio::test]
    async fn server_close_is_reported_and_the_next_request_reconnects() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let (mut harness, mut peer) = Harness::connected(&listener).await;
        timeout(Duration::from_secs(5), async {
            peer.close(None).await.unwrap();
            drop(peer);
            assert!(matches!(
                harness.errors.recv().await.unwrap(),
                FrameEnum::Error(error) if !error.fatal
            ));
            let (mut peer, ()) = tokio::join!(
                accept(&listener),
                harness.send(TextFrame::new("again").into())
            );
            let context = one_shot(&mut peer, "again").await;
            let mut last = audio(&context, &[4, 4]);
            last["isFinal"] = true.into();
            reply(&mut peer, last).await;
            assert_eq!(harness.pcm().await, [4, 4]);
            assert_eq!(harness.stopped().await, context);
        })
        .await
        .expect("synthesis stalled after the provider closed the socket");
        assert!(harness.errors.try_recv().is_err());
    }

    #[tokio::test]
    async fn dropping_the_service_closes_its_socket() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let (harness, mut peer) = Harness::connected(&listener).await;
        drop(harness);
        timeout(Duration::from_secs(2), async {
            while let Some(Ok(message)) = peer.next().await {
                if message.is_close() {
                    break;
                }
            }
        })
        .await
        .expect("the reader and keepalive tasks outlived the dropped service");
    }

    #[tokio::test]
    async fn one_shot_synthesis_reuses_its_connection_and_times_first_audio() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let mut tts = ElevenLabsTTSService::new("key", "voice")
            .with_ws_url(format!("ws://{}", listener.local_addr().unwrap()));
        // The provider accepts a single connection and serves both requests on it.
        let provider = async {
            let mut peer = accept(&listener).await;
            for text in ["first", "second"] {
                let context = one_shot(&mut peer, text).await;
                tokio::time::sleep(Duration::from_millis(60)).await;
                reply(&mut peer, audio(&context, &[5, 5])).await;
                tokio::time::sleep(Duration::from_millis(150)).await;
                reply(&mut peer, json!({"contextId": context, "isFinal": true})).await;
            }
            peer
        };
        let client = async {
            for text in ["first", "second"] {
                let started = Instant::now();
                let frames = tts.run_tts(text).await.unwrap();
                let total = started.elapsed().as_secs_f64() * 1000.0;
                assert!(matches!(
                    frames.as_slice(),
                    [
                        FrameEnum::TTSStarted(_),
                        FrameEnum::OutputAudioRaw(_),
                        FrameEnum::TTSStopped(_)
                    ]
                ));
                let metrics = tts.last_metrics.unwrap();
                assert_eq!(metrics.character_count, text.len());
                // First audio arrived well before the utterance completed.
                assert!(metrics.ttfb_ms >= 50.0, "{metrics:?}");
                assert!(total - metrics.ttfb_ms >= 100.0, "{metrics:?} of {total}");
            }
        };
        timeout(Duration::from_secs(5), async {
            tokio::join!(provider, client)
        })
        .await
        .expect("one-shot synthesis stalled");
    }

    #[tokio::test]
    async fn provider_errors_are_reported_upstream_only_for_live_contexts() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let (mut harness, mut peer) = Harness::connected(&listener).await;
        timeout(Duration::from_secs(5), async {
            harness.send(TextFrame::new("one").into()).await;
            let context = one_shot(&mut peer, "one").await;
            reply(
                &mut peer,
                json!({"contextId": "closed-long-ago", "error": "stale"}),
            )
            .await;
            reply(&mut peer, json!({"contextId": context, "error": "quota"})).await;
            match harness.errors.recv().await.unwrap() {
                FrameEnum::Error(error) => {
                    assert!(!error.fatal);
                    assert_eq!(error.error, "ElevenLabs error: provider error: quota");
                }
                other => panic!("expected an error frame, got {other:?}"),
            }
        })
        .await
        .expect("mock exchange stalled");
        assert!(harness.errors.try_recv().is_err());
    }

    #[tokio::test]
    async fn http_status_failures_are_typed_and_categorized() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let mut tts = ElevenLabsHttpTTSService::new("key", "voice")
            .with_base_url(format!("http://{}", listener.local_addr().unwrap()));
        let provider = async {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = [0u8; 4096];
            let _ = stream.read(&mut request).await.unwrap();
            stream
                .write_all(
                    b"HTTP/1.1 401 Unauthorized\r\nContent-Length: 7\r\nConnection: close\r\n\r\nbad key",
                )
                .await
                .unwrap();
        };
        let (error, ()) = tokio::join!(tts.run_tts("hello"), provider);
        match error.unwrap_err() {
            TtsError::Service(ServiceError::Http {
                status,
                category,
                body,
            }) => {
                assert_eq!(status, 401);
                assert_eq!(
                    category,
                    crate::utils::errors::ErrorCategory::from_http_status(401)
                );
                assert_eq!(body, "bad key");
            }
            other => panic!("expected an HTTP status error, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn http_synthesis_stops_waiting_when_interrupted() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let address = listener.local_addr().unwrap();
        // Accepts the request and never answers it.
        let silent = tokio::spawn(async move {
            let connection = listener.accept().await.unwrap();
            tokio::time::sleep(Duration::from_secs(60)).await;
            drop(connection);
        });
        let mut tts = ElevenLabsHttpTTSService::new("key", "voice")
            .with_base_url(format!("http://{address}"));
        let (down, _out) = mpsc::unbounded_channel();
        let (up, _errors) = mpsc::unbounded_channel();
        let ctx = ProcessorContext::new(down, up, CancellationToken::new(), 1);
        let interruption = ctx.interruption_token().clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(100)).await;
            interruption.cancel();
        });
        timeout(
            Duration::from_secs(2),
            tts.process(
                TextFrame::new("hello").into(),
                FrameDirection::Downstream,
                &ctx,
            ),
        )
        .await
        .expect("the service kept waiting for the provider after the interruption");
        silent.abort();
    }
}
