// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! Cartesia text-to-speech service implementations.
//!
//! Provides two TTS service variants:
//!
//! - [`CartesiaTTSService`]: WebSocket-based streaming TTS with low latency and
//!   incremental audio delivery. Connects to `wss://api.cartesia.ai/tts/websocket`
//!   and streams audio chunks as they are generated.
//!
//! - [`CartesiaHttpTTSService`]: HTTP-based TTS using `POST /tts/bytes`. Simpler
//!   integration but higher latency since it waits for the complete audio response.
//!
//! # Example
//!
//! ```no_run
//! use pipecat::services::cartesia::{CartesiaHttpTTSService, CartesiaTTSService};
//! use pipecat::services::{TTSService, TtsError};
//!
//! # async fn example() -> Result<(), TtsError> {
//! // HTTP-based (simpler, higher latency)
//! let mut http_tts = CartesiaHttpTTSService::new("your-api-key", "voice-id-here");
//! let frames = http_tts.run_tts("Hello, world!").await?;
//!
//! // WebSocket-based (streaming, lower latency). The connection opens on the
//! // first request and is reused by later ones.
//! let mut ws_tts = CartesiaTTSService::new("your-api-key", "voice-id-here");
//! let frames = ws_tts.run_tts("Hello, world!").await?;
//! # Ok(())
//! # }
//! ```

use std::borrow::Cow;
use std::collections::VecDeque;
use std::fmt;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use base64::Engine;
use futures_util::stream::{SplitSink, SplitStream};
use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;
use tokio_tungstenite::tungstenite::Error as WsError;
use tokio_tungstenite::tungstenite::Message as WsMessage;

use tracing;

use crate::frames::frame_enum::FrameEnum;
use crate::frames::{
    AggregatedTextFrame, AggregatedTextProgressFrame, MetricsFrame, OutputAudioRawFrame,
    TTSAudioRawFrame, TTSStartedFrame, TTSStoppedFrame,
};
use crate::metrics::{MetricRecord, TTFBMetricsData};
use crate::processors::processor::{Processor, ProcessorContext, ProcessorWeight};
use crate::processors::FrameDirection;
use crate::services::shared::tts_text::{
    PronunciationProvider, SpeechProgressMap, TtsTextTransforms,
};
use crate::services::{
    collect_utterance, connect_ws, endpoint_url, lock, AIService, Collected, ServiceError,
    TTSMetrics, TTSService, TaskGuard, TtsBinding, TtsError, TtsOutputs, WsStream,
};
use crate::utils::base_object::obj_id;

/// Generate a unique context ID using the shared utility.
fn generate_context_id() -> String {
    crate::utils::helpers::generate_unique_id("cartesia-ctx")
}

/// How long a one-shot synthesis may take before it is abandoned.
const ONE_SHOT_TIMEOUT: Duration = Duration::from_secs(30);
/// How long the reader may take to observe a close the service requested.
const CLOSE_GRACE: Duration = Duration::from_secs(5);

// ---------------------------------------------------------------------------
// Configuration types
// ---------------------------------------------------------------------------

/// Voice speed presets for non-Sonic-3 models.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum CartesiaSpeed {
    Slow,
    Normal,
    Fast,
}

/// Sample encoding of the audio Cartesia returns.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum CartesiaEncoding {
    /// Signed 16-bit little-endian PCM.
    #[serde(rename = "pcm_s16le")]
    PcmS16le,
    /// 32-bit little-endian float PCM.
    #[serde(rename = "pcm_f32le")]
    PcmF32le,
    /// 8-bit G.711 mu-law.
    #[serde(rename = "pcm_mulaw")]
    PcmMulaw,
    /// 8-bit G.711 A-law.
    #[serde(rename = "pcm_alaw")]
    PcmAlaw,
}

/// Container wrapped around the audio Cartesia returns.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum CartesiaContainer {
    Raw,
    Wav,
    Mp3,
}

/// Generation configuration for Sonic-3 models.
///
/// Sonic-3 interprets these parameters as guidance for natural speech synthesis.
/// Test against your content for best results.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GenerationConfig {
    /// Volume multiplier. Valid range: [0.5, 2.0]. Default is 1.0.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub volume: Option<f64>,
    /// Speed multiplier. Valid range: [0.6, 1.5]. Default is 1.0.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub speed: Option<f64>,
    /// Emotion string to guide the emotional tone (e.g., "neutral", "excited").
    #[serde(skip_serializing_if = "Option::is_none")]
    pub emotion: Option<String>,
}

/// Synthesis settings shared by the WebSocket and HTTP services.
#[derive(Debug, Clone)]
struct CartesiaConfig {
    api_key: String,
    voice_id: String,
    model: String,
    sample_rate: u32,
    encoding: CartesiaEncoding,
    container: CartesiaContainer,
    language: Option<String>,
    cartesia_version: String,
    speed: Option<CartesiaSpeed>,
    emotion: Vec<String>,
    generation_config: Option<GenerationConfig>,
    pronunciation_dict_id: Option<String>,
}

impl CartesiaConfig {
    fn new(api_key: String, voice_id: String, cartesia_version: &str) -> Self {
        Self {
            api_key,
            voice_id,
            model: "sonic-2".to_string(),
            sample_rate: 24000,
            encoding: CartesiaEncoding::PcmS16le,
            container: CartesiaContainer::Raw,
            language: Some("en".to_string()),
            cartesia_version: cartesia_version.to_string(),
            speed: None,
            emotion: Vec::new(),
            generation_config: None,
            pronunciation_dict_id: None,
        }
    }

    fn voice(&self) -> CartesiaVoiceConfig<'_> {
        CartesiaVoiceConfig {
            mode: "id",
            id: &self.voice_id,
            __experimental_controls: (!self.emotion.is_empty()).then_some(
                CartesiaExperimentalControls {
                    emotion: &self.emotion,
                },
            ),
        }
    }

    fn output_format(&self) -> CartesiaOutputFormat {
        CartesiaOutputFormat {
            container: self.container,
            encoding: self.encoding,
            sample_rate: self.sample_rate,
        }
    }

    /// Whether the audio is raw 16-bit PCM, which word alignment requires.
    fn is_raw_pcm16(&self) -> bool {
        self.encoding == CartesiaEncoding::PcmS16le && self.container == CartesiaContainer::Raw
    }

    fn ws_request<'a>(
        &'a self,
        transcript: &'a str,
        context_id: &'a str,
        add_timestamps: bool,
    ) -> CartesiaWsRequest<'a> {
        CartesiaWsRequest {
            transcript,
            continue_transcript: false,
            context_id,
            model_id: &self.model,
            voice: self.voice(),
            output_format: self.output_format(),
            add_timestamps,
            language: self.language.as_deref(),
            speed: self.speed,
            generation_config: self.generation_config.as_ref(),
            pronunciation_dict_id: self.pronunciation_dict_id.as_deref(),
        }
    }

    fn http_request<'a>(&'a self, transcript: &'a str) -> CartesiaHttpRequest<'a> {
        CartesiaHttpRequest {
            model_id: &self.model,
            transcript,
            voice: self.voice(),
            output_format: self.output_format(),
            language: self.language.as_deref(),
            speed: self.speed,
            generation_config: self.generation_config.as_ref(),
            pronunciation_dict_id: self.pronunciation_dict_id.as_deref(),
        }
    }
}

/// Builder methods for the settings both Cartesia services share.
macro_rules! cartesia_builders {
    ($service:ty) => {
        impl $service {
            /// Configure transforms applied to the text sent to Cartesia.
            pub fn text_transforms(&self) -> TtsTextTransforms {
                self.text_transforms.clone()
            }

            /// Builder method: set the TTS model (e.g., "sonic-2", "sonic-3").
            pub fn with_model(mut self, model: impl Into<String>) -> Self {
                self.config.model = model.into();
                self
            }

            /// Builder method: set the voice identifier.
            pub fn with_voice_id(mut self, voice_id: impl Into<String>) -> Self {
                self.config.voice_id = voice_id.into();
                self
            }

            /// Builder method: set the audio sample rate in Hz.
            pub fn with_sample_rate(mut self, sample_rate: u32) -> Self {
                self.config.sample_rate = sample_rate;
                self
            }

            /// Builder method: set the audio sample encoding.
            pub fn with_encoding(mut self, encoding: CartesiaEncoding) -> Self {
                self.config.encoding = encoding;
                self
            }

            /// Builder method: set the audio container format.
            pub fn with_container(mut self, container: CartesiaContainer) -> Self {
                self.config.container = container;
                self
            }

            /// Builder method: set the language code (e.g., "en", "fr", "de").
            pub fn with_language(mut self, language: impl Into<String>) -> Self {
                self.config.language = Some(language.into());
                self
            }

            /// Builder method: set the Cartesia API version string.
            pub fn with_cartesia_version(mut self, version: impl Into<String>) -> Self {
                self.config.cartesia_version = version.into();
                self
            }

            /// Builder method: set the voice speed preset for non-Sonic-3 models.
            pub fn with_speed(mut self, speed: CartesiaSpeed) -> Self {
                self.config.speed = Some(speed);
                self
            }

            /// Builder method: set emotion controls for non-Sonic-3 models.
            pub fn with_emotion(
                mut self,
                emotion: impl IntoIterator<Item = impl Into<String>>,
            ) -> Self {
                self.config.emotion = emotion.into_iter().map(Into::into).collect();
                self
            }

            /// Builder method: set the generation configuration for Sonic-3 models.
            pub fn with_generation_config(mut self, generation_config: GenerationConfig) -> Self {
                self.config.generation_config = Some(generation_config);
                self
            }

            /// Builder method: set the ID of a custom pronunciation dictionary.
            pub fn with_pronunciation_dict_id(mut self, id: impl Into<String>) -> Self {
                self.config.pronunciation_dict_id = Some(id.into());
                self
            }
        }
    };
}

fn encode<T: Serialize>(message: &T) -> Result<String, ServiceError> {
    serde_json::to_string(message).map_err(ServiceError::Encode)
}

// ---------------------------------------------------------------------------
// Wire types (Cartesia protocol)
// ---------------------------------------------------------------------------

/// JSON message sent to the Cartesia WebSocket API.
#[derive(Debug, Serialize)]
struct CartesiaWsRequest<'a> {
    transcript: &'a str,
    #[serde(rename = "continue")]
    continue_transcript: bool,
    context_id: &'a str,
    model_id: &'a str,
    voice: CartesiaVoiceConfig<'a>,
    output_format: CartesiaOutputFormat,
    add_timestamps: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    language: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    speed: Option<CartesiaSpeed>,
    #[serde(skip_serializing_if = "Option::is_none")]
    generation_config: Option<&'a GenerationConfig>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pronunciation_dict_id: Option<&'a str>,
}

/// JSON body for the Cartesia HTTP `POST /tts/bytes` endpoint.
#[derive(Debug, Serialize)]
struct CartesiaHttpRequest<'a> {
    model_id: &'a str,
    transcript: &'a str,
    voice: CartesiaVoiceConfig<'a>,
    output_format: CartesiaOutputFormat,
    #[serde(skip_serializing_if = "Option::is_none")]
    language: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    speed: Option<CartesiaSpeed>,
    #[serde(skip_serializing_if = "Option::is_none")]
    generation_config: Option<&'a GenerationConfig>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pronunciation_dict_id: Option<&'a str>,
}

#[derive(Debug, Serialize)]
struct CartesiaVoiceConfig<'a> {
    mode: &'static str,
    id: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    __experimental_controls: Option<CartesiaExperimentalControls<'a>>,
}

#[derive(Debug, Serialize)]
struct CartesiaExperimentalControls<'a> {
    emotion: &'a [String],
}

#[derive(Debug, Serialize)]
struct CartesiaOutputFormat {
    container: CartesiaContainer,
    encoding: CartesiaEncoding,
    sample_rate: u32,
}

/// Cancel message sent to terminate an in-flight WebSocket context.
#[derive(Debug, Serialize)]
struct CartesiaWsCancelRequest<'a> {
    context_id: &'a str,
    cancel: bool,
}

/// JSON message received from the Cartesia WebSocket API.
#[derive(Debug, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
enum CartesiaWsResponse<'a> {
    /// Base64-encoded audio for a context.
    Chunk {
        #[serde(borrow)]
        context_id: Cow<'a, str>,
        #[serde(borrow)]
        data: Cow<'a, str>,
    },
    /// The context produced all of its audio.
    Done {
        #[serde(borrow)]
        context_id: Cow<'a, str>,
    },
    /// A context, or the connection when no context is named, failed.
    Error {
        #[serde(borrow, default)]
        context_id: Option<Cow<'a, str>>,
        #[serde(default)]
        error: Option<String>,
    },
    /// Start times of words in a context's audio.
    Timestamps {
        #[serde(borrow)]
        context_id: Cow<'a, str>,
        word_timestamps: Option<WordTimestamps>,
    },
    #[serde(other)]
    Other,
}

#[derive(Debug, Deserialize)]
struct WordTimestamps {
    words: Vec<String>,
    start: Vec<f64>,
}

struct Alignment {
    segment: AggregatedTextFrame,
    synthesized: Option<SynthesizedText>,
    cursor: usize,
    last_offset: Duration,
    received_audio: bool,
    early: Vec<AggregatedTextProgressFrame>,
}

struct SynthesizedText {
    text: String,
    map: SpeechProgressMap,
}

fn token_separator(c: char) -> bool {
    c.is_whitespace()
        || matches!(
            c,
            '.' | ',' | ';' | ':' | '!' | '?' | '"' | '“' | '”' | '。' | '、' | '！' | '？'
        )
}

impl Alignment {
    fn source_offset(&self, offset: usize) -> usize {
        self.synthesized
            .as_ref()
            .map_or(offset, |speech| speech.map.source_offset(offset))
    }

    fn observe(
        &mut self,
        words: WordTimestamps,
        context_id: &str,
    ) -> Vec<AggregatedTextProgressFrame> {
        for (word, seconds) in words.words.iter().zip(words.start) {
            let Ok(offset) = Duration::try_from_secs_f64(seconds) else {
                continue;
            };
            let Ok(nanos) = u64::try_from(offset.as_nanos()) else {
                continue;
            };
            if offset < self.last_offset {
                continue;
            }
            let word = word.trim();
            if word.is_empty() {
                continue;
            }
            // Match only the next token. A provider normalization or omitted
            // word must not mark an unaligned prefix as spoken.
            let synthesis = self
                .synthesized
                .as_ref()
                .map_or(self.segment.text.as_str(), |speech| speech.text.as_str());
            let transformed = self.synthesized.is_some();
            let separator =
                |c: char| token_separator(c) || (transformed && matches!(c, '-' | '–' | '—'));
            let tail = &synthesis[self.cursor..];
            let trimmed = tail.trim_start();
            let matches = |text: &str| {
                text.get(..word.len())
                    .is_some_and(|prefix| prefix.eq_ignore_ascii_case(word))
            };
            let trimmed = if matches(trimmed) {
                trimmed
            } else {
                let without_punctuation = trimmed.trim_start_matches(separator);
                if !matches(without_punctuation) {
                    continue;
                }
                without_punctuation
            };
            let previous = self.source_offset(self.cursor);
            self.cursor += tail.len() - trimmed.len() + word.len();
            if synthesis[self.cursor..].chars().all(separator) {
                self.cursor = synthesis.len();
            } else if transformed {
                let tail = &synthesis[self.cursor..];
                let trimmed = tail.trim_start_matches(|c: char| !c.is_whitespace() && separator(c));
                self.cursor += tail.len() - trimmed.len();
            }
            self.last_offset = offset;
            let source_end = self.source_offset(self.cursor);
            if source_end <= previous {
                continue;
            }
            let (spoken, remaining) = self.segment.text.split_at(source_end);
            let mut f = AggregatedTextProgressFrame::new(&self.segment, spoken, remaining);
            f.context_id = Some(context_id.to_string());
            f.fields.pts = Some(nanos);
            self.early.push(f);
        }
        if self.received_audio {
            std::mem::take(&mut self.early)
        } else {
            vec![]
        }
    }
}

struct SynthesisContext {
    id: String,
    alignment: Option<Alignment>,
}

/// A pre-built TTS request waiting to be sent over the WebSocket.
struct PendingTtsRequest {
    json: String,
    context: SynthesisContext,
}

/// Whether the connection a [`Shared`] belongs to can still carry requests.
#[derive(Clone, Copy, PartialEq, Eq)]
enum LinkPhase {
    Open,
    /// The service asked for the connection to close.
    Closing,
    /// The reader stopped because the connection failed or the provider
    /// closed it. The next request opens a new connection.
    Lost,
}

/// State shared between the service and the reader task of one connection.
///
/// Only one request is in flight at a time. When Cartesia reports a context
/// as done, the reader sends the next queued request, so audio from
/// consecutive sentences never interleaves.
struct Shared {
    phase: LinkPhase,
    pending: VecDeque<PendingTtsRequest>,
    active: Option<SynthesisContext>,
    ttfb: RequestTtfb,
}

impl Shared {
    fn new(ttfb: RequestTtfb) -> Self {
        Self {
            phase: LinkPhase::Open,
            pending: VecDeque::new(),
            active: None,
            ttfb,
        }
    }

    /// Forget every request, returning the context that was in flight.
    fn abandon(&mut self, phase: LinkPhase) -> Option<SynthesisContext> {
        self.phase = phase;
        self.pending.clear();
        self.ttfb.started = None;
        self.active.take()
    }
}

/// Measures the delay between dispatching a request and its first audio.
#[derive(Default)]
struct RequestTtfb {
    /// Whether measurements are published as `MetricsFrame`s.
    enabled: bool,
    initial_only: bool,
    model: Option<String>,
    started: Option<Instant>,
    /// The measurement for the most recently dispatched request, published
    /// or not. `None` until that request produces audio.
    last: Option<Duration>,
}

impl RequestTtfb {
    fn dispatch(&mut self) {
        self.started = Some(Instant::now());
        self.last = None;
    }

    fn first_audio(&mut self, processor: &str) -> Option<MetricsFrame> {
        let elapsed = self.started.take()?.elapsed();
        self.last = Some(elapsed);
        if !self.enabled {
            return None;
        }
        if self.initial_only {
            self.enabled = false;
        }
        Some(MetricsFrame::from_records(vec![MetricRecord::Ttfb(
            TTFBMetricsData {
                processor: processor.into(),
                model: self.model.clone(),
                value: elapsed.as_secs_f64(),
            },
        )]))
    }
}

/// Send `json` if its context is still the active one.
async fn dispatch(
    sink: &Mutex<CartesiaWsSink>,
    shared: &StdMutex<Shared>,
    id: &str,
    json: String,
) -> Result<(), WsError> {
    let mut sink = sink.lock().await;
    {
        let mut state = lock(shared);
        if state.active.as_ref().is_none_or(|c| c.id != id) {
            return Ok(());
        }
        state.ttfb.dispatch();
    }
    sink.send(WsMessage::Text(json)).await
}

type CartesiaWsSink = SplitSink<WsStream, WsMessage>;
type CartesiaWsReadStream = SplitStream<WsStream>;

/// An open WebSocket and the task reading it.
struct Link {
    sink: Arc<Mutex<CartesiaWsSink>>,
    shared: Arc<StdMutex<Shared>>,
    outputs: TtsOutputs,
    /// Receives what the reader produces for one-shot synthesis.
    collector: Option<Collected>,
    reader: TaskGuard,
}

enum Connection {
    Closed,
    Open(Link),
}

/// Reads one connection and turns provider messages into frames.
struct Reader {
    name: String,
    sample_rate: u32,
    shared: Arc<StdMutex<Shared>>,
    sink: Arc<Mutex<CartesiaWsSink>>,
    outputs: TtsOutputs,
}

impl Reader {
    async fn run(self, mut stream: CartesiaWsReadStream) {
        let reason = loop {
            let text = match stream.next().await {
                Some(Ok(WsMessage::Text(text))) => text,
                Some(Ok(WsMessage::Close(_))) | None => break ServiceError::Closed,
                Some(Ok(_)) => continue,
                Some(Err(error)) => break ServiceError::Receive(Box::new(error)),
            };
            let response = match serde_json::from_str::<CartesiaWsResponse>(&text) {
                Ok(response) => response,
                Err(error) => {
                    tracing::warn!(service = %self.name, "Failed to parse WS message: {error}");
                    continue;
                }
            };
            let next = match response {
                CartesiaWsResponse::Chunk { context_id, data } => {
                    if !self.audio(&context_id, &data) {
                        tracing::warn!(service = %self.name, "Receiver dropped, stopping reader");
                        return;
                    }
                    None
                }
                CartesiaWsResponse::Done { context_id } => self.finish(&context_id, None),
                CartesiaWsResponse::Error {
                    context_id: Some(context_id),
                    error,
                } => self.finish(&context_id, Some(provider_error(error))),
                CartesiaWsResponse::Error {
                    context_id: None,
                    error,
                } => {
                    self.outputs.error(provider_error(error), "Cartesia error");
                    None
                }
                CartesiaWsResponse::Timestamps {
                    context_id,
                    word_timestamps,
                } => {
                    self.timestamps(&context_id, word_timestamps);
                    None
                }
                CartesiaWsResponse::Other => {
                    tracing::warn!(service = %self.name, "Unknown Cartesia message type");
                    None
                }
            };
            if let Some((id, json)) = next {
                if let Err(error) = dispatch(&self.sink, &self.shared, &id, json).await {
                    break ServiceError::Send(Box::new(error));
                }
            }
        };

        // The connection is gone: end the context that can no longer finish
        // and let the next request open a new connection.
        let interrupted = {
            let mut state = lock(&self.shared);
            if state.phase == LinkPhase::Closing {
                return;
            }
            state.abandon(LinkPhase::Lost)
        };
        tracing::warn!(service = %self.name, error = %reason, "Cartesia connection lost");
        if let Some(context) = interrupted {
            self.outputs
                .frame(TTSStoppedFrame::new(Some(context.id)).into());
        }
        self.outputs.error(reason, "Cartesia connection lost");
    }

    /// Publish audio for the active context. Returns `false` once nothing is
    /// listening.
    fn audio(&self, context_id: &str, data: &str) -> bool {
        let audio = match base64::engine::general_purpose::STANDARD.decode(data) {
            Ok(audio) => audio,
            Err(error) => {
                tracing::warn!(service = %self.name, "Failed to decode base64 audio: {error}");
                return true;
            }
        };
        let mut state = lock(&self.shared);
        let Some(active) = state.active.as_mut().filter(|c| c.id == context_id) else {
            return true;
        };
        let has_audio = !audio.is_empty();
        let mut cues = Vec::new();
        let frame = if let Some(alignment) = &mut active.alignment {
            if audio.is_empty() || !audio.len().is_multiple_of(2) {
                return true;
            }
            alignment.received_audio = true;
            cues = std::mem::take(&mut alignment.early);
            let mut frame = TTSAudioRawFrame::new(audio, self.sample_rate, 1);
            frame.context_id = Some(active.id.clone());
            frame.into()
        } else {
            OutputAudioRawFrame::new(audio, self.sample_rate, 1).into()
        };
        if has_audio {
            if let Some(metric) = state.ttfb.first_audio(&self.name) {
                self.outputs.frame(metric.into());
            }
        }
        if !self.outputs.frame(frame) {
            return false;
        }
        for cue in cues {
            self.outputs.frame(cue.into());
        }
        true
    }

    /// End the active context and promote the next queued request, which the
    /// caller must dispatch.
    fn finish(&self, context_id: &str, failure: Option<ServiceError>) -> Option<(String, String)> {
        let mut state = lock(&self.shared);
        if state.active.as_ref().is_none_or(|c| c.id != context_id) {
            return None;
        }
        tracing::debug!(service = %self.name, context_id, "TTS generation complete");
        if let Some(error) = failure {
            self.outputs.error(error, "Cartesia error");
        }
        self.outputs
            .frame(TTSStoppedFrame::new(Some(context_id.to_owned())).into());
        state.active = None;
        let next = state.pending.pop_front()?;
        self.outputs
            .frame(TTSStartedFrame::new(Some(next.context.id.clone())).into());
        let id = next.context.id.clone();
        state.active = Some(next.context);
        Some((id, next.json))
    }

    fn timestamps(&self, context_id: &str, words: Option<WordTimestamps>) {
        let mut state = lock(&self.shared);
        let alignment = state
            .active
            .as_mut()
            .filter(|c| c.id == context_id)
            .and_then(|c| c.alignment.as_mut());
        if let (Some(alignment), Some(words)) = (alignment, words) {
            for cue in alignment.observe(words, context_id) {
                self.outputs.frame(cue.into());
            }
        }
    }
}

fn provider_error(detail: Option<String>) -> ServiceError {
    ServiceError::Provider(detail.unwrap_or_else(|| "unknown provider error".to_owned()))
}

// ---------------------------------------------------------------------------
// CartesiaTTSService (WebSocket streaming)
// ---------------------------------------------------------------------------

/// Cartesia TTS service using WebSocket streaming.
///
/// Connects to Cartesia's WebSocket API and streams audio chunks as they are
/// generated, providing low-latency audio delivery with incremental results.
///
/// The service keeps one WebSocket open and gives every utterance its own
/// context, so an interruption cancels exactly the audio in flight. A
/// connection that fails or is closed by Cartesia is reported upstream and
/// replaced on the next request.
pub struct CartesiaTTSService {
    id: u64,
    name: String,
    config: CartesiaConfig,
    ws_url: String,
    connection: Connection,
    /// TTFB reporting policy, carried from one connection to the next.
    ttfb: RequestTtfb,
    word_timestamps: bool,
    text_transforms: TtsTextTransforms,

    /// Timing of the most recent `run_tts` call.
    pub last_metrics: Option<TTSMetrics>,
}

cartesia_builders!(CartesiaTTSService);

impl CartesiaTTSService {
    /// Create a new Cartesia WebSocket TTS service.
    ///
    /// Uses sensible defaults: model `sonic-2`, sample rate 24000 Hz,
    /// PCM signed 16-bit little-endian encoding, raw container.
    ///
    /// # Arguments
    ///
    /// * `api_key` - Cartesia API key for authentication.
    /// * `voice_id` - ID of the voice to use for synthesis.
    pub fn new(api_key: impl Into<String>, voice_id: impl Into<String>) -> Self {
        Self {
            id: obj_id(),
            name: "CartesiaTTSService".to_string(),
            config: CartesiaConfig::new(api_key.into(), voice_id.into(), "2025-04-16"),
            ws_url: "wss://api.cartesia.ai/tts/websocket".to_string(),
            connection: Connection::Closed,
            ttfb: RequestTtfb::default(),
            word_timestamps: false,
            text_transforms: TtsTextTransforms::for_provider(PronunciationProvider::Cartesia, true),
            last_metrics: None,
        }
    }

    /// Request word alignment for raw PCM16 pipeline synthesis. Each sentence
    /// produces a source segment, context-tagged TTS audio and word progress
    /// with a nanosecond PTS relative to the first sample in its context.
    /// RTVI sessions schedule those cues against audio written to the transport.
    pub fn with_word_timestamps(mut self, enabled: bool) -> Self {
        self.word_timestamps = enabled;
        self
    }

    /// Builder method: set the WebSocket URL.
    pub fn with_ws_url(mut self, url: impl Into<String>) -> Self {
        self.ws_url = url.into();
        self
    }

    /// Build the WebSocket URL, which carries the credentials Cartesia expects.
    fn build_ws_url(&self) -> Result<reqwest::Url, ServiceError> {
        let mut url = endpoint_url(&self.ws_url, &[])?;
        url.query_pairs_mut()
            .append_pair("api_key", &self.config.api_key)
            .append_pair("cartesia_version", &self.config.cartesia_version);
        Ok(url)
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
        tracing::debug!(service = %self.name, "Connecting to Cartesia WebSocket");
        let (sink, stream) = connect_ws(&url, &[]).await?.split();
        tracing::info!(service = %self.name, "Connected to Cartesia WebSocket");

        let (outputs, collector) = TtsOutputs::bind(&binding);
        let sink = Arc::new(Mutex::new(sink));
        let shared = Arc::new(StdMutex::new(Shared::new(std::mem::take(&mut self.ttfb))));
        let reader = Reader {
            name: self.name.clone(),
            sample_rate: self.config.sample_rate,
            shared: shared.clone(),
            sink: sink.clone(),
            outputs: outputs.clone(),
        };
        self.connection = Connection::Open(Link {
            sink,
            shared,
            outputs,
            collector,
            reader: TaskGuard::spawn(reader.run(stream)),
        });
        Ok(())
    }

    /// Open the WebSocket ahead of the first one-shot synthesis. Optional:
    /// `run_tts` connects on demand.
    pub async fn connect(&mut self) -> Result<(), ServiceError> {
        self.ensure_link(TtsBinding::OneShot).await
    }

    /// Close the WebSocket and stop its reader task. Requests that were
    /// queued or in flight are abandoned.
    pub async fn disconnect(&mut self) {
        let Connection::Open(link) = std::mem::replace(&mut self.connection, Connection::Closed)
        else {
            return;
        };
        let was_open = {
            let mut state = lock(&link.shared);
            let was_open = state.phase == LinkPhase::Open;
            state.abandon(LinkPhase::Closing);
            self.ttfb = std::mem::take(&mut state.ttfb);
            was_open
        };
        if was_open {
            tracing::debug!(service = %self.name, "Disconnecting from Cartesia WebSocket");
            if let Err(error) = link.sink.lock().await.close().await {
                tracing::debug!(service = %self.name, "Error closing Cartesia WebSocket: {error}");
            }
            link.reader.finish(CLOSE_GRACE).await;
        }
    }

    /// Cancel everything queued or in flight (e.g., on interruption).
    async fn cancel_requests(&mut self) {
        let Connection::Open(link) = &self.connection else {
            return;
        };
        let Some(cancelled) = lock(&link.shared).abandon(LinkPhase::Open) else {
            return;
        };
        let request = CartesiaWsCancelRequest {
            context_id: &cancelled.id,
            cancel: true,
        };
        let sent = match encode(&request) {
            Ok(json) => link
                .sink
                .lock()
                .await
                .send(WsMessage::Text(json))
                .await
                .map_err(|error| ServiceError::Send(Box::new(error))),
            Err(error) => Err(error),
        };
        if let Err(error) = sent {
            tracing::warn!(service = %self.name, %error, "Failed to cancel Cartesia context");
        }
    }

    /// Queue one utterance on a connection that delivers to `binding` and
    /// return its context ID. This is the only way a request reaches
    /// Cartesia: `process` and `run_tts` differ only in the binding.
    ///
    /// `source` is the text as written and `speech` the text to synthesize.
    /// With `timed`, the source is announced as a segment and Cartesia is
    /// asked for the word timestamps that report progress through it.
    async fn speak(
        &mut self,
        source: &str,
        speech: &str,
        append_to_context: bool,
        timed: bool,
        binding: TtsBinding<'_>,
    ) -> Result<String, ServiceError> {
        self.ensure_link(binding).await?;
        let Connection::Open(link) = &self.connection else {
            return Err(ServiceError::Closed);
        };

        // Each utterance gets a fresh context.
        let context_id = generate_context_id();
        let json = encode(&self.config.ws_request(speech, &context_id, timed))?;
        let alignment = timed.then(|| {
            let mut segment = AggregatedTextFrame::new(source.into(), "sentence".into(), true);
            segment.append_to_context = append_to_context;
            link.outputs.frame(segment.clone().into());
            Alignment {
                segment,
                synthesized: (source != speech).then(|| SynthesizedText {
                    map: SpeechProgressMap::new(source, speech),
                    text: speech.to_owned(),
                }),
                cursor: 0,
                last_offset: Duration::ZERO,
                received_audio: false,
                early: vec![],
            }
        });
        let context = SynthesisContext {
            id: context_id.clone(),
            alignment,
        };
        {
            let mut state = lock(&link.shared);
            if state.phase != LinkPhase::Open {
                return Err(ServiceError::Closed);
            }
            if state.active.is_some() {
                state.pending.push_back(PendingTtsRequest { json, context });
                return Ok(context_id);
            }
            state.active = Some(context);
            link.outputs
                .frame(TTSStartedFrame::new(Some(context_id.clone())).into());
        }

        if let Err(error) = dispatch(&link.sink, &link.shared, &context_id, json).await {
            tracing::error!(service = %self.name, "Failed to send TTS request: {error}");
            link.outputs
                .frame(TTSStoppedFrame::new(Some(context_id)).into());
            self.disconnect().await;
            return Err(ServiceError::Send(Box::new(error)));
        }
        tracing::debug!(service = %self.name, %context_id, "Sent TTS request over WebSocket");
        Ok(context_id)
    }

    /// Gather the frames of one-shot context `context_id` up to its end.
    async fn collect(&mut self, context_id: &str) -> Result<Vec<FrameEnum>, ServiceError> {
        let Connection::Open(Link {
            collector: Some(collected),
            ..
        }) = &mut self.connection
        else {
            return Err(ServiceError::Closed);
        };
        collect_utterance(collected, context_id, ONE_SHOT_TIMEOUT).await
    }

    /// The delay to first audio of the most recent request, in milliseconds.
    fn last_ttfb_ms(&self) -> f64 {
        let last = match &self.connection {
            Connection::Open(link) => lock(&link.shared).ttfb.last,
            Connection::Closed => self.ttfb.last,
        };
        last.map_or(0.0, |ttfb| ttfb.as_secs_f64() * 1000.0)
    }
}

impl fmt::Debug for CartesiaTTSService {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CartesiaTTSService")
            .field("id", &self.id)
            .field("name", &self.name)
            .field("voice_id", &self.config.voice_id)
            .field("model", &self.config.model)
            .field("sample_rate", &self.config.sample_rate)
            .field("encoding", &self.config.encoding)
            .field("connected", &matches!(self.connection, Connection::Open(_)))
            .finish()
    }
}

impl fmt::Display for CartesiaTTSService {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.name)
    }
}

#[async_trait]
impl Processor for CartesiaTTSService {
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
    /// pushes audio into the pipeline as Cartesia produces it.
    ///
    /// - `FrameEnum::Text`: queues the text for synthesis and forwards it.
    /// - `FrameEnum::Interruption`: cancels queued and in-flight synthesis.
    /// - `FrameEnum::Start`: establishes the WebSocket connection.
    /// - `FrameEnum::End` / `FrameEnum::Cancel`: disconnects.
    /// - All other frames: passed through in the same direction.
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
                        let timed = self.word_timestamps && self.config.is_raw_pcm16();
                        let spoken = self
                            .speak(
                                &text.text,
                                &speech,
                                text.append_to_context,
                                timed,
                                TtsBinding::Pipeline(ctx),
                            )
                            .await;
                        if let Err(error) = spoken {
                            ctx.send_upstream(
                                error.error_frame("Cartesia synthesis failed").into(),
                            );
                        }
                    }
                    None => text.skip_tts = Some(true),
                }
                ctx.send_downstream(text.into());
            }
            FrameEnum::Interruption(_) => {
                self.cancel_requests().await;
                ctx.send_downstream(frame);
            }
            FrameEnum::Start(ref start) => {
                self.disconnect().await;
                self.ttfb = RequestTtfb {
                    enabled: start.enable_metrics,
                    initial_only: start.report_only_initial_ttfb,
                    model: Some(self.config.model.clone()),
                    started: None,
                    last: None,
                };
                if let Err(error) = self.ensure_link(TtsBinding::Pipeline(ctx)).await {
                    ctx.send_upstream(error.error_frame("Cartesia connection failed").into());
                }
                ctx.send_downstream(frame);
            }
            FrameEnum::End(_) | FrameEnum::Cancel(_) => {
                self.disconnect().await;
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
impl AIService for CartesiaTTSService {
    fn model(&self) -> Option<&str> {
        Some(&self.config.model)
    }

    async fn stop(&mut self) {
        self.disconnect().await;
    }
}

#[async_trait]
impl TTSService for CartesiaTTSService {
    async fn run_tts(&mut self, text: &str) -> Result<Vec<FrameEnum>, TtsError> {
        self.run_tts_with_text_type(text, "sentence").await
    }

    /// Synthesize `source` over the WebSocket and return the utterance once
    /// Cartesia reports it complete.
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

        let context_id = self
            .speak(source, &text, true, false, TtsBinding::OneShot)
            .await?;
        let collected = self.collect(&context_id).await;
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
// CartesiaHttpTTSService (HTTP-only)
// ---------------------------------------------------------------------------

/// Cartesia TTS service using the HTTP REST API.
///
/// Makes a `POST` request to `https://api.cartesia.ai/tts/bytes` for each
/// synthesis request. The entire audio is returned in a single HTTP response,
/// making this simpler to use but with higher latency compared to the
/// WebSocket variant.
pub struct CartesiaHttpTTSService {
    id: u64,
    name: String,
    config: CartesiaConfig,
    base_url: String,
    client: reqwest::Client,
    text_transforms: TtsTextTransforms,

    /// Timing of the most recent `run_tts` call.
    pub last_metrics: Option<TTSMetrics>,
}

cartesia_builders!(CartesiaHttpTTSService);

impl CartesiaHttpTTSService {
    /// Create a new Cartesia HTTP TTS service.
    ///
    /// Uses sensible defaults: model `sonic-2`, sample rate 24000 Hz,
    /// PCM signed 16-bit little-endian encoding, raw container.
    ///
    /// # Arguments
    ///
    /// * `api_key` - Cartesia API key for authentication.
    /// * `voice_id` - ID of the voice to use for synthesis.
    pub fn new(api_key: impl Into<String>, voice_id: impl Into<String>) -> Self {
        Self {
            id: obj_id(),
            name: "CartesiaHttpTTSService".to_string(),
            config: CartesiaConfig::new(api_key.into(), voice_id.into(), "2024-11-13"),
            base_url: "https://api.cartesia.ai".to_string(),
            client: reqwest::Client::builder()
                .timeout(std::time::Duration::from_secs(30))
                .connect_timeout(std::time::Duration::from_secs(10))
                .build()
                .expect("failed to build HTTP client"),
            text_transforms: TtsTextTransforms::for_provider(PronunciationProvider::Cartesia, true),
            last_metrics: None,
        }
    }

    /// Builder method: set the base URL for the Cartesia HTTP API.
    pub fn with_base_url(mut self, url: impl Into<String>) -> Self {
        self.base_url = url.into();
        self
    }

    /// Request the complete audio for `text` and wrap it as one utterance.
    async fn synthesize(&mut self, text: &str) -> Result<Vec<FrameEnum>, ServiceError> {
        let url = endpoint_url(&self.base_url, &["tts", "bytes"])?;
        let sent = Instant::now();
        let response = self
            .client
            .post(url)
            .header("Cartesia-Version", &self.config.cartesia_version)
            .header("X-API-Key", &self.config.api_key)
            .header("Content-Type", "application/json")
            .json(&self.config.http_request(text))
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

        let context_id = generate_context_id();
        Ok(vec![
            TTSStartedFrame::new(Some(context_id.clone())).into(),
            OutputAudioRawFrame::new(audio.into(), self.config.sample_rate, 1).into(),
            TTSStoppedFrame::new(Some(context_id)).into(),
        ])
    }
}

impl fmt::Debug for CartesiaHttpTTSService {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CartesiaHttpTTSService")
            .field("id", &self.id)
            .field("name", &self.name)
            .field("voice_id", &self.config.voice_id)
            .field("model", &self.config.model)
            .field("sample_rate", &self.config.sample_rate)
            .field("encoding", &self.config.encoding)
            .field("base_url", &self.base_url)
            .finish()
    }
}

impl fmt::Display for CartesiaHttpTTSService {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.name)
    }
}

#[async_trait]
impl AIService for CartesiaHttpTTSService {
    fn model(&self) -> Option<&str> {
        Some(&self.config.model)
    }
}

#[async_trait]
impl TTSService for CartesiaHttpTTSService {
    async fn run_tts(&mut self, text: &str) -> Result<Vec<FrameEnum>, TtsError> {
        self.run_tts_with_text_type(text, "sentence").await
    }

    /// Synthesize `source` with `POST /tts/bytes` and return the complete
    /// audio as one `OutputAudioRawFrame` between `TTSStartedFrame` and
    /// `TTSStoppedFrame`.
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cartesia_ttfb_reports_only_on_first_audio_and_obeys_start_policy() {
        let mut timing = RequestTtfb::default();
        timing.dispatch();
        assert!(timing.first_audio("Cartesia").is_none());
        timing.enabled = true;
        timing.initial_only = true;
        timing.dispatch(); // abandoned context, with no audio
        timing.dispatch();
        assert!(timing.first_audio("Cartesia").is_some());
        assert!(timing.first_audio("Cartesia").is_none());
        timing.dispatch();
        assert!(timing.first_audio("Cartesia").is_none());
        timing.enabled = true;
        timing.initial_only = false;
        for _ in 0..2 {
            timing.dispatch();
            assert!(timing.first_audio("Cartesia").is_some());
            assert!(timing.first_audio("Cartesia").is_none());
        }
    }

    #[test]
    fn ttfb_is_measured_even_when_it_is_not_published() {
        let mut timing = RequestTtfb::default();
        assert!(timing.last.is_none());
        timing.dispatch();
        std::thread::sleep(Duration::from_millis(5));
        assert!(timing.first_audio("Cartesia").is_none());
        assert!(timing.last.unwrap() >= Duration::from_millis(5));
        // A request that produces no audio has no measurement.
        timing.dispatch();
        assert!(timing.last.is_none());
    }

    #[test]
    fn test_cartesia_http_tts_default_config() {
        let service = CartesiaHttpTTSService::new("test-key", "test-voice");
        assert_eq!(service.config.model, "sonic-2");
        assert_eq!(service.config.sample_rate, 24000);
        assert_eq!(service.config.encoding, CartesiaEncoding::PcmS16le);
        assert_eq!(service.config.container, CartesiaContainer::Raw);
        assert_eq!(service.base_url, "https://api.cartesia.ai");
        assert_eq!(service.config.language, Some("en".to_string()));
    }

    #[test]
    fn test_cartesia_ws_tts_default_config() {
        let service = CartesiaTTSService::new("test-key", "test-voice");
        assert_eq!(service.config.model, "sonic-2");
        assert_eq!(service.config.sample_rate, 24000);
        assert_eq!(service.config.encoding, CartesiaEncoding::PcmS16le);
        assert_eq!(service.config.container, CartesiaContainer::Raw);
        assert_eq!(service.ws_url, "wss://api.cartesia.ai/tts/websocket");
        assert_eq!(service.config.language, Some("en".to_string()));
    }

    #[test]
    fn test_builder_pattern() {
        let service = CartesiaHttpTTSService::new("key", "voice")
            .with_model("sonic-3")
            .with_sample_rate(16000)
            .with_encoding(CartesiaEncoding::PcmF32le)
            .with_language("fr")
            .with_base_url("https://custom.api.com");

        assert_eq!(service.config.model, "sonic-3");
        assert_eq!(service.config.sample_rate, 16000);
        assert_eq!(service.config.encoding, CartesiaEncoding::PcmF32le);
        assert_eq!(service.config.language, Some("fr".to_string()));
        assert_eq!(service.base_url, "https://custom.api.com");
    }

    #[test]
    fn test_ws_builder_pattern() {
        let service = CartesiaTTSService::new("key", "voice")
            .with_model("sonic-3")
            .with_sample_rate(16000)
            .with_ws_url("wss://custom.ws.com/tts");

        assert_eq!(service.config.model, "sonic-3");
        assert_eq!(service.config.sample_rate, 16000);
        assert_eq!(service.ws_url, "wss://custom.ws.com/tts");
    }

    #[test]
    fn ws_url_encodes_credentials_as_query_parameters() {
        let service = CartesiaTTSService::new("key with&reserved=chars", "voice")
            .with_cartesia_version("2025-04-16")
            .with_ws_url("wss://custom.ws.com/tts/websocket");
        let url = service.build_ws_url().unwrap();
        assert_eq!(url.path(), "/tts/websocket");
        let query: Vec<_> = url.query_pairs().into_owned().collect();
        assert_eq!(
            query,
            [
                ("api_key".to_owned(), "key with&reserved=chars".to_owned()),
                ("cartesia_version".to_owned(), "2025-04-16".to_owned()),
            ]
        );
        assert!(matches!(
            CartesiaTTSService::new("key", "voice")
                .with_ws_url("not a url")
                .build_ws_url(),
            Err(ServiceError::Config(_))
        ));
    }

    #[test]
    fn test_voice_config_without_emotions() {
        let service = CartesiaHttpTTSService::new("key", "voice-123");
        let config = service.config.voice();
        assert_eq!(config.mode, "id");
        assert_eq!(config.id, "voice-123");
        assert!(config.__experimental_controls.is_none());
    }

    #[test]
    fn test_voice_config_with_emotions() {
        let service =
            CartesiaHttpTTSService::new("key", "voice-123").with_emotion(["excited", "happy"]);
        let config = service.config.voice();
        assert_eq!(config.mode, "id");
        assert_eq!(config.id, "voice-123");
        let controls = config
            .__experimental_controls
            .expect("expected experimental controls to be set");
        assert_eq!(controls.emotion, ["excited", "happy"]);
    }

    #[test]
    fn test_output_format() {
        let service = CartesiaHttpTTSService::new("key", "voice")
            .with_sample_rate(44100)
            .with_encoding(CartesiaEncoding::PcmF32le)
            .with_container(CartesiaContainer::Wav);

        let format = serde_json::to_value(service.config.output_format()).unwrap();
        assert_eq!(
            format,
            serde_json::json!({"container": "wav", "encoding": "pcm_f32le", "sample_rate": 44100})
        );
    }

    #[test]
    fn encodings_and_containers_serialize_to_provider_names() {
        for (encoding, name) in [
            (CartesiaEncoding::PcmS16le, "pcm_s16le"),
            (CartesiaEncoding::PcmF32le, "pcm_f32le"),
            (CartesiaEncoding::PcmMulaw, "pcm_mulaw"),
            (CartesiaEncoding::PcmAlaw, "pcm_alaw"),
        ] {
            assert_eq!(serde_json::to_value(encoding).unwrap(), name);
        }
        for (container, name) in [
            (CartesiaContainer::Raw, "raw"),
            (CartesiaContainer::Wav, "wav"),
            (CartesiaContainer::Mp3, "mp3"),
        ] {
            assert_eq!(serde_json::to_value(container).unwrap(), name);
        }
        let service = CartesiaTTSService::new("key", "voice");
        assert!(service.config.is_raw_pcm16());
        assert!(!service
            .with_container(CartesiaContainer::Wav)
            .config
            .is_raw_pcm16());
    }

    #[test]
    fn test_generation_config_serialization() {
        let config = GenerationConfig {
            volume: Some(1.5),
            speed: Some(0.8),
            emotion: Some("excited".into()),
        };
        let json = serde_json::to_string(&config).unwrap();
        assert!(json.contains("\"volume\":1.5"));
        assert!(json.contains("\"speed\":0.8"));
        assert!(json.contains("\"emotion\":\"excited\""));
    }

    #[test]
    fn test_generation_config_skip_none() {
        let config = GenerationConfig {
            volume: None,
            speed: Some(1.2),
            emotion: None,
        };
        let json = serde_json::to_string(&config).unwrap();
        assert!(!json.contains("volume"));
        assert!(json.contains("\"speed\":1.2"));
        assert!(!json.contains("emotion"));
    }

    #[test]
    fn test_http_request_serialization() {
        let service = CartesiaHttpTTSService::new("key", "voice-id");
        let json = serde_json::to_string(&service.config.http_request("Hello world")).unwrap();
        assert!(json.contains("\"model_id\":\"sonic-2\""));
        assert!(json.contains("\"transcript\":\"Hello world\""));
        assert!(json.contains("\"sample_rate\":24000"));
        assert!(json.contains("\"language\":\"en\""));
        // speed and generation_config should be absent (skip_serializing_if)
        assert!(!json.contains("\"speed\""));
        assert!(!json.contains("\"generation_config\""));
    }

    #[test]
    fn ws_and_http_requests_share_the_configured_settings() {
        let ws = CartesiaTTSService::new("key", "voice-id")
            .with_speed(CartesiaSpeed::Fast)
            .with_emotion(["curiosity"])
            .with_pronunciation_dict_id("dict-1");
        let request = serde_json::to_value(ws.config.ws_request("Hi", "ctx-1", true)).unwrap();
        assert_eq!(
            request,
            serde_json::json!({
                "transcript": "Hi",
                "continue": false,
                "context_id": "ctx-1",
                "model_id": "sonic-2",
                "voice": {"mode": "id", "id": "voice-id",
                    "__experimental_controls": {"emotion": ["curiosity"]}},
                "output_format": {"container": "raw", "encoding": "pcm_s16le", "sample_rate": 24000},
                "add_timestamps": true,
                "language": "en",
                "speed": "fast",
                "pronunciation_dict_id": "dict-1",
            })
        );
        let http = CartesiaHttpTTSService::new("key", "voice-id")
            .with_speed(CartesiaSpeed::Fast)
            .with_emotion(["curiosity"])
            .with_pronunciation_dict_id("dict-1");
        let body = serde_json::to_value(http.config.http_request("Hi")).unwrap();
        for field in [
            "model_id",
            "voice",
            "output_format",
            "language",
            "speed",
            "pronunciation_dict_id",
        ] {
            assert_eq!(body[field], request[field], "{field}");
        }
    }

    #[test]
    fn test_params_with_generation_config() {
        let service =
            CartesiaHttpTTSService::new("key", "voice").with_generation_config(GenerationConfig {
                volume: Some(1.0),
                speed: Some(1.0),
                emotion: Some("neutral".into()),
            });
        let gc = service.config.generation_config.unwrap();
        assert_eq!(gc.volume, Some(1.0));
        assert_eq!(gc.emotion, Some("neutral".into()));
    }

    #[test]
    fn responses_parse_by_type_without_copying_audio() {
        let text =
            r#"{"type":"chunk","context_id":"c","data":"AQI=","done":false,"status_code":206}"#;
        match serde_json::from_str(text).unwrap() {
            CartesiaWsResponse::Chunk { context_id, data } => {
                assert_eq!(context_id, "c");
                assert!(matches!(data, Cow::Borrowed("AQI=")));
            }
            other => panic!("expected a chunk, got {other:?}"),
        }
        assert!(matches!(
            serde_json::from_str(r#"{"type":"done","context_id":"c"}"#).unwrap(),
            CartesiaWsResponse::Done { context_id } if context_id == "c"
        ));
        assert!(matches!(
            serde_json::from_str(r#"{"type":"error","error":"quota"}"#).unwrap(),
            CartesiaWsResponse::Error { context_id: None, error: Some(error) } if error == "quota"
        ));
        assert!(matches!(
            serde_json::from_str(r#"{"type":"flush_done","context_id":"c"}"#).unwrap(),
            CartesiaWsResponse::Other
        ));
    }

    #[test]
    fn test_model_trait() {
        let ws_service = CartesiaTTSService::new("key", "voice");
        assert_eq!(AIService::model(&ws_service), Some("sonic-2"));

        let http_service = CartesiaHttpTTSService::new("key", "voice");
        assert_eq!(AIService::model(&http_service), Some("sonic-2"));
    }

    #[test]
    fn test_display_and_debug() {
        let ws_svc = CartesiaTTSService::new("key", "voice");
        let display = format!("{}", ws_svc);
        assert!(display.contains("CartesiaTTSService"));
        let debug = format!("{:?}", ws_svc);
        assert!(debug.contains("CartesiaTTSService"));

        let http_svc = CartesiaHttpTTSService::new("key", "voice");
        let display = format!("{}", http_svc);
        assert!(display.contains("CartesiaHttpTTSService"));
        let debug = format!("{:?}", http_svc);
        assert!(debug.contains("CartesiaHttpTTSService"));
    }

    #[test]
    fn test_context_id_generation() {
        let id1 = generate_context_id();
        let id2 = generate_context_id();
        assert_ne!(id1, id2);
        assert!(id1.starts_with("cartesia-ctx-"));
        assert!(id2.starts_with("cartesia-ctx-"));
    }

    #[tokio::test]
    async fn test_http_tts_run_reports_request_failure() {
        // Nothing listens on this port, so the request cannot be sent.
        let mut service =
            CartesiaHttpTTSService::new("invalid-key", "voice").with_base_url("http://localhost:1");

        let error = service.run_tts("test").await.unwrap_err();
        assert!(matches!(error, TtsError::Service(ServiceError::Request(_))));
        assert_eq!(
            error.category(),
            crate::utils::errors::ErrorCategory::Connectivity
        );
        assert!(service.last_metrics.is_none());
    }
}

#[cfg(test)]
mod connection_tests {
    use super::*;
    use crate::frames::{StartFrame, TextFrame};
    use serde_json::{json, Value};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::{mpsc, oneshot};
    use tokio::time::timeout;
    use tokio_tungstenite::{accept_async, WebSocketStream};
    use tokio_util::sync::CancellationToken;

    type Peer = WebSocketStream<TcpStream>;

    async fn accept(listener: &TcpListener) -> Peer {
        accept_async(listener.accept().await.unwrap().0)
            .await
            .unwrap()
    }

    async fn request(peer: &mut Peer) -> Value {
        let text = peer.next().await.unwrap().unwrap().into_text().unwrap();
        serde_json::from_str(&text).unwrap()
    }

    async fn reply(peer: &mut Peer, message: Value) {
        peer.send(WsMessage::Text(message.to_string()))
            .await
            .unwrap();
    }

    fn chunk(context: &Value, pcm: &[u8]) -> Value {
        json!({"type":"chunk","context_id":context,
            "data": base64::engine::general_purpose::STANDARD.encode(pcm)})
    }

    fn done(context: &Value) -> Value {
        json!({"type":"done","context_id":context})
    }

    struct Harness {
        tts: CartesiaTTSService,
        ctx: ProcessorContext,
        out: mpsc::UnboundedReceiver<FrameEnum>,
        errors: mpsc::UnboundedReceiver<FrameEnum>,
    }

    impl Harness {
        fn new(listener: &TcpListener) -> Self {
            let url = format!("ws://{}/tts/websocket", listener.local_addr().unwrap());
            let (down, out) = mpsc::unbounded_channel();
            let (up, errors) = mpsc::unbounded_channel();
            Self {
                tts: CartesiaTTSService::new("key", "voice").with_ws_url(url),
                ctx: ProcessorContext::new(down, up, CancellationToken::new(), 1),
                out,
                errors,
            }
        }

        async fn send(&mut self, frame: FrameEnum) {
            self.tts
                .process(frame, FrameDirection::Downstream, &self.ctx)
                .await;
        }

        /// Audio bytes received up to the next `TTSStoppedFrame`.
        async fn utterance(&mut self) -> Vec<u8> {
            let mut audio = Vec::new();
            loop {
                match self.out.recv().await.unwrap() {
                    FrameEnum::OutputAudioRaw(frame) => audio.extend(frame.audio.audio),
                    FrameEnum::TTSStopped(_) => return audio,
                    _ => {}
                }
            }
        }
    }

    #[tokio::test]
    async fn server_close_after_an_utterance_is_reported_and_the_next_request_reconnects() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let mut harness = Harness::new(&listener);
        let server = async {
            let mut peer = accept(&listener).await;
            let first = request(&mut peer).await;
            assert_eq!(first["transcript"], "first");
            reply(&mut peer, chunk(&first["context_id"], &[1, 1])).await;
            reply(&mut peer, done(&first["context_id"])).await;
            peer.close(None).await.unwrap();
            drop(peer);

            let mut peer = accept(&listener).await;
            let second = request(&mut peer).await;
            assert_eq!(second["transcript"], "second");
            reply(&mut peer, chunk(&second["context_id"], &[2, 2])).await;
            reply(&mut peer, done(&second["context_id"])).await;
            peer
        };
        let client = async {
            harness.send(StartFrame::default().into()).await;
            harness.send(TextFrame::new("first").into()).await;
            assert_eq!(harness.utterance().await, [1, 1]);
            let FrameEnum::Error(error) = harness.errors.recv().await.unwrap() else {
                panic!("expected the closed connection to be reported upstream");
            };
            assert!(!error.fatal);
            harness.send(TextFrame::new("second").into()).await;
            assert_eq!(harness.utterance().await, [2, 2]);
        };
        timeout(Duration::from_secs(5), async {
            tokio::join!(server, client)
        })
        .await
        .expect("synthesis stalled after the provider closed the socket");
        assert!(harness.errors.try_recv().is_err());
    }

    #[tokio::test]
    async fn server_close_mid_utterance_ends_the_context_and_later_requests_still_run() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let mut harness = Harness::new(&listener);
        let (closed, first_closed) = oneshot::channel();
        let server = async {
            let mut peer = accept(&listener).await;
            let first = request(&mut peer).await;
            reply(&mut peer, chunk(&first["context_id"], &[1, 1])).await;
            // No "done": the socket goes away while the context is active.
            drop(peer);
            closed.send(first["context_id"].clone()).unwrap();

            let mut peer = accept(&listener).await;
            let second = request(&mut peer).await;
            assert_eq!(second["transcript"], "second");
            reply(&mut peer, chunk(&second["context_id"], &[2, 2])).await;
            reply(&mut peer, done(&second["context_id"])).await;
            peer
        };
        let client = async {
            harness.send(StartFrame::default().into()).await;
            harness.send(TextFrame::new("first").into()).await;
            let interrupted = first_closed.await.unwrap();
            let stopped = loop {
                if let FrameEnum::TTSStopped(stop) = harness.out.recv().await.unwrap() {
                    break stop;
                }
            };
            assert_eq!(json!(stopped.context_id), interrupted);
            assert!(matches!(
                harness.errors.recv().await.unwrap(),
                FrameEnum::Error(error) if !error.fatal
            ));
            harness.send(TextFrame::new("second").into()).await;
            assert_eq!(harness.utterance().await, [2, 2]);
        };
        timeout(Duration::from_secs(5), async {
            tokio::join!(server, client)
        })
        .await
        .expect("requests queued forever behind a context that can no longer finish");
    }

    #[tokio::test]
    async fn dropping_the_service_closes_its_socket() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let mut harness = Harness::new(&listener);
        let (mut peer, ()) = tokio::join!(
            accept(&listener),
            harness.send(StartFrame::default().into())
        );
        drop(harness);
        timeout(Duration::from_secs(2), async {
            while let Some(Ok(message)) = peer.next().await {
                if message.is_close() {
                    break;
                }
            }
        })
        .await
        .expect("the reader task outlived the dropped service");
    }
}
