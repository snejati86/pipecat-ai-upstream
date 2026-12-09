// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! Deepgram speech-to-text service implementation.
//!
//! Provides real-time speech recognition using Deepgram's WebSocket streaming
//! API. Audio frames are forwarded over the WebSocket connection, and
//! transcription results are emitted as [`TranscriptionFrame`] (final) or
//! [`InterimTranscriptionFrame`] (partial) frames.
//!
//! Register ordered final/interim rewrites using
//! [`DeepgramSTTService::with_transcription_transforms`].

mod flux;

pub use super::deepgram_llm::{DeepgramLLMService, DeepgramLlmProtocol, DeepgramReasoningEffort};

use std::fmt;
use std::sync::Arc;

use async_trait::async_trait;
use futures_util::stream::{SplitSink, SplitStream};
use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;
use tokio::net::TcpStream;
use tokio::sync::Mutex;
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::HeaderValue;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{connect_async, MaybeTlsStream, WebSocketStream};
use tokio_util::sync::CancellationToken;
use tracing;

use crate::frames::frame_enum::FrameEnum;
use crate::frames::{
    ErrorFrame, InterimTranscriptionFrame, TranscriptionFinalizedFrame, TranscriptionFrame,
    UserStartedSpeakingFrame, UserStoppedSpeakingFrame,
};
use crate::processors::processor::{Processor, ProcessorContext, ProcessorWeight};
use crate::processors::FrameDirection;
use crate::services::shared::transcription::TranscriptionTransforms;
use crate::services::AIService;

// ---------------------------------------------------------------------------
// Deepgram WebSocket JSON response types
// ---------------------------------------------------------------------------

/// Lightweight envelope to extract just the message type without allocating
/// a full serde_json::Value tree. Used as the first parse for all messages;
/// the hot-path "Results" type then gets a second parse into DgResult.
#[derive(Deserialize)]
struct DgTypeOnly {
    #[serde(rename = "type")]
    msg_type: Option<String>,
}

/// A single word/token alternative within a transcription result.
#[derive(Debug, Deserialize)]
#[allow(dead_code)]
struct DgWord {
    word: String,
    start: f64,
    end: f64,
    confidence: f64,
    #[serde(default)]
    punctuated_word: Option<String>,
}

/// One alternative transcription for a channel.
#[derive(Debug, Deserialize)]
#[allow(dead_code)]
struct DgAlternative {
    transcript: String,
    confidence: f64,
    #[serde(default)]
    words: Vec<DgWord>,
    #[serde(default)]
    languages: Vec<String>,
}

/// A single channel's transcription results.
#[derive(Debug, Deserialize)]
struct DgChannel {
    alternatives: Vec<DgAlternative>,
}

/// Top-level transcription result message from Deepgram.
#[derive(Debug, Deserialize)]
#[allow(dead_code)]
struct DgResult {
    #[serde(rename = "type")]
    msg_type: Option<String>,
    channel: Option<DgChannel>,
    is_final: Option<bool>,
    speech_final: Option<bool>,
    #[serde(default)]
    duration: f64,
    #[serde(default)]
    start: f64,
}

/// Deepgram speech-started event.
#[derive(Debug, Deserialize)]
#[allow(dead_code)]
struct DgSpeechStarted {
    #[serde(rename = "type")]
    msg_type: String,
    channel: Option<Vec<usize>>,
    timestamp: Option<f64>,
}

/// Deepgram utterance-end event.
#[derive(Debug, Deserialize)]
#[allow(dead_code)]
struct DgUtteranceEnd {
    #[serde(rename = "type")]
    msg_type: String,
    channel: Option<Vec<usize>>,
    last_word_end: Option<f64>,
}

/// Deepgram error response.
#[derive(Debug, Deserialize)]
#[allow(dead_code)]
struct DgError {
    #[serde(rename = "type")]
    msg_type: Option<String>,
    description: Option<String>,
    message: Option<String>,
    variant: Option<String>,
}

// ---------------------------------------------------------------------------
// Type aliases for the WebSocket split halves
// ---------------------------------------------------------------------------

type WsSink = SplitSink<WebSocketStream<MaybeTlsStream<TcpStream>>, Message>;
type WsStream = SplitStream<WebSocketStream<MaybeTlsStream<TcpStream>>>;

// ---------------------------------------------------------------------------
// DeepgramSTTService
// ---------------------------------------------------------------------------

#[derive(Clone, Copy)]
enum Protocol {
    Nova,
    Flux { eager: bool },
}

/// Deepgram real-time speech-to-text service.
///
/// The default Nova client connects to `wss://api.deepgram.com/v1/listen` and streams audio over a
/// WebSocket. Transcription results arrive asynchronously; final results are
/// pushed as [`TranscriptionFrame`] and interim results as
/// [`InterimTranscriptionFrame`].
///
/// # Example
///
/// ```rust,no_run
/// use pipecat::services::deepgram::DeepgramSTTService;
///
/// let stt = DeepgramSTTService::new("dg-api-key".to_string());
/// ```
pub struct DeepgramSTTService {
    /// Unique processor instance ID.
    id: u64,
    /// Human-readable processor name.
    name: String,

    // -- Configuration -------------------------------------------------------
    /// Deepgram API key.
    api_key: String,
    protocol: Protocol,
    /// Deepgram model identifier (e.g. `"nova-2"`).
    model: String,
    /// Optional language code (e.g. `"en"`, `"es"`).
    language: Option<String>,
    language_hints: Vec<String>,
    transforms: TranscriptionTransforms,
    redact_usage: Option<bool>,
    /// Audio sample rate in Hz.
    sample_rate: u32,
    /// Audio encoding string sent to Deepgram (e.g. `"linear16"`).
    encoding: String,
    /// Number of audio channels.
    channels: u32,
    /// Whether to request interim (partial) results.
    interim_results: bool,
    /// Whether to enable punctuation.
    punctuate: bool,
    /// Whether to enable Deepgram server-side VAD events.
    vad_events: bool,
    /// Whether to enable utterance-end detection.
    utterance_end_ms: Option<u32>,
    /// Whether to enable smart formatting.
    smart_format: bool,
    /// Whether to enable profanity filtering.
    profanity_filter: bool,
    /// User identifier attached to transcription frames.
    user_id: String,
    /// Custom Deepgram API base URL (without path). When `None`, uses the
    /// default `wss://api.deepgram.com`.
    base_url: Option<String>,

    // -- WebSocket state -----------------------------------------------------
    /// Write half of the WebSocket connection (if connected).
    ws_sender: Option<Arc<Mutex<WsSink>>>,
    /// Handle for the background task that reads WebSocket messages.
    ws_reader_task: Option<JoinHandle<()>>,
    reader_stop: CancellationToken,
}

impl DeepgramSTTService {
    /// Create a new `DeepgramSTTService` with sensible defaults.
    ///
    /// Defaults:
    /// - model: `"nova-2"`
    /// - sample_rate: `16000`
    /// - encoding: `"linear16"`
    /// - channels: `1`
    /// - interim_results: `true`
    /// - punctuate: `true`
    pub fn new(api_key: impl Into<String>) -> Self {
        Self {
            id: crate::utils::base_object::obj_id(),
            name: "DeepgramSTTService".to_string(),
            api_key: api_key.into(),
            protocol: Protocol::Nova,
            model: "nova-2".to_string(),
            language: Some("en".to_string()),
            language_hints: Vec::new(),
            transforms: TranscriptionTransforms::default(),
            redact_usage: None,
            sample_rate: 16000,
            encoding: "linear16".to_string(),
            channels: 1,
            interim_results: true,
            punctuate: true,
            vad_events: false,
            utterance_end_ms: None,
            smart_format: false,
            profanity_filter: true,
            user_id: String::new(),
            base_url: None,
            ws_sender: None,
            ws_reader_task: None,
            reader_stop: CancellationToken::new(),
        }
    }

    /// Stream mono signed 16-bit PCM through Deepgram's Flux v2 listen endpoint.
    /// The server owns turn detection. Its start/stop events are emitted as
    /// effective user-speaking frames and its committed transcript is finalized.
    /// This adapter handles the normal WebSocket turn protocol, using settings
    /// fixed when the connection opens. A dropped connection reports an error.
    pub fn flux(api_key: impl Into<String>) -> Self {
        Self {
            name: "DeepgramFluxSTTService".into(),
            protocol: Protocol::Flux { eager: false },
            model: "flux-general-en".into(),
            language: None,
            profanity_filter: false,
            ..Self::new(api_key)
        }
    }

    /// Request Flux predictions at the Pipecat 1.18 eager threshold of 0.5.
    /// Pair with `LLMUserContextAggregator::with_eager_turns` and
    /// `with_external_turn_completion(true)` to resolve the predicted response
    /// against the finalized transcript. This setting is specific to Flux.
    pub fn with_eager_end_of_turn(mut self, enabled: bool) -> Self {
        if let Protocol::Flux { eager } = &mut self.protocol {
            *eager = enabled;
        }
        self
    }

    /// Apply these transforms in registration order to downstream transcripts.
    pub fn with_transcription_transforms(mut self, transforms: TranscriptionTransforms) -> Self {
        self.transforms = transforms;
        self
    }

    /// A handle for adding or removing transforms while the reader is active.
    pub fn transcription_transforms(&self) -> TranscriptionTransforms {
        self.transforms.clone()
    }

    /// Builder method: set the Deepgram model.
    pub fn with_model(mut self, model: impl Into<String>) -> Self {
        self.model = model.into();
        self
    }

    /// Builder method: set the language.
    pub fn with_language(mut self, language: impl Into<String>) -> Self {
        self.language = Some(language.into());
        self
    }

    /// Bias automatic language detection towards one or more BCP-47 tags.
    pub fn with_language_hints(
        mut self,
        languages: impl IntoIterator<Item = impl Into<String>>,
    ) -> Self {
        self.language_hints = languages.into_iter().map(Into::into).collect();
        self
    }

    /// Redact request vocabulary and other supported fields from Deepgram usage records.
    pub fn with_redact_usage(mut self, enabled: bool) -> Self {
        self.redact_usage = Some(enabled);
        self
    }

    /// Builder method: set the audio sample rate.
    pub fn with_sample_rate(mut self, sample_rate: u32) -> Self {
        self.sample_rate = sample_rate;
        self
    }

    /// Builder method: set the audio encoding.
    pub fn with_encoding(mut self, encoding: impl Into<String>) -> Self {
        self.encoding = encoding.into();
        self
    }

    /// Builder method: set the number of audio channels.
    pub fn with_channels(mut self, channels: u32) -> Self {
        self.channels = channels;
        self
    }

    /// Builder method: enable or disable interim (partial) results.
    pub fn with_interim_results(mut self, enabled: bool) -> Self {
        self.interim_results = enabled;
        self
    }

    /// Builder method: enable or disable punctuation.
    pub fn with_punctuate(mut self, enabled: bool) -> Self {
        self.punctuate = enabled;
        self
    }

    /// Builder method: enable or disable Deepgram's server-side VAD events.
    pub fn with_vad_events(mut self, enabled: bool) -> Self {
        self.vad_events = enabled;
        self
    }

    /// Builder method: set the utterance-end detection timeout in milliseconds.
    pub fn with_utterance_end_ms(mut self, ms: u32) -> Self {
        self.utterance_end_ms = Some(ms);
        self
    }

    /// Builder method: enable or disable smart formatting.
    pub fn with_smart_format(mut self, enabled: bool) -> Self {
        self.smart_format = enabled;
        self
    }

    /// Builder method: enable or disable profanity filtering.
    pub fn with_profanity_filter(mut self, enabled: bool) -> Self {
        self.profanity_filter = enabled;
        self
    }

    /// Builder method: set the user identifier attached to transcription frames.
    pub fn with_user_id(mut self, user_id: impl Into<String>) -> Self {
        self.user_id = user_id.into();
        self
    }

    /// Builder method: set a custom Deepgram API base URL.
    pub fn with_base_url(mut self, url: impl Into<String>) -> Self {
        self.base_url = Some(url.into());
        self
    }

    // -----------------------------------------------------------------------
    // WebSocket lifecycle
    // -----------------------------------------------------------------------

    /// Build the Deepgram WebSocket URL with query parameters.
    fn build_ws_url(&self) -> Result<reqwest::Url, String> {
        let host = self.base_url.as_deref().unwrap_or("wss://api.deepgram.com");
        let mut url = reqwest::Url::parse(host).map_err(|error| error.to_string())?;
        if let Protocol::Flux { eager } = self.protocol {
            return flux::listen_url(self, url, eager);
        }
        url.path_segments_mut()
            .map_err(|_| "invalid Deepgram base URL")?
            .pop_if_empty()
            .extend(["v1", "listen"]);
        {
            let mut query = url.query_pairs_mut();
            query
                .append_pair("model", &self.model)
                .append_pair("encoding", &self.encoding)
                .append_pair("sample_rate", &self.sample_rate.to_string())
                .append_pair("channels", &self.channels.to_string());
            if let Some(language) = &self.language {
                query.append_pair("language", language);
            }
            for hint in &self.language_hints {
                query.append_pair("language_hint", hint);
            }
            if let Some(enabled) = self.redact_usage {
                query.append_pair("redact_usage", if enabled { "true" } else { "false" });
            }
            for (name, enabled) in [
                ("interim_results", self.interim_results),
                ("punctuate", self.punctuate),
                ("vad_events", self.vad_events),
                ("smart_format", self.smart_format),
                ("profanity_filter", self.profanity_filter),
            ] {
                if enabled {
                    query.append_pair(name, "true");
                }
            }
            if let Some(ms) = self.utterance_end_ms {
                query.append_pair("utterance_end_ms", &ms.to_string());
            }
        }
        Ok(url)
    }

    /// Establish the WebSocket connection and spawn the reader task.
    async fn connect(&mut self, ctx: &ProcessorContext) -> Result<(), String> {
        let url_str = self.build_ws_url()?.to_string();
        tracing::debug!("DeepgramSTTService: connecting to {}", url_str);

        // Build a request with the Authorization header.
        let mut request = url_str
            .into_client_request()
            .map_err(|e| format!("Failed to build WebSocket request: {}", e))?;

        request.headers_mut().insert(
            "Authorization",
            HeaderValue::from_str(&format!("Token {}", self.api_key))
                .map_err(|e| format!("Invalid API key header value: {}", e))?,
        );

        let ws_result =
            tokio::time::timeout(std::time::Duration::from_secs(10), connect_async(request)).await;
        let (ws_stream, _response) = match ws_result {
            Ok(Ok((stream, resp))) => (stream, resp),
            Ok(Err(e)) => {
                return Err(format!("WebSocket connection failed: {}", e));
            }
            Err(_) => {
                return Err("WebSocket connection timed out after 10s".to_string());
            }
        };

        tracing::debug!("DeepgramSTTService: WebSocket connection established");

        let (sink, mut stream) = ws_stream.split();
        let flux = if let Protocol::Flux { eager } = self.protocol {
            flux::wait_for_connected(&mut stream, ctx.cancel_token()).await?;
            Some(flux::Turns::new(eager, &self.model))
        } else {
            None
        };
        let sender = Arc::new(Mutex::new(sink));
        self.ws_sender = Some(sender);

        // Spawn the background reader task.
        let downstream = ctx.downstream_sender();
        let upstream = ctx.upstream_sender();
        let user_id = self.user_id.clone();
        let vad_events = self.vad_events;
        let transforms = self.transforms.clone();

        self.reader_stop = CancellationToken::new();
        let stop = self.reader_stop.clone();
        let reader_handle = tokio::spawn(async move {
            if let Some(turns) = flux {
                flux::read(
                    stream, downstream, upstream, user_id, transforms, turns, stop,
                )
                .await;
            } else {
                Self::ws_reader_loop(
                    stream, downstream, upstream, user_id, vad_events, transforms,
                )
                .await;
            }
        });

        self.ws_reader_task = Some(reader_handle);
        Ok(())
    }

    /// Background task that reads messages from the Deepgram WebSocket and
    /// publishes rewritten transcripts as soon as the provider sends them.
    async fn ws_reader_loop(
        mut stream: WsStream,
        downstream: tokio::sync::mpsc::UnboundedSender<FrameEnum>,
        upstream: tokio::sync::mpsc::UnboundedSender<FrameEnum>,
        user_id: String,
        vad_events: bool,
        transforms: TranscriptionTransforms,
    ) {
        while let Some(msg_result) = stream.next().await {
            let msg = match msg_result {
                Ok(m) => m,
                Err(e) => {
                    tracing::error!("DeepgramSTTService: WebSocket read error: {}", e);
                    break;
                }
            };

            match msg {
                Message::Text(text) => {
                    if let Some(mut frame) = Self::parse_message(&text, &user_id, vad_events) {
                        transforms.apply(&mut frame).await;
                        let destination = if matches!(frame, FrameEnum::Error(_)) {
                            &upstream
                        } else {
                            &downstream
                        };
                        if destination.send(frame).is_err() {
                            break;
                        }
                    }
                }
                Message::Close(close_frame) => {
                    tracing::debug!(
                        "DeepgramSTTService: WebSocket closed by server: {:?}",
                        close_frame
                    );
                    break;
                }
                Message::Ping(_) | Message::Pong(_) | Message::Binary(_) => {
                    // Pings are handled automatically by tungstenite.
                    // Binary messages from Deepgram are unexpected but harmless.
                }
                Message::Frame(_) => {}
            }
        }

        tracing::debug!("DeepgramSTTService: WebSocket reader loop ended");
    }

    fn parse_message(text: &str, user_id: &str, vad_events: bool) -> Option<FrameEnum> {
        // Report locations rather than provider payloads, which can contain raw speech.
        let log_error = |e: serde_json::Error| {
            tracing::warn!(
                line = e.line(),
                column = e.column(),
                "Deepgram: malformed response"
            );
        };
        let envelope: DgTypeOnly = serde_json::from_str(text).map_err(log_error).ok()?;
        match envelope.msg_type.as_deref()? {
            "Results" => {
                let result: DgResult = serde_json::from_str(text).map_err(log_error).ok()?;
                let alternative = result.channel?.alternatives.into_iter().next()?;
                let finalized = vad_events
                    && result.speech_final == Some(true)
                    && result.is_final == Some(true);
                if alternative.transcript.is_empty() {
                    return finalized
                        .then(|| TranscriptionFinalizedFrame::new(user_id, now_iso8601()).into());
                }
                let language = alternative.languages.into_iter().next();
                let raw = serde_json::from_str(text).ok();
                if result.is_final == Some(true) {
                    let mut frame =
                        TranscriptionFrame::new(alternative.transcript, user_id, now_iso8601());
                    frame.language = language;
                    frame.finalized = finalized;
                    frame.result = raw;
                    Some(frame.into())
                } else {
                    let mut frame = InterimTranscriptionFrame::new(
                        alternative.transcript,
                        user_id,
                        now_iso8601(),
                    );
                    frame.language = language;
                    frame.result = raw;
                    Some(frame.into())
                }
            }
            "SpeechStarted" if vad_events => Some(UserStartedSpeakingFrame::new().into()),
            "UtteranceEnd" if vad_events => Some(UserStoppedSpeakingFrame::new().into()),
            "Error" => {
                let error: DgError = serde_json::from_str(text).map_err(log_error).ok()?;
                let description = error
                    .description
                    .or(error.message)
                    .unwrap_or_else(|| "Unknown Deepgram error".to_owned());
                Some(ErrorFrame::new(format!("Deepgram error: {description}"), false).into())
            }
            _ => None,
        }
    }

    /// Send a close message over the WebSocket and tear down the connection.
    async fn disconnect(&mut self) {
        self.reader_stop.cancel();
        // Signal the WebSocket to close gracefully.
        if let Some(sender) = self.ws_sender.take() {
            let mut sink = sender.lock().await;
            if let Err(e) = sink
                .send(Message::Text(r#"{"type": "CloseStream"}"#.to_string()))
                .await
            {
                tracing::debug!("DeepgramSTTService: error sending CloseStream: {}", e);
            }
            if let Err(e) = sink.close().await {
                tracing::debug!("DeepgramSTTService: error closing WebSocket sink: {}", e);
            }
        }

        // Wait for the reader task to finish.
        if let Some(handle) = self.ws_reader_task.take() {
            // Give the reader a short window to finish, then abort.
            let abort_handle = handle.abort_handle();
            let timeout_result =
                tokio::time::timeout(std::time::Duration::from_secs(5), handle).await;
            match timeout_result {
                Ok(Ok(())) => {
                    tracing::debug!("DeepgramSTTService: reader task finished cleanly");
                }
                Ok(Err(e)) => {
                    tracing::warn!("DeepgramSTTService: reader task panicked: {}", e);
                }
                Err(_) => {
                    tracing::warn!("DeepgramSTTService: reader task timed out, aborting");
                    abort_handle.abort();
                }
            }
        }

        tracing::debug!("DeepgramSTTService: disconnected");
    }
}

// ---------------------------------------------------------------------------
// Utility
// ---------------------------------------------------------------------------

/// Return the current time as an ISO 8601 string.
fn now_iso8601() -> String {
    crate::utils::helpers::now_iso8601()
}

// ---------------------------------------------------------------------------
// Trait implementations
// ---------------------------------------------------------------------------

impl fmt::Debug for DeepgramSTTService {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DeepgramSTTService")
            .field("id", &self.id)
            .field("name", &self.name)
            .field("model", &self.model)
            .field("sample_rate", &self.sample_rate)
            .field("encoding", &self.encoding)
            .field("connected", &self.ws_sender.is_some())
            .finish()
    }
}

impl fmt::Display for DeepgramSTTService {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.name)
    }
}

#[async_trait]
impl Processor for DeepgramSTTService {
    fn name(&self) -> &str {
        &self.name
    }

    fn id(&self) -> u64 {
        self.id
    }

    fn weight(&self) -> ProcessorWeight {
        ProcessorWeight::Heavy
    }

    async fn process(
        &mut self,
        frame: FrameEnum,
        direction: FrameDirection,
        ctx: &ProcessorContext,
    ) {
        match frame {
            // -- StartFrame: establish WebSocket connection -------------------
            FrameEnum::Start(ref sf) => {
                // Extract sample_rate from StartFrame if present.
                if sf.audio_in_sample_rate > 0 {
                    self.sample_rate = sf.audio_in_sample_rate;
                }

                ctx.send_downstream(frame);
                match self.connect(ctx).await {
                    Ok(()) => {
                        tracing::info!("DeepgramSTTService: connected successfully");
                    }
                    Err(e) => {
                        tracing::error!("DeepgramSTTService: connection failed: {}", e);
                        let error_frame = FrameEnum::Error(ErrorFrame::new(
                            format!("Deepgram connection failed: {}", e),
                            matches!(self.protocol, Protocol::Flux { .. }),
                        ));
                        ctx.send_upstream(error_frame);
                    }
                }
            }

            // -- InputAudioRawFrame: forward audio to Deepgram ---------------
            FrameEnum::InputAudioRaw(audio_frame) => {
                if matches!(self.protocol, Protocol::Flux { .. })
                    && (audio_frame.audio.num_channels != 1
                        || audio_frame.audio.sample_rate != self.sample_rate
                        || !audio_frame.audio.audio.len().is_multiple_of(2))
                {
                    ctx.send_upstream(
                        ErrorFrame::non_fatal(
                            "Deepgram Flux requires mono 16-bit PCM at the negotiated sample rate",
                        )
                        .into(),
                    );
                    return;
                }
                if let Some(ref sender) = self.ws_sender {
                    let mut sink = sender.lock().await;
                    // Take ownership of the audio bytes — no clone needed since
                    // STT consumes the frame (not forwarded downstream).
                    if let Err(e) = sink.send(Message::Binary(audio_frame.audio.audio)).await {
                        tracing::error!("DeepgramSTTService: failed to send audio: {}", e);
                        // Drop the sink lock and clear ws_sender so next frame triggers reconnect.
                        drop(sink);
                        self.ws_sender = None;
                        let error_frame = FrameEnum::Error(ErrorFrame::new(
                            format!("Failed to send audio to Deepgram: {}", e),
                            false,
                        ));
                        ctx.send_upstream(error_frame);
                    }
                } else {
                    tracing::warn!(
                        "DeepgramSTTService: received audio but WebSocket is not connected"
                    );
                }
                // Audio frames are consumed by the STT service; do NOT push downstream.
            }

            // -- EndFrame: graceful shutdown ----------------------------------
            FrameEnum::End(_) => {
                self.disconnect().await;
                // Pass EndFrame downstream.
                ctx.send_downstream(frame);
            }

            // -- CancelFrame: immediate shutdown -----------------------------
            FrameEnum::Cancel(_) => {
                self.disconnect().await;
                ctx.send_downstream(frame);
            }

            // Apply the same outbound policy to transcripts sent through the service.
            mut other => {
                if direction == FrameDirection::Downstream {
                    self.transforms.apply(&mut other).await;
                }
                match direction {
                    FrameDirection::Downstream => ctx.send_downstream(other),
                    FrameDirection::Upstream => ctx.send_upstream(other),
                }
            }
        }
    }

    async fn cleanup(&mut self) {
        self.disconnect().await;
    }
}

#[async_trait]
impl AIService for DeepgramSTTService {
    fn model(&self) -> Option<&str> {
        Some(&self.model)
    }

    async fn stop(&mut self) {
        self.disconnect().await;
    }

    async fn cancel(&mut self) {
        self.disconnect().await;
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_build_ws_url_defaults() {
        let stt = DeepgramSTTService::new("test-key".to_string());
        let url = stt.build_ws_url().unwrap().to_string();
        assert!(url.starts_with("wss://api.deepgram.com/v1/listen?"));
        assert!(url.contains("model=nova-2"));
        assert!(url.contains("encoding=linear16"));
        assert!(url.contains("sample_rate=16000"));
        assert!(url.contains("channels=1"));
        assert!(url.contains("language=en"));
        assert!(url.contains("interim_results=true"));
        assert!(url.contains("punctuate=true"));
        assert!(url.contains("profanity_filter=true"));
        // VAD events off by default.
        assert!(!url.contains("vad_events=true"));
    }

    #[test]
    fn test_build_ws_url_custom() {
        let stt = DeepgramSTTService::new("test-key".to_string())
            .with_model("nova-3")
            .with_sample_rate(48000)
            .with_language("es")
            .with_language_hints(["es-MX", "en-US"])
            .with_redact_usage(true)
            .with_vad_events(true)
            .with_utterance_end_ms(1000)
            .with_smart_format(true)
            .with_base_url("wss://custom.deepgram.example.com");

        let url = stt.build_ws_url().unwrap().to_string();
        assert!(url.starts_with("wss://custom.deepgram.example.com/v1/listen?"));
        assert!(url.contains("model=nova-3"));
        assert!(url.contains("sample_rate=48000"));
        assert!(url.contains("language=es"));
        assert!(url.contains("language_hint=es-MX&language_hint=en-US&redact_usage=true"));
        assert!(url.contains("vad_events=true"));
        assert!(url.contains("utterance_end_ms=1000"));
        assert!(url.contains("smart_format=true"));
    }

    #[test]
    fn test_builder_chain() {
        let stt = DeepgramSTTService::new("key".to_string())
            .with_model("nova-2-general")
            .with_encoding("opus")
            .with_channels(2)
            .with_interim_results(false)
            .with_punctuate(false)
            .with_profanity_filter(false)
            .with_user_id("user-123");

        assert_eq!(stt.model, "nova-2-general");
        assert_eq!(stt.encoding, "opus");
        assert_eq!(stt.channels, 2);
        assert!(!stt.interim_results);
        assert!(!stt.punctuate);
        assert!(!stt.profanity_filter);
        assert_eq!(stt.user_id, "user-123");
    }

    #[test]
    fn test_parse_transcription_result() {
        let json = r#"{
            "type": "Results",
            "channel": {
                "alternatives": [{
                    "transcript": "hello world",
                    "confidence": 0.98,
                    "words": [],
                    "languages": ["en"]
                }]
            },
            "is_final": true,
            "speech_final": true,
            "duration": 1.5,
            "start": 0.0
        }"#;

        let result: DgResult = serde_json::from_str(json).unwrap();
        assert_eq!(result.msg_type.as_deref(), Some("Results"));
        assert!(result.is_final.unwrap());
        let channel = result.channel.unwrap();
        assert_eq!(channel.alternatives[0].transcript, "hello world");
        assert_eq!(channel.alternatives[0].confidence, 0.98);
        assert_eq!(channel.alternatives[0].languages, vec!["en"]);
    }

    #[test]
    fn test_parse_interim_result() {
        let json = r#"{
            "type": "Results",
            "channel": {
                "alternatives": [{
                    "transcript": "hel",
                    "confidence": 0.85,
                    "words": [],
                    "languages": []
                }]
            },
            "is_final": false,
            "duration": 0.5,
            "start": 0.0
        }"#;

        let result: DgResult = serde_json::from_str(json).unwrap();
        assert!(!result.is_final.unwrap());
        assert_eq!(result.channel.unwrap().alternatives[0].transcript, "hel");
    }

    #[test]
    fn test_parse_speech_started() {
        let json = r#"{
            "type": "SpeechStarted",
            "channel": [0],
            "timestamp": 1.23
        }"#;

        let event: DgSpeechStarted = serde_json::from_str(json).unwrap();
        assert_eq!(event.msg_type, "SpeechStarted");
        assert_eq!(event.timestamp, Some(1.23));
    }

    #[test]
    fn test_parse_error() {
        let json = r#"{
            "type": "Error",
            "description": "Something went wrong",
            "message": "Bad request",
            "variant": "error"
        }"#;

        let error: DgError = serde_json::from_str(json).unwrap();
        assert_eq!(error.description.as_deref(), Some("Something went wrong"));
        assert_eq!(error.message.as_deref(), Some("Bad request"));
    }

    #[test]
    fn test_handle_ws_text_message_final_transcription() {
        let json = r#"{
            "type": "Results",
            "channel": {
                "alternatives": [{
                    "transcript": "hello world",
                    "confidence": 0.98,
                    "words": [],
                    "languages": ["en"]
                }]
            },
            "is_final": true,
            "speech_final": true,
            "duration": 1.5,
            "start": 0.0
        }"#;

        let parsed = DeepgramSTTService::parse_message(json, "user-1", false);

        let frame = parsed.unwrap();
        let transcription = match &frame {
            FrameEnum::Transcription(f) => f,
            _ => panic!("Expected TranscriptionFrame"),
        };
        assert_eq!(transcription.text, "hello world");
        assert_eq!(transcription.user_id, "user-1");
        assert_eq!(transcription.language, Some("en".to_string()));
    }

    #[test]
    fn test_handle_ws_text_message_interim_transcription() {
        let json = r#"{
            "type": "Results",
            "channel": {
                "alternatives": [{
                    "transcript": "hel",
                    "confidence": 0.7,
                    "words": [],
                    "languages": []
                }]
            },
            "is_final": false,
            "duration": 0.3,
            "start": 0.0
        }"#;

        let parsed = DeepgramSTTService::parse_message(json, "user-2", false);

        let frame = parsed.unwrap();
        let interim = match &frame {
            FrameEnum::InterimTranscription(f) => f,
            _ => panic!("Expected InterimTranscriptionFrame"),
        };
        assert_eq!(interim.text, "hel");
        assert_eq!(interim.user_id, "user-2");
    }

    #[test]
    fn test_handle_ws_text_message_speech_started_vad_enabled() {
        let json = r#"{"type": "SpeechStarted", "channel": [0], "timestamp": 1.0}"#;

        let parsed = DeepgramSTTService::parse_message(json, "user", true);

        let frame = parsed.unwrap();
        assert!(matches!(&frame, FrameEnum::UserStartedSpeaking(_)));
    }

    #[test]
    fn test_handle_ws_text_message_speech_started_vad_disabled() {
        let json = r#"{"type": "SpeechStarted", "channel": [0], "timestamp": 1.0}"#;

        // When VAD events are disabled, SpeechStarted should not produce a frame.
        let parsed = DeepgramSTTService::parse_message(json, "user", false);

        assert!(parsed.is_none());
    }

    #[test]
    fn test_handle_ws_text_message_empty_transcript_ignored() {
        let json = r#"{
            "type": "Results",
            "channel": {
                "alternatives": [{
                    "transcript": "",
                    "confidence": 0.0,
                    "words": [],
                    "languages": []
                }]
            },
            "is_final": true,
            "duration": 0.0,
            "start": 0.0
        }"#;

        let parsed = DeepgramSTTService::parse_message(json, "user", false);

        // Empty transcripts should not produce frames.
        assert!(parsed.is_none());
    }

    #[test]
    fn test_handle_ws_text_message_error() {
        let json = r#"{
            "type": "Error",
            "description": "Rate limit exceeded",
            "message": "Too many requests"
        }"#;

        let parsed = DeepgramSTTService::parse_message(json, "user", false);

        let frame = parsed.unwrap();
        let error = match &frame {
            FrameEnum::Error(f) => f,
            _ => panic!("Expected ErrorFrame"),
        };
        assert!(error.error.contains("Rate limit exceeded"));
        assert!(!error.fatal);
    }

    #[test]
    fn test_display_and_debug() {
        let stt = DeepgramSTTService::new("key".to_string());
        let display = format!("{}", stt);
        assert!(display.contains("DeepgramSTTService"));
        let debug = format!("{:?}", stt);
        assert!(debug.contains("DeepgramSTTService"));
        assert!(debug.contains("nova-2"));
    }

    #[test]
    fn test_model_trait() {
        let stt = DeepgramSTTService::new("key".to_string()).with_model("nova-3");
        assert_eq!(AIService::model(&stt), Some("nova-3"));
    }
}

#[cfg(test)]
mod transforms_test {
    use super::*;
    use crate::frames::{EndFrame, StartFrame};
    use crate::services::shared::transcription::TranscriptionType;
    use std::time::Duration;
    use tokio::net::TcpListener;
    use tokio::sync::mpsc;
    use tokio::time::timeout;

    #[tokio::test]
    async fn live_reader_rewrites_before_any_transcript_leaves_the_service() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(socket).await.unwrap();
            for final_result in [false, true] {
                let message = serde_json::json!({"type":"Results", "is_final":final_result,"speech_final":final_result,
                    "channel":{"alternatives":[{"transcript":"private name","confidence":0.99,"languages":["en"]}]}});
                ws.send(Message::Text(message.to_string())).await.unwrap();
            }
            let _ = ws.next().await;
        });
        let transforms = TranscriptionTransforms::default();
        transforms.add(None, |s, _| async move { s.replace("private", "public") });
        transforms.add(Some(TranscriptionType::Final), |s, _| async move {
            s.to_uppercase()
        });
        let mut stt = DeepgramSTTService::new("fake")
            .with_user_id("u")
            .with_vad_events(true)
            .with_transcription_transforms(transforms)
            .with_base_url(format!("ws://{address}"));
        let (down, mut out) = mpsc::unbounded_channel();
        let (up, mut errors) = mpsc::unbounded_channel();
        let ctx = ProcessorContext::for_test(down, up);
        timeout(Duration::from_secs(3), async {
            stt.process(StartFrame::default().into(),FrameDirection::Downstream,&ctx).await;
            assert!(matches!(out.recv().await.unwrap(),FrameEnum::Start(_)));
            assert!(matches!(out.recv().await.unwrap(),FrameEnum::InterimTranscription(f)
                if f.text=="public name" && f.result.is_none() && f.user_id=="u" && f.language.as_deref()==Some("en")));
            assert!(matches!(out.recv().await.unwrap(),FrameEnum::Transcription(f)
                if f.text=="PUBLIC NAME" && f.result.is_none() && f.finalized && !f.timestamp.is_empty()));
            stt.process(EndFrame::new().into(),FrameDirection::Downstream,&ctx).await;
            server.await.unwrap();
        }).await.unwrap();
        assert!(errors.try_recv().is_err());
    }
}
