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
use std::time::Duration;

use async_trait::async_trait;
use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message;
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
use crate::services::{connect_ws, endpoint_url, AIService, ServiceError, TaskGuard, WsStream};

// ---------------------------------------------------------------------------
// Deepgram WebSocket JSON response types
// ---------------------------------------------------------------------------

/// A message on the Nova (`/v1/listen`) stream.
#[derive(Debug, Deserialize)]
#[serde(tag = "type")]
enum NovaMessage {
    Results(NovaResults),
    SpeechStarted,
    UtteranceEnd,
    Error(NovaError),
    #[serde(other)]
    Other,
}

#[derive(Debug, Deserialize)]
struct NovaResults {
    channel: Option<NovaChannel>,
    is_final: Option<bool>,
    speech_final: Option<bool>,
}

#[derive(Debug, Deserialize)]
struct NovaChannel {
    alternatives: Vec<NovaAlternative>,
}

#[derive(Debug, Deserialize)]
struct NovaAlternative {
    transcript: String,
    #[serde(default)]
    languages: Vec<String>,
}

#[derive(Debug, Deserialize)]
struct NovaError {
    description: Option<String>,
    message: Option<String>,
}

// ---------------------------------------------------------------------------
// Connection supervision
// ---------------------------------------------------------------------------

/// Sent before closing so Deepgram flushes the results it still holds.
const CLOSE_STREAM: &str = r#"{"type": "CloseStream"}"#;
/// How long a closing Nova stream may take to deliver its last results.
const DRAIN_GRACE: Duration = Duration::from_secs(5);
/// Delay before the first reconnect attempt; doubles per failed attempt.
const RECONNECT_BASE: Duration = Duration::from_millis(250);
/// Longest delay between reconnect attempts.
const RECONNECT_MAX: Duration = Duration::from_secs(8);
/// Audio packets buffered between the pipeline and the socket.
const AUDIO_BACKLOG: usize = 64;

#[derive(Clone, Copy)]
enum Protocol {
    Nova,
    Flux { eager: bool },
}

/// The service's side of its connection.
enum Link {
    /// No connection: before `StartFrame`, after `EndFrame` or `CancelFrame`,
    /// or after a failure that reconnecting cannot repair.
    Idle,
    /// A supervisor task owns the socket and receives audio over `audio`.
    Supervised {
        audio: mpsc::Sender<Vec<u8>>,
        stop: CancellationToken,
        supervisor: TaskGuard,
    },
}

/// Everything needed to open, and reopen, the provider connection.
struct Endpoint {
    url: reqwest::Url,
    api_key: String,
    protocol: Protocol,
    model: String,
}

impl Endpoint {
    async fn connect(
        &self,
        cancelled: &CancellationToken,
    ) -> Result<(WsStream, Decoder), ServiceError> {
        let authorization = format!("Token {}", self.api_key);
        let mut socket = connect_ws(&self.url, &[("authorization", &authorization)]).await?;
        let decoder = match self.protocol {
            Protocol::Nova => Decoder::Nova,
            Protocol::Flux { eager } => {
                flux::wait_for_connected(&mut socket, cancelled).await?;
                Decoder::Flux(flux::Turns::new(eager, &self.model))
            }
        };
        Ok((socket, decoder))
    }
}

/// Per-connection interpretation of provider messages.
enum Decoder {
    Nova,
    Flux(flux::Turns),
}

/// The supervisor's view of the socket.
enum Socket {
    Open(Box<WsStream>, Decoder),
    /// The connection was lost; `attempt` failed reconnects have been made.
    Retrying {
        attempt: u32,
    },
}

/// Why streaming over one socket ended.
enum StreamEnd {
    /// The service asked for the connection to close, or the pipeline is gone.
    Stopped,
    Lost(ServiceError),
}

fn reconnect_delay(attempt: u32) -> Duration {
    RECONNECT_BASE
        .saturating_mul(1 << attempt.min(16))
        .min(RECONNECT_MAX)
}

/// Owns the provider socket: writes audio, publishes transcripts and replaces
/// a lost Nova connection.
struct Supervisor {
    endpoint: Endpoint,
    audio: mpsc::Receiver<Vec<u8>>,
    downstream: mpsc::UnboundedSender<FrameEnum>,
    upstream: mpsc::UnboundedSender<FrameEnum>,
    stop: CancellationToken,
    user_id: String,
    vad_events: bool,
    transforms: TranscriptionTransforms,
}

impl Supervisor {
    async fn run(mut self, mut socket: Socket) {
        loop {
            socket = match socket {
                Socket::Open(mut stream, mut decoder) => {
                    let error = match self.stream(&mut stream, &mut decoder).await {
                        StreamEnd::Stopped => return,
                        StreamEnd::Lost(error) => error,
                    };
                    drop(stream);
                    match decoder {
                        // Flux turn state lives on the connection, so a lost
                        // connection ends the session.
                        Decoder::Flux(mut turns) => {
                            if let Some(cancel) = turns.withdraw() {
                                let _ = self.downstream.send(cancel);
                            }
                            let frame = ErrorFrame::new(format!("Deepgram Flux: {error}"), true);
                            let _ = self.upstream.send(frame.into());
                            return;
                        }
                        Decoder::Nova => {
                            tracing::warn!(%error, "DeepgramSTTService: connection lost, reconnecting");
                            let frame = error.error_frame("Deepgram connection lost, reconnecting");
                            if self.upstream.send(frame.into()).is_err() {
                                return;
                            }
                            Socket::Retrying { attempt: 0 }
                        }
                    }
                }
                Socket::Retrying { attempt } => match self.reconnect(attempt).await {
                    None => return,
                    Some(Ok((stream, decoder))) => {
                        tracing::info!(attempt, "DeepgramSTTService: reconnected");
                        Socket::Open(Box::new(stream), decoder)
                    }
                    Some(Err(error)) if error.category().is_permanent() => {
                        tracing::error!(%error, "DeepgramSTTService: reconnect refused");
                        let frame = error.error_frame("Deepgram refused the reconnect");
                        let _ = self.upstream.send(frame.into());
                        return;
                    }
                    Some(Err(error)) => {
                        tracing::warn!(%error, attempt, "DeepgramSTTService: reconnect failed");
                        Socket::Retrying {
                            attempt: attempt.saturating_add(1),
                        }
                    }
                },
            };
        }
    }

    /// Pump audio out and transcripts in until the socket fails or the
    /// service stops.
    async fn stream(&mut self, socket: &mut WsStream, decoder: &mut Decoder) -> StreamEnd {
        loop {
            tokio::select! {
                biased;
                _ = self.stop.cancelled() => {
                    self.close(socket, decoder).await;
                    return StreamEnd::Stopped;
                }
                inbound = socket.next() => match inbound {
                    Some(Ok(Message::Close(_))) | None => {
                        return StreamEnd::Lost(ServiceError::Closed);
                    }
                    Some(Ok(message)) => match self.publish(decoder, &message).await {
                        Ok(true) => {}
                        Ok(false) => return StreamEnd::Stopped,
                        Err(error) => return StreamEnd::Lost(error),
                    },
                    Some(Err(error)) => {
                        return StreamEnd::Lost(ServiceError::Receive(Box::new(error)));
                    }
                },
                chunk = self.audio.recv() => match chunk {
                    Some(pcm) => {
                        if let Err(error) = socket.send(Message::Binary(pcm)).await {
                            return StreamEnd::Lost(ServiceError::Send(Box::new(error)));
                        }
                    }
                    None => {
                        self.close(socket, decoder).await;
                        return StreamEnd::Stopped;
                    }
                },
            }
        }
    }

    /// Decode one provider message and send the frames it produces. Returns
    /// `false` once the pipeline no longer accepts frames.
    async fn publish(
        &self,
        decoder: &mut Decoder,
        message: &Message,
    ) -> Result<bool, ServiceError> {
        let frames = match (decoder, message) {
            (Decoder::Nova, Message::Text(text)) => {
                DeepgramSTTService::parse_message(text, &self.user_id, self.vad_events)
                    .into_iter()
                    .collect()
            }
            (Decoder::Flux(turns), Message::Text(text)) => {
                turns.receive(text.as_bytes(), &self.user_id)?
            }
            (Decoder::Flux(turns), Message::Binary(bytes)) => {
                turns.receive(bytes, &self.user_id)?
            }
            _ => Vec::new(),
        };
        for mut frame in frames {
            self.transforms.apply(&mut frame).await;
            let destination = if matches!(frame, FrameEnum::Error(_)) {
                &self.upstream
            } else {
                &self.downstream
            };
            if destination.send(frame).is_err() {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Close the stream on request. A Nova stream still delivers the results
    /// Deepgram flushes before it closes its side.
    async fn close(&self, socket: &mut WsStream, decoder: &mut Decoder) {
        if let Err(error) = socket.send(Message::Text(CLOSE_STREAM.to_owned())).await {
            tracing::debug!(%error, "DeepgramSTTService: error sending CloseStream");
        }
        if let Err(error) = socket.close(None).await {
            tracing::debug!(%error, "DeepgramSTTService: error closing WebSocket");
        }
        if matches!(decoder, Decoder::Flux(_)) {
            return;
        }
        let drain = async {
            while let Some(Ok(message)) = socket.next().await {
                if !matches!(self.publish(decoder, &message).await, Ok(true)) {
                    break;
                }
            }
        };
        if tokio::time::timeout(DRAIN_GRACE, drain).await.is_err() {
            tracing::warn!("DeepgramSTTService: provider did not close the stream in time");
        }
    }

    /// Wait out the backoff and try to connect once. Audio that arrives in
    /// the meantime is stale by the time a connection exists, so it is
    /// discarded. Returns `None` when the service stops first.
    async fn reconnect(
        &mut self,
        attempt: u32,
    ) -> Option<Result<(WsStream, Decoder), ServiceError>> {
        let connect = async {
            tokio::time::sleep(reconnect_delay(attempt)).await;
            self.endpoint.connect(&self.stop).await
        };
        tokio::pin!(connect);
        loop {
            tokio::select! {
                biased;
                _ = self.stop.cancelled() => return None,
                result = &mut connect => return Some(result),
                chunk = self.audio.recv() => {
                    chunk?;
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------
// DeepgramSTTService
// ---------------------------------------------------------------------------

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

    link: Link,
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
            id: crate::utils::id::obj_id(),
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
            link: Link::Idle,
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
    fn build_ws_url(&self) -> Result<reqwest::Url, ServiceError> {
        let host = self.base_url.as_deref().unwrap_or("wss://api.deepgram.com");
        if let Protocol::Flux { eager } = self.protocol {
            return flux::listen_url(self, host, eager);
        }
        let mut url = endpoint_url(host, &["v1", "listen"])?;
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

    /// Open the connection and hand it to a supervisor task. A Nova
    /// connection that cannot be opened yet is retried in the background
    /// unless the provider rejected the request outright.
    async fn connect(&mut self, ctx: &ProcessorContext) -> Result<(), ServiceError> {
        let endpoint = Endpoint {
            url: self.build_ws_url()?,
            api_key: self.api_key.clone(),
            protocol: self.protocol,
            model: self.model.clone(),
        };
        tracing::debug!(url = %endpoint.url, "DeepgramSTTService: connecting");
        let (socket, outcome) = match endpoint.connect(ctx.cancel_token()).await {
            Ok((stream, decoder)) => (Socket::Open(Box::new(stream), decoder), Ok(())),
            Err(error)
                if matches!(self.protocol, Protocol::Nova)
                    && !error.category().is_permanent()
                    && !matches!(error, ServiceError::Cancelled) =>
            {
                (Socket::Retrying { attempt: 0 }, Err(error))
            }
            Err(error) => return Err(error),
        };

        let (audio, audio_rx) = mpsc::channel(AUDIO_BACKLOG);
        let stop = CancellationToken::new();
        let supervisor = Supervisor {
            endpoint,
            audio: audio_rx,
            downstream: ctx.downstream_sender(),
            upstream: ctx.upstream_sender(),
            stop: stop.clone(),
            user_id: self.user_id.clone(),
            vad_events: self.vad_events,
            transforms: self.transforms.clone(),
        };
        self.link = Link::Supervised {
            audio,
            stop,
            supervisor: TaskGuard::spawn(supervisor.run(socket)),
        };
        outcome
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
        // The raw message travels with the transcript, so parse the text once
        // and read the typed view out of the parsed tree.
        let raw: serde_json::Value = serde_json::from_str(text).map_err(log_error).ok()?;
        match NovaMessage::deserialize(&raw).map_err(log_error).ok()? {
            NovaMessage::Results(results) => {
                let is_final = results.is_final == Some(true);
                let alternative = results.channel?.alternatives.into_iter().next()?;
                let finalized = vad_events && results.speech_final == Some(true) && is_final;
                if alternative.transcript.is_empty() {
                    return finalized
                        .then(|| TranscriptionFinalizedFrame::new(user_id, now_iso8601()).into());
                }
                let language = alternative.languages.into_iter().next();
                if is_final {
                    let mut frame =
                        TranscriptionFrame::new(alternative.transcript, user_id, now_iso8601());
                    frame.language = language;
                    frame.finalized = finalized;
                    frame.result = Some(raw);
                    Some(frame.into())
                } else {
                    let mut frame = InterimTranscriptionFrame::new(
                        alternative.transcript,
                        user_id,
                        now_iso8601(),
                    );
                    frame.language = language;
                    frame.result = Some(raw);
                    Some(frame.into())
                }
            }
            NovaMessage::SpeechStarted if vad_events => {
                Some(UserStartedSpeakingFrame::new().into())
            }
            NovaMessage::UtteranceEnd if vad_events => Some(UserStoppedSpeakingFrame::new().into()),
            NovaMessage::Error(error) => {
                let description = error
                    .description
                    .or(error.message)
                    .unwrap_or_else(|| "Unknown Deepgram error".to_owned());
                Some(ErrorFrame::new(format!("Deepgram error: {description}"), false).into())
            }
            NovaMessage::SpeechStarted | NovaMessage::UtteranceEnd | NovaMessage::Other => None,
        }
    }

    /// Close the connection, letting the supervisor flush pending results.
    async fn disconnect(&mut self) {
        if let Link::Supervised {
            stop, supervisor, ..
        } = std::mem::replace(&mut self.link, Link::Idle)
        {
            stop.cancel();
            supervisor
                .finish(DRAIN_GRACE + Duration::from_secs(1))
                .await;
            tracing::debug!("DeepgramSTTService: disconnected");
        }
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
            .field("connected", &matches!(self.link, Link::Supervised { .. }))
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
            FrameEnum::Start(ref sf) => {
                if sf.audio_in_sample_rate > 0 {
                    self.sample_rate = sf.audio_in_sample_rate;
                }

                ctx.send_downstream(frame);
                self.disconnect().await;
                match self.connect(ctx).await {
                    Ok(()) => tracing::info!("DeepgramSTTService: connected successfully"),
                    Err(error) => {
                        tracing::error!(%error, "DeepgramSTTService: connection failed");
                        let fatal = matches!(self.protocol, Protocol::Flux { .. });
                        let frame =
                            ErrorFrame::new(format!("Deepgram connection failed: {error}"), fatal)
                                .with_category(error.category());
                        ctx.send_upstream(frame.into());
                    }
                }
            }

            // Audio is consumed here and never forwarded downstream.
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
                match &self.link {
                    Link::Supervised { audio, .. } => {
                        if audio.send(audio_frame.audio.audio).await.is_err() {
                            // The supervisor reported why it gave up.
                            self.link = Link::Idle;
                        }
                    }
                    Link::Idle => tracing::warn!(
                        "DeepgramSTTService: received audio but WebSocket is not connected"
                    ),
                }
            }

            FrameEnum::End(_) | FrameEnum::Cancel(_) => {
                self.disconnect().await;
                ctx.send_downstream(frame);
            }

            // Apply the same outbound policy to transcripts sent through the service.
            mut other => {
                if direction == FrameDirection::Downstream {
                    self.transforms.apply(&mut other).await;
                }
                ctx.send(other, direction);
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
    fn invalid_base_url_is_a_configuration_error() {
        let stt = DeepgramSTTService::new("key").with_base_url("not a url");
        assert!(matches!(stt.build_ws_url(), Err(ServiceError::Config(_))));
    }

    #[test]
    fn reconnect_delay_doubles_up_to_its_cap() {
        assert_eq!(reconnect_delay(0), RECONNECT_BASE);
        assert_eq!(reconnect_delay(1), RECONNECT_BASE * 2);
        assert_eq!(reconnect_delay(3), RECONNECT_BASE * 8);
        assert_eq!(reconnect_delay(12), RECONNECT_MAX);
        assert_eq!(reconnect_delay(u32::MAX), RECONNECT_MAX);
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

    fn results(message: &str) -> NovaResults {
        match serde_json::from_str(message).unwrap() {
            NovaMessage::Results(results) => results,
            other => panic!("expected Results, got {other:?}"),
        }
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

        let result = results(json);
        assert_eq!(result.is_final, Some(true));
        assert_eq!(result.speech_final, Some(true));
        let channel = result.channel.unwrap();
        assert_eq!(channel.alternatives[0].transcript, "hello world");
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

        let result = results(json);
        assert_eq!(result.is_final, Some(false));
        assert_eq!(result.speech_final, None);
        assert_eq!(result.channel.unwrap().alternatives[0].transcript, "hel");
    }

    #[test]
    fn test_parse_speech_started() {
        let json = r#"{
            "type": "SpeechStarted",
            "channel": [0],
            "timestamp": 1.23
        }"#;

        assert!(matches!(
            serde_json::from_str(json).unwrap(),
            NovaMessage::SpeechStarted
        ));
    }

    #[test]
    fn test_parse_error() {
        let json = r#"{
            "type": "Error",
            "description": "Something went wrong",
            "message": "Bad request",
            "variant": "error"
        }"#;

        let NovaMessage::Error(error) = serde_json::from_str(json).unwrap() else {
            panic!("expected Error");
        };
        assert_eq!(error.description.as_deref(), Some("Something went wrong"));
        assert_eq!(error.message.as_deref(), Some("Bad request"));
    }

    #[test]
    fn unknown_and_untyped_messages_produce_no_frame() {
        assert!(matches!(
            serde_json::from_str(r#"{"type":"Metadata","request_id":"r"}"#).unwrap(),
            NovaMessage::Other
        ));
        for message in [
            r#"{"type":"Metadata"}"#,
            r#"{"transcript":"x"}"#,
            "nonsense",
        ] {
            assert!(DeepgramSTTService::parse_message(message, "user", true).is_none());
        }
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
        // The provider payload accompanies the transcript unchanged.
        assert_eq!(
            transcription.result,
            Some(serde_json::from_str(json).unwrap())
        );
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

#[cfg(test)]
mod supervision_tests {
    use super::*;
    use crate::frames::{InputAudioRawFrame, StartFrame};
    use std::time::Duration;
    use tokio::net::TcpListener;
    use tokio::sync::{mpsc, oneshot};
    use tokio::time::timeout;
    use tokio_tungstenite::tungstenite::handshake::server::{Request, Response};
    use tokio_util::sync::CancellationToken;

    fn audio() -> FrameEnum {
        InputAudioRawFrame::new(vec![0; 320], 16000, 1).into()
    }

    #[tokio::test]
    async fn dropped_socket_reports_once_and_later_audio_reaches_a_new_connection() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let address = listener.local_addr().unwrap();
        let (resumed, mut second_connection) = mpsc::unbounded_channel();
        let server = tokio::spawn(async move {
            // The first connection vanishes mid-session without a close handshake.
            let (socket, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(socket).await.unwrap();
            assert!(matches!(ws.next().await, Some(Ok(Message::Binary(_)))));
            drop(ws);

            let (socket, _) = listener.accept().await.unwrap();
            let mut query = String::new();
            let mut ws = tokio_tungstenite::accept_hdr_async(
                socket,
                |request: &Request, response: Response| {
                    query = request.uri().query().unwrap_or_default().to_owned();
                    Ok(response)
                },
            )
            .await
            .unwrap();
            loop {
                match ws.next().await {
                    Some(Ok(Message::Binary(_))) => break,
                    Some(Ok(_)) => {}
                    other => panic!("second connection ended early: {other:?}"),
                }
            }
            resumed.send(query).unwrap();
            let result = serde_json::json!({"type":"Results","is_final":true,"speech_final":true,
                "channel":{"alternatives":[{"transcript":"after reconnect","confidence":0.9}]}});
            ws.send(Message::Text(result.to_string())).await.unwrap();
            while let Some(Ok(_)) = ws.next().await {}
        });

        let mut stt = DeepgramSTTService::new("fake")
            .with_model("nova-3")
            .with_base_url(format!("ws://{address}"));
        let (down, mut out) = mpsc::unbounded_channel();
        let (up, mut errors) = mpsc::unbounded_channel();
        let ctx = ProcessorContext::new(down, up, CancellationToken::new(), 1);
        timeout(Duration::from_secs(10), async {
            stt.process(
                StartFrame::default().into(),
                FrameDirection::Downstream,
                &ctx,
            )
            .await;
            assert!(matches!(out.recv().await.unwrap(), FrameEnum::Start(_)));
            stt.process(audio(), FrameDirection::Downstream, &ctx).await;

            let FrameEnum::Error(error) = errors.recv().await.unwrap() else {
                panic!("expected the lost connection to be reported upstream");
            };
            assert!(!error.fatal);

            // Audio keeps arriving while the service reconnects.
            let query = loop {
                stt.process(audio(), FrameDirection::Downstream, &ctx).await;
                match timeout(Duration::from_millis(50), second_connection.recv()).await {
                    Ok(query) => break query.expect("mock server stopped"),
                    Err(_) => continue,
                }
            };
            assert!(query.contains("model=nova-3"), "settings lost: {query}");
            loop {
                if let FrameEnum::Transcription(transcript) = out.recv().await.unwrap() {
                    assert_eq!(transcript.text, "after reconnect");
                    break;
                }
            }
            stt.cleanup().await;
        })
        .await
        .expect("the service never recovered from the dropped socket");
        assert!(errors.try_recv().is_err(), "one outage reports one error");
        server.abort();
    }

    #[tokio::test]
    async fn dropping_the_service_closes_its_socket() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let address = listener.local_addr().unwrap();
        let (closed, socket_closed) = oneshot::channel();
        tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(socket).await.unwrap();
            while let Some(Ok(message)) = ws.next().await {
                if message.is_close() {
                    break;
                }
            }
            let _ = closed.send(());
        });
        let mut stt = DeepgramSTTService::new("fake").with_base_url(format!("ws://{address}"));
        let (down, _out) = mpsc::unbounded_channel();
        let (up, _errors) = mpsc::unbounded_channel();
        let ctx = ProcessorContext::new(down, up, CancellationToken::new(), 1);
        stt.process(
            StartFrame::default().into(),
            FrameDirection::Downstream,
            &ctx,
        )
        .await;
        drop(stt);
        timeout(Duration::from_secs(2), socket_closed)
            .await
            .expect("the connection task outlived the dropped service")
            .unwrap();
    }
}
