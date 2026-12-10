// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! AI service integrations (LLM, STT, TTS).

pub mod shared;

pub mod baseten;
pub mod cartesia;
pub mod cerebras;
pub mod crusoe;
pub mod deepgram;
mod deepgram_llm;
pub mod elevenlabs;
pub mod fireworks;
pub mod grok;
pub mod groq;
pub mod inception;
pub mod mistral;
pub mod novita;
pub mod openai;
pub mod openrouter;
pub mod perplexity;
pub mod plivo;
pub mod qwen;
pub mod sambanova;
pub mod sarvam;
pub mod smallest;
pub mod together;

use std::future::Future;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::{HeaderName, HeaderValue};
use tokio_tungstenite::tungstenite::Error as WsError;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};

use crate::frames::{ErrorFrame, FrameEnum};
use crate::processors::processor::ProcessorContext;
use crate::utils::errors::ErrorCategory;

// ---------------------------------------------------------------------------
// Errors
// ---------------------------------------------------------------------------

/// A failure talking to a provider, classified by where it happened.
#[derive(Debug, thiserror::Error)]
pub enum ServiceError {
    /// The service settings cannot produce a valid request.
    #[error("invalid configuration: {0}")]
    Config(String),
    /// The transport connection could not be established.
    #[error("connection failed: {0}")]
    Connect(#[source] Box<WsError>),
    /// The transport connection was not established in time.
    #[error("connection timed out after {}s", .0.as_secs())]
    ConnectTimeout(Duration),
    /// The provider did not complete its application-level handshake.
    #[error("handshake failed: {0}")]
    Handshake(String),
    /// A request could not be serialized.
    #[error("failed to encode request: {0}")]
    Encode(#[source] serde_json::Error),
    /// A provider message could not be parsed.
    #[error("malformed provider message: {0}")]
    Decode(#[source] serde_json::Error),
    /// A well-formed provider message violated the protocol.
    #[error("protocol violation: {0}")]
    Protocol(String),
    /// The provider reported an error in-band.
    #[error("provider error: {0}")]
    Provider(String),
    /// Writing to an established connection failed.
    #[error("send failed: {0}")]
    Send(#[source] Box<WsError>),
    /// Reading from an established connection failed.
    #[error("receive failed: {0}")]
    Receive(#[source] Box<WsError>),
    /// The provider closed an established connection.
    #[error("connection closed by provider")]
    Closed,
    /// An HTTP request did not produce a response.
    #[error("HTTP request failed: {0}")]
    Request(#[from] reqwest::Error),
    /// The provider answered with a non-success HTTP status.
    #[error("HTTP {status}: {body}")]
    Http {
        status: u16,
        category: ErrorCategory,
        body: String,
    },
    /// The provider did not finish a response in time.
    #[error("no response within {}s", .0.as_secs())]
    Timeout(Duration),
    /// The pipeline cancelled the operation.
    #[error("cancelled")]
    Cancelled,
}

impl ServiceError {
    /// A non-success HTTP response with its provider-independent category.
    pub fn http(status: u16, body: impl Into<String>) -> Self {
        Self::Http {
            status,
            category: ErrorCategory::from_http_status(status),
            body: body.into(),
        }
    }

    /// Provider-independent classification, used to route and report the failure.
    pub fn category(&self) -> ErrorCategory {
        match self {
            Self::Config(_) => ErrorCategory::InvalidRequest,
            Self::Connect(_)
            | Self::ConnectTimeout(_)
            | Self::Send(_)
            | Self::Receive(_)
            | Self::Closed
            | Self::Timeout(_) => ErrorCategory::Connectivity,
            Self::Request(error) => ErrorCategory::from_request_error(error),
            Self::Http { category, .. } => *category,
            Self::Handshake(_)
            | Self::Encode(_)
            | Self::Decode(_)
            | Self::Protocol(_)
            | Self::Provider(_)
            | Self::Cancelled => ErrorCategory::Unknown,
        }
    }

    /// A non-fatal frame reporting this failure as `"{context}: {error}"`.
    pub fn error_frame(&self, context: &str) -> ErrorFrame {
        ErrorFrame::new(format!("{context}: {self}"), false).with_category(self.category())
    }
}

/// Why a one-shot synthesis produced no audio.
#[derive(Debug, thiserror::Error)]
pub enum TtsError {
    /// A registered text transform rejected the input.
    #[error("{0}")]
    TextTransform(String),
    /// The provider exchange failed.
    #[error(transparent)]
    Service(#[from] ServiceError),
}

impl TtsError {
    pub fn category(&self) -> ErrorCategory {
        match self {
            Self::TextTransform(_) => ErrorCategory::Application,
            Self::Service(error) => error.category(),
        }
    }

    /// A non-fatal frame reporting this failure.
    pub fn error_frame(&self) -> ErrorFrame {
        ErrorFrame::new(self.to_string(), false).with_category(self.category())
    }
}

/// Why a one-shot inference produced no text.
#[derive(Debug, thiserror::Error)]
pub enum LlmError {
    /// The request could not be built from the supplied messages and settings.
    #[error("cannot build LLM request: {0}")]
    InvalidRequest(String),
    /// The provider exchange failed.
    #[error(transparent)]
    Service(#[from] ServiceError),
    /// The provider answered without any text content.
    #[error("LLM response contained no text")]
    EmptyResponse,
}

// ---------------------------------------------------------------------------
// Service traits
// ---------------------------------------------------------------------------

/// Lifecycle shared by services that an owner drives directly.
///
/// A service placed in a pipeline is started and stopped by `StartFrame`,
/// `EndFrame` and `CancelFrame`. `start` and `stop` exist for owners that hold
/// a service outside a pipeline and call its one-shot methods, such as
/// [`BotBackchannelTts`](crate::turns::backchannel::BotBackchannelTts) and
/// [`SemanticTurnClassifier`](crate::turns::controller::SemanticTurnClassifier).
#[async_trait]
pub trait AIService: Send + Sync {
    /// The model name used by this service.
    fn model(&self) -> Option<&str> {
        None
    }

    /// Called once by the owner before the first one-shot request.
    async fn start(&mut self) {}

    /// Called once by the owner after the last one-shot request. Releases
    /// connections and per-conversation state.
    async fn stop(&mut self) {}
}

/// One-shot text generation outside the pipeline's streaming path.
#[async_trait]
pub trait LLMService: AIService {
    /// Run a single non-streaming inference over `messages` and return the
    /// assistant's text.
    async fn run_inference(&mut self, messages: &[serde_json::Value]) -> Result<String, LlmError>;
}

/// Trait for Speech-to-Text services.
#[async_trait]
pub trait STTService: AIService {
    /// Process audio data and return transcription frames.
    async fn run_stt(&mut self, audio: &[u8]) -> Vec<FrameEnum>;
}

/// One-shot speech synthesis outside the pipeline's streaming path.
#[async_trait]
pub trait TTSService: AIService {
    /// Synthesize `text` and return the complete utterance: a
    /// `TTSStartedFrame`, the audio frames and a `TTSStoppedFrame`. Text that
    /// the service's transforms reduce to nothing yields an empty list.
    async fn run_tts(&mut self, text: &str) -> Result<Vec<FrameEnum>, TtsError>;

    /// Synthesize text with its pipeline type, such as `sentence` or `backchannel`.
    async fn run_tts_with_text_type(
        &mut self,
        text: &str,
        _text_type: &str,
    ) -> Result<Vec<FrameEnum>, TtsError> {
        self.run_tts(text).await
    }
}

/// Timing collected by a TTS service for its most recent one-shot synthesis.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct TTSMetrics {
    /// Time from sending the request to the first audio from the provider, in
    /// milliseconds. Zero when the provider returned no audio.
    pub ttfb_ms: f64,
    /// Number of characters sent for synthesis.
    pub character_count: usize,
}

// ---------------------------------------------------------------------------
// Shared plumbing for WebSocket services
// ---------------------------------------------------------------------------

pub(crate) type WsStream = WebSocketStream<MaybeTlsStream<TcpStream>>;

const WS_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// Open a WebSocket to `url`, sending `headers` with the upgrade request.
pub(crate) async fn connect_ws(
    url: &reqwest::Url,
    headers: &[(&'static str, &str)],
) -> Result<WsStream, ServiceError> {
    let mut request = url
        .as_str()
        .into_client_request()
        .map_err(|error| ServiceError::Config(format!("invalid WebSocket URL: {error}")))?;
    for (name, value) in headers {
        let value = HeaderValue::from_str(value)
            .map_err(|_| ServiceError::Config(format!("invalid {name} header value")))?;
        let name = HeaderName::from_bytes(name.as_bytes())
            .map_err(|_| ServiceError::Config(format!("invalid header name {name:?}")))?;
        request.headers_mut().insert(name, value);
    }
    match tokio::time::timeout(
        WS_CONNECT_TIMEOUT,
        tokio_tungstenite::connect_async(request),
    )
    .await
    {
        Ok(Ok((stream, _response))) => Ok(stream),
        Ok(Err(WsError::Http(response))) => {
            let status = response.status().as_u16();
            let body = response
                .into_body()
                .map(|body| String::from_utf8_lossy(&body).into_owned())
                .unwrap_or_default();
            Err(ServiceError::http(status, body))
        }
        Ok(Err(error)) => Err(ServiceError::Connect(Box::new(error))),
        Err(_) => Err(ServiceError::ConnectTimeout(WS_CONNECT_TIMEOUT)),
    }
}

/// Parse a configured base URL and append path segments to it.
pub(crate) fn endpoint_url(base: &str, segments: &[&str]) -> Result<reqwest::Url, ServiceError> {
    let mut url = reqwest::Url::parse(base)
        .map_err(|error| ServiceError::Config(format!("invalid base URL {base:?}: {error}")))?;
    url.path_segments_mut()
        .map_err(|()| ServiceError::Config(format!("base URL {base:?} cannot carry a path")))?
        .pop_if_empty()
        .extend(segments);
    Ok(url)
}

// ---------------------------------------------------------------------------
// Shared plumbing for streaming TTS services
// ---------------------------------------------------------------------------

/// Receives what a connection produces for a one-shot synthesis.
pub(crate) type Collected = mpsc::UnboundedReceiver<Result<FrameEnum, ServiceError>>;

/// Which consumer a streaming TTS connection must serve.
pub(crate) enum TtsBinding<'a> {
    /// Frames flow into the pipeline that owns this context.
    Pipeline(&'a ProcessorContext),
    /// Frames are gathered for the caller of a one-shot synthesis.
    OneShot,
}

/// Where a streaming TTS connection delivers what it produces.
#[derive(Clone)]
pub(crate) enum TtsOutputs {
    /// Frames go straight into the pipeline; failures travel upstream.
    Pipeline {
        downstream: mpsc::UnboundedSender<FrameEnum>,
        upstream: mpsc::UnboundedSender<FrameEnum>,
    },
    /// Frames and failures are collected by a one-shot synthesis.
    OneShot(mpsc::UnboundedSender<Result<FrameEnum, ServiceError>>),
}

impl TtsOutputs {
    /// Outputs that serve `binding`, with the collector of a one-shot binding.
    pub(crate) fn bind(binding: &TtsBinding<'_>) -> (Self, Option<Collected>) {
        match binding {
            TtsBinding::Pipeline(ctx) => (
                Self::Pipeline {
                    downstream: ctx.downstream_sender(),
                    upstream: ctx.upstream_sender(),
                },
                None,
            ),
            TtsBinding::OneShot => {
                let (collector, collected) = mpsc::unbounded_channel();
                (Self::OneShot(collector), Some(collected))
            }
        }
    }

    /// Deliver a frame. Returns `false` once nothing is listening.
    pub(crate) fn frame(&self, frame: FrameEnum) -> bool {
        match self {
            Self::Pipeline { downstream, .. } => downstream.send(frame).is_ok(),
            Self::OneShot(collector) => collector.send(Ok(frame)).is_ok(),
        }
    }

    /// Report a failure as `"{context}: {error}"` upstream, or hand it to the
    /// one-shot caller.
    pub(crate) fn error(&self, error: ServiceError, context: &str) {
        let _ = match self {
            Self::Pipeline { upstream, .. } => {
                upstream.send(error.error_frame(context).into()).is_ok()
            }
            Self::OneShot(collector) => collector.send(Err(error)).is_ok(),
        };
    }
}

/// Gather the frames of one-shot context `context_id` up to its
/// `TTSStoppedFrame`, waiting at most `limit` for the whole utterance.
pub(crate) async fn collect_utterance(
    collected: &mut Collected,
    context_id: &str,
    limit: Duration,
) -> Result<Vec<FrameEnum>, ServiceError> {
    let deadline = tokio::time::Instant::now() + limit;
    let mut frames = Vec::new();
    loop {
        match tokio::time::timeout_at(deadline, collected.recv()).await {
            Ok(Some(Ok(frame))) => {
                let ended = matches!(
                    &frame,
                    FrameEnum::TTSStopped(stop) if stop.context_id.as_deref() == Some(context_id)
                );
                frames.push(frame);
                if ended {
                    return Ok(frames);
                }
            }
            Ok(Some(Err(error))) => return Err(error),
            Ok(None) => return Err(ServiceError::Closed),
            Err(_) => return Err(ServiceError::Timeout(limit)),
        }
    }
}

/// Lock state shared with a connection task. The state stays usable if a
/// task panicked while holding the lock.
pub(crate) fn lock<T>(shared: &Mutex<T>) -> MutexGuard<'_, T> {
    shared.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Owns a spawned task and aborts it when dropped.
pub(crate) struct TaskGuard(JoinHandle<()>);

impl TaskGuard {
    pub(crate) fn spawn(task: impl Future<Output = ()> + Send + 'static) -> Self {
        Self(tokio::spawn(task))
    }

    /// Give the task `grace` to end on its own, then abort it.
    pub(crate) async fn finish(mut self, grace: Duration) {
        let _ = tokio::time::timeout(grace, &mut self.0).await;
    }
}

impl Drop for TaskGuard {
    fn drop(&mut self) {
        self.0.abort();
    }
}
