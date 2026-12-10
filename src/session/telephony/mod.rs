// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! Telephony session management for WebSocket-based providers.
//!
//! Provides [`TelephonySession`] which encapsulates the complete lifecycle
//! of a telephony call: WebSocket handshake, pipeline construction,
//! bot-speaking detection, and clean shutdown.
//!
//! # Supported Providers
//!
//! - **Twilio** — [`TelephonySession::twilio`]
//! - **Telnyx** — [`TelephonySession::telnyx`]
//!
//! # Example
//!
//! ```rust,ignore
//! use pipecat::session::telephony::TelephonySession;
//! use pipecat::session::SessionParams;
//!
//! async fn handle_ws(socket: axum::extract::ws::WebSocket) {
//!     let session = TelephonySession::twilio(socket, 8000).await.unwrap();
//!     let processors: Vec<Box<dyn Processor>> = vec![/* ... */];
//!     if let Err(error) = session.run(processors, SessionParams::default()).await {
//!         tracing::warn!(%error, "call ended with an error");
//!     }
//! }
//! ```

mod telnyx;
mod twilio;

use std::collections::HashMap;
use std::time::Duration;

use axum::extract::ws::{Message as WsMsg, WebSocket};
use futures_util::{Stream, StreamExt};

use crate::processors::processor::Processor;
use crate::serializers::{FrameSerializer, SerializerError, WireData};
use crate::session::SessionParams;

/// How long a provider has to complete its handshake.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

/// Why a telephony session could not be established or ended abnormally.
#[derive(Debug, thiserror::Error)]
pub enum TelephonyError {
    /// The handshake timed out waiting for provider messages.
    #[error("handshake timed out")]
    HandshakeTimeout,
    /// A handshake message could not be decoded.
    #[error("handshake parse error: {0}")]
    HandshakeParse(#[from] SerializerError),
    /// The provider's handshake did not announce a stream identifier.
    #[error("handshake did not announce a stream identifier")]
    MissingStreamId,
    /// The WebSocket connection was closed during handshake.
    #[error("connection closed during handshake")]
    ConnectionClosed,
    /// A WebSocket protocol error occurred.
    #[error("WebSocket error: {0}")]
    WebSocket(#[from] axum::Error),
}

/// Metadata extracted from the telephony provider's handshake.
pub struct TelephonyMetadata {
    /// Provider name (e.g., `"twilio"`, `"telnyx"`).
    pub provider: &'static str,
    /// The stream identifier assigned by the provider.
    pub stream_id: String,
    /// Custom parameters from the handshake (e.g., to/from numbers).
    pub custom_params: HashMap<String, String>,
}

/// A telephony session over a WebSocket connection.
///
/// Created by a provider-specific accept function ([`TelephonySession::twilio`],
/// [`TelephonySession::telnyx`]) that performs the WebSocket handshake, then
/// [`run`](TelephonySession::run) executes the full call lifecycle.
pub struct TelephonySession {
    socket: WebSocket,
    serializer: Box<dyn FrameSerializer>,
    metadata: TelephonyMetadata,
}

impl TelephonySession {
    /// Returns the session metadata (provider, stream ID, custom params).
    pub fn metadata(&self) -> &TelephonyMetadata {
        &self.metadata
    }

    /// Run the full call lifecycle.
    ///
    /// Builds the pipeline, feeds it the caller's audio and events, and
    /// writes the pipeline's output to the provider until the provider stops
    /// the stream, the socket closes, or the pipeline ends the session. The
    /// bot counts as speaking while it produces `OutputAudioRaw` or
    /// `TTSAudioRaw` frames.
    ///
    /// The session runs entirely inside the returned future: dropping it
    /// closes the socket and stops reading and writing.
    ///
    /// # Errors
    ///
    /// Returns [`TelephonyError::WebSocket`] if the socket fails mid-call.
    pub async fn run(
        self,
        processors: Vec<Box<dyn Processor>>,
        params: SessionParams,
    ) -> Result<(), TelephonyError> {
        let result =
            super::websocket::run_session(self.socket, self.serializer, processors, params, None)
                .await;
        tracing::info!(
            provider = self.metadata.provider,
            stream_id = self.metadata.stream_id,
            "Telephony session ended"
        );
        Ok(result?)
    }
}

/// Feed a provider's opening messages to its serializer until the serializer
/// has learned the stream identifier, reading at most `max_messages`.
async fn handshake<Z: FrameSerializer>(
    socket: &mut (impl Stream<Item = Result<WsMsg, axum::Error>> + Unpin),
    serializer: &mut Z,
    max_messages: usize,
    stream_id: impl Fn(&Z) -> Option<&str>,
) -> Result<String, TelephonyError> {
    handshake_within(
        HANDSHAKE_TIMEOUT,
        socket,
        serializer,
        max_messages,
        stream_id,
    )
    .await
}

/// [`handshake`] with an explicit time limit.
async fn handshake_within<Z: FrameSerializer>(
    limit: Duration,
    socket: &mut (impl Stream<Item = Result<WsMsg, axum::Error>> + Unpin),
    serializer: &mut Z,
    max_messages: usize,
    stream_id: impl Fn(&Z) -> Option<&str>,
) -> Result<String, TelephonyError> {
    let read = async {
        for _ in 0..max_messages {
            match socket.next().await {
                Some(Ok(WsMsg::Text(text))) => {
                    serializer.deserialize(WireData::Text(text.as_str()))?;
                    if let Some(id) = stream_id(serializer).filter(|id| !id.is_empty()) {
                        return Ok(id.to_owned());
                    }
                }
                Some(Ok(WsMsg::Close(_))) | None => return Err(TelephonyError::ConnectionClosed),
                Some(Err(error)) => return Err(error.into()),
                Some(Ok(_)) => {}
            }
        }
        Err(TelephonyError::MissingStreamId)
    };
    tokio::time::timeout(limit, read)
        .await
        .map_err(|_| TelephonyError::HandshakeTimeout)?
}

#[cfg(test)]
mod tests {
    use futures_util::stream;

    use super::*;
    use crate::serializers::telnyx::{TelnyxFrameSerializer, TelnyxParams};
    use crate::serializers::twilio::TwilioFrameSerializer;

    fn messages(texts: &[&str]) -> stream::Iter<std::vec::IntoIter<Result<WsMsg, axum::Error>>> {
        stream::iter(
            texts
                .iter()
                .map(|text| Ok(WsMsg::Text((*text).into())))
                .collect::<Vec<_>>(),
        )
    }

    #[tokio::test]
    async fn twilio_handshake_learns_the_stream_from_the_start_event() {
        let mut socket = messages(&[
            r#"{"event":"connected","protocol":"Call","version":"1.0.0"}"#,
            r#"{"event":"start","start":{"streamSid":"MZ1","callSid":"CA1","customParameters":{"to":"+15550100"}}}"#,
        ]);
        let mut serializer = TwilioFrameSerializer::new(8000);
        let id = handshake(&mut socket, &mut serializer, 2, |s| s.stream_sid.as_deref())
            .await
            .unwrap();
        assert_eq!(id, "MZ1");
        assert_eq!(serializer.call_sid.as_deref(), Some("CA1"));
        assert_eq!(serializer.custom_parameters["to"], "+15550100");
    }

    #[tokio::test]
    async fn telnyx_handshake_learns_the_stream_from_the_start_event() {
        let mut socket = messages(&[r#"{"event":"start","stream_id":"tx-1","start":{}}"#]);
        let mut serializer = TelnyxFrameSerializer::awaiting_start(TelnyxParams::default());
        let id = handshake(&mut socket, &mut serializer, 3, |s| s.stream_id())
            .await
            .unwrap();
        assert_eq!(id, "tx-1");
    }

    #[tokio::test]
    async fn handshake_failures_are_typed() {
        let mut serializer = TwilioFrameSerializer::new(8000);

        let mut closed = messages(&[r#"{"event":"connected"}"#]);
        assert!(matches!(
            handshake(&mut closed, &mut serializer, 2, |s| s.stream_sid.as_deref()).await,
            Err(TelephonyError::ConnectionClosed)
        ));

        let mut no_start = messages(&[r#"{"event":"connected"}"#, r#"{"event":"connected"}"#]);
        assert!(matches!(
            handshake(&mut no_start, &mut serializer, 2, |s| s
                .stream_sid
                .as_deref())
            .await,
            Err(TelephonyError::MissingStreamId)
        ));

        let mut malformed = messages(&["not json"]);
        assert!(matches!(
            handshake(&mut malformed, &mut serializer, 2, |s| s
                .stream_sid
                .as_deref())
            .await,
            Err(TelephonyError::HandshakeParse(SerializerError::Json(_)))
        ));

        let mut empty_id = messages(&[r#"{"event":"start","start":{"streamSid":""}}"#]);
        assert!(matches!(
            handshake(&mut empty_id, &mut serializer, 1, |s| s
                .stream_sid
                .as_deref())
            .await,
            Err(TelephonyError::MissingStreamId)
        ));
    }

    #[tokio::test]
    async fn handshake_times_out_on_a_silent_peer() {
        let mut silent = stream::pending::<Result<WsMsg, axum::Error>>();
        let mut serializer = TwilioFrameSerializer::new(8000);
        let result = handshake_within(
            Duration::from_millis(20),
            &mut silent,
            &mut serializer,
            2,
            |s| s.stream_sid.as_deref(),
        )
        .await;
        assert!(matches!(result, Err(TelephonyError::HandshakeTimeout)));
    }
}
