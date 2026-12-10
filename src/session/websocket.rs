// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! Plain WebSocket pipeline sessions with caller-selected frame serialization.

use std::collections::VecDeque;
use std::pin::Pin;
use std::task::{ready, Context, Poll};
use std::time::Duration;

use futures_util::{Sink, SinkExt, Stream, StreamExt};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio_tungstenite::tungstenite::{Error, Message};
use tokio_tungstenite::WebSocketStream;

use crate::frames::{FrameEnum, OutputAudioRawFrame, OutputTransportMessageUrgentFrame};
use crate::processors::Processor;
use crate::serializers::{FrameSerializer, SerializedFrame, WireData};

pub use super::rtvi::{
    BotCapabilities, RtviAudioLevelOptions, RtviClientMessage, RtviOptions, RtviSessionOptions,
    RtviUiCommand, RtviUiJobGroup, RTVI_FILE_REQUEST_ID,
};
use super::SessionParams;

/// Run a pipeline over an upgraded WebSocket, either accepted or connected by
/// the caller. Upgrades, authentication and routing belong to the caller.
/// Use [`crate::serializers::upstream_protobuf::UpstreamProtobufFrameSerializer`]
/// for the official Pipecat binary wire format.
pub async fn run_websocket_session<S>(
    socket: WebSocketStream<S>,
    serializer: impl FrameSerializer,
    processors: Vec<Box<dyn Processor>>,
    params: SessionParams,
) -> Result<(), Error>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    run_session(socket, serializer, processors, params, None).await
}

/// Run a WebSocket session with native RTVI negotiation, DTMF, chat, raw audio,
/// and pipeline events. Files and client UI messages reach processors as typed frames.
pub async fn run_rtvi_websocket_session<S>(
    socket: WebSocketStream<S>,
    serializer: impl FrameSerializer,
    processors: Vec<Box<dyn Processor>>,
    params: SessionParams,
) -> Result<(), Error>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    run_rtvi_websocket_session_with_options(
        socket,
        serializer,
        processors,
        params,
        RtviOptions::default(),
    )
    .await
}

/// Run an RTVI session with explicit media capabilities and raw text reporting.
pub async fn run_rtvi_websocket_session_with_options<S>(
    socket: WebSocketStream<S>,
    serializer: impl FrameSerializer,
    processors: Vec<Box<dyn Processor>>,
    params: SessionParams,
    options: RtviOptions,
) -> Result<(), Error>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    run_rtvi_websocket_session_with_config(socket, serializer, processors, params, options.into())
        .await
}

/// Run an RTVI session that forwards send-file envelopes to application
/// processors, preserving the original client request and custom payload.
pub async fn run_rtvi_websocket_session_with_raw_files<S>(
    socket: WebSocketStream<S>,
    serializer: impl FrameSerializer,
    processors: Vec<Box<dyn Processor>>,
    params: SessionParams,
    options: RtviOptions,
) -> Result<(), Error>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    run_rtvi_websocket_session_with_config(
        socket,
        serializer,
        processors,
        params,
        options.with_raw_file_envelopes(),
    )
    .await
}

/// Run a WebSocket session with explicit application dispatch options for
/// file and UI envelopes.
pub async fn run_rtvi_websocket_session_with_config<S>(
    socket: WebSocketStream<S>,
    serializer: impl FrameSerializer,
    processors: Vec<Box<dyn Processor>>,
    params: SessionParams,
    options: RtviSessionOptions,
) -> Result<(), Error>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    run_session(socket, serializer, processors, params, Some(options)).await
}

pub(super) async fn run_session<M, E>(
    socket: impl Stream<Item = Result<M, E>> + Sink<M, Error = E> + Unpin,
    serializer: impl FrameSerializer,
    processors: Vec<Box<dyn Processor>>,
    params: SessionParams,
    rtvi_options: Option<RtviSessionOptions>,
) -> Result<(), E>
where
    M: WireMessage,
{
    let (mut writer, reader) = Framed::new(socket, serializer).split();
    let result = super::driver::run(
        processors,
        params,
        super::driver::SessionRtvi(rtvi_options),
        reader,
        |frame| Some(Outgoing::Frame(frame)),
        |event| Some(Outgoing::Event(event)),
        &mut writer,
    )
    .await;
    let _ = tokio::time::timeout(Duration::from_secs(1), writer.close()).await;
    result
}

/// What a session writes to its socket.
enum Outgoing {
    /// A pipeline frame, sent if the wire format has a message for it.
    Frame(FrameEnum),
    /// An RTVI event, sent as an urgent transport message.
    Event(serde_json::Value),
}

/// A socket together with the serializer that speaks its protocol.
///
/// This is the single owner of the serializer: reading decodes with it,
/// writing encodes with it, and the replies it asks for while decoding are
/// written to the same socket ahead of the next outgoing frame.
struct Framed<S, Z, M> {
    socket: S,
    serializer: Z,
    /// Decoded frames the session has not taken yet.
    frames: VecDeque<FrameEnum>,
    /// Protocol replies the socket has not accepted yet.
    replies: VecDeque<M>,
    /// Whether an accepted reply still has to be flushed.
    reply_unflushed: bool,
}

// The serializer and the queues are only ever used through `&mut`; the socket
// is the one field that is polled in place.
impl<S: Unpin, Z, M> Unpin for Framed<S, Z, M> {}

impl<S, Z, M> Framed<S, Z, M> {
    fn new(socket: S, serializer: Z) -> Self {
        Self {
            socket,
            serializer,
            frames: VecDeque::new(),
            replies: VecDeque::new(),
            reply_unflushed: false,
        }
    }
}

impl<S, Z, M, E> Framed<S, Z, M>
where
    S: Sink<M, Error = E> + Unpin,
    Z: FrameSerializer,
    M: WireMessage,
{
    /// Write queued replies. While the socket cannot take more, the rest
    /// stays queued and the socket wakes this task when it can.
    fn poll_replies(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), E>> {
        while !self.replies.is_empty() {
            ready!(Pin::new(&mut self.socket).poll_ready(cx))?;
            if let Some(reply) = self.replies.pop_front() {
                Pin::new(&mut self.socket).start_send(reply)?;
                self.reply_unflushed = true;
            }
        }
        if self.reply_unflushed {
            ready!(Pin::new(&mut self.socket).poll_flush(cx))?;
            self.reply_unflushed = false;
        }
        Poll::Ready(Ok(()))
    }

    fn encode(&self, item: Outgoing) -> Option<M> {
        let serializer = &self.serializer;
        let serialized = match item {
            Outgoing::Frame(frame) if serializer.should_ignore_frame(&frame) => None,
            Outgoing::Frame(frame) => serializer.serialize(&frame).or_else(|| match frame {
                // Some wire formats expose only the base PCM audio frame.
                FrameEnum::TTSAudioRaw(tts) => serializer.serialize(
                    &OutputAudioRawFrame {
                        fields: tts.fields,
                        audio: tts.audio,
                        interruptible: tts.interruptible,
                    }
                    .into(),
                ),
                _ => None,
            }),
            Outgoing::Event(event) => {
                serializer.serialize(&OutputTransportMessageUrgentFrame::new(event).into())
            }
        };
        serialized.map(wire_message)
    }
}

fn wire_message<M: WireMessage>(frame: SerializedFrame) -> M {
    match frame {
        SerializedFrame::Text(text) => text.into(),
        SerializedFrame::Binary(bytes) => bytes.into(),
    }
}

impl<S, Z, M, E> Stream for Framed<S, Z, M>
where
    S: Stream<Item = Result<M, E>> + Sink<M, Error = E> + Unpin,
    Z: FrameSerializer,
    M: WireMessage,
{
    type Item = Result<FrameEnum, E>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        loop {
            // A reply the socket cannot take yet does not hold up reading.
            if let Poll::Ready(Err(error)) = this.poll_replies(cx) {
                return Poll::Ready(Some(Err(error)));
            }
            if let Some(frame) = this.frames.pop_front() {
                return Poll::Ready(Some(Ok(frame)));
            }
            let Some(message) = ready!(Pin::new(&mut this.socket).poll_next(cx)) else {
                return Poll::Ready(None);
            };
            let message = match message {
                Ok(message) => message,
                Err(error) => return Poll::Ready(Some(Err(error))),
            };
            match message.payload() {
                Payload::Data(data) => match this.serializer.deserialize(data) {
                    Ok(decoded) => {
                        this.frames.extend(decoded.frames);
                        this.replies
                            .extend(decoded.replies.into_iter().map(wire_message));
                    }
                    Err(error) => {
                        tracing::warn!(%error, "dropping an inbound message that failed to decode");
                    }
                },
                Payload::Close => return Poll::Ready(None),
                Payload::Control => {}
            }
        }
    }
}

impl<S, Z, M, E> Sink<Outgoing> for Framed<S, Z, M>
where
    S: Sink<M, Error = E> + Unpin,
    Z: FrameSerializer,
    M: WireMessage,
{
    type Error = E;

    fn poll_ready(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), E>> {
        let this = self.get_mut();
        ready!(this.poll_replies(cx))?;
        Pin::new(&mut this.socket).poll_ready(cx)
    }

    fn start_send(self: Pin<&mut Self>, item: Outgoing) -> Result<(), E> {
        let this = self.get_mut();
        match this.encode(item) {
            Some(message) => Pin::new(&mut this.socket).start_send(message),
            None => Ok(()),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), E>> {
        let this = self.get_mut();
        ready!(this.poll_replies(cx))?;
        Pin::new(&mut this.socket).poll_flush(cx)
    }

    fn poll_close(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), E>> {
        let this = self.get_mut();
        ready!(this.poll_replies(cx))?;
        Pin::new(&mut this.socket).poll_close(cx)
    }
}

pub(super) enum Payload<'a> {
    Data(WireData<'a>),
    Close,
    Control,
}

pub(super) trait WireMessage: From<String> + From<Vec<u8>> {
    fn payload(&self) -> Payload<'_>;
}

impl WireMessage for Message {
    fn payload(&self) -> Payload<'_> {
        match self {
            Self::Text(text) => Payload::Data(WireData::Text(text.as_str())),
            Self::Binary(bytes) => Payload::Data(WireData::Binary(bytes)),
            Self::Close(_) => Payload::Close,
            _ => Payload::Control,
        }
    }
}

#[cfg(any(feature = "axum", feature = "runner", feature = "telephony"))]
impl WireMessage for axum::extract::ws::Message {
    fn payload(&self) -> Payload<'_> {
        match self {
            Self::Text(text) => Payload::Data(WireData::Text(text.as_str())),
            Self::Binary(bytes) => Payload::Data(WireData::Binary(bytes)),
            Self::Close(_) => Payload::Close,
            _ => Payload::Control,
        }
    }
}
