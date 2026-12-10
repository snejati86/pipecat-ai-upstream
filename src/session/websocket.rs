// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! Plain WebSocket pipeline sessions with caller-selected frame serialization.

use std::time::Duration;

use futures_util::{stream, Sink, SinkExt, Stream, StreamExt};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio_tungstenite::tungstenite::{Error, Message};
use tokio_tungstenite::WebSocketStream;

use crate::frames::{FrameEnum, OutputAudioRawFrame, OutputTransportMessageUrgentFrame};
use crate::processors::Processor;
use crate::serializers::{FrameSerializer, SerializedFrame};

pub use super::rtvi::{
    BotCapabilities, RtviAudioLevelOptions, RtviClientMessage, RtviOptions, RtviSessionOptions,
    RtviUiCommand, RtviUiJobGroup, RtviUiJobStatus, RTVI_FILE_REQUEST_ID,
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
    mut serializer: impl FrameSerializer,
    processors: Vec<Box<dyn Processor>>,
    params: SessionParams,
    rtvi_options: Option<RtviSessionOptions>,
) -> Result<(), E>
where
    M: WireMessage,
{
    serializer.setup();
    let (mut writer, reader) = socket.split();
    let frames = stream::try_unfold(reader, |mut reader| {
        let serializer = &serializer;
        async move {
            while let Some(message) = reader.next().await {
                let message = message?;
                match message.payload() {
                    Payload::Data(bytes) => {
                        if let Some(frame) = serializer.deserialize(bytes) {
                            return Ok(Some((frame, reader)));
                        }
                    }
                    Payload::Close => break,
                    Payload::Control => continue,
                }
            }
            Ok(None)
        }
    });
    let result = super::driver::run(
        processors,
        params,
        super::driver::SessionRtvi(rtvi_options),
        frames,
        |frame| {
            if serializer.should_ignore_frame(&frame) {
                None
            } else {
                serializer
                    .serialize(&frame)
                    .or_else(|| match frame {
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
                    })
                    .map(wire_message)
            }
        },
        |event| {
            serializer
                .serialize(&OutputTransportMessageUrgentFrame::new(event).into())
                .map(wire_message)
        },
        &mut writer,
    )
    .await;
    let _ = tokio::time::timeout(Duration::from_secs(1), writer.close()).await;
    result
}

fn wire_message<M: WireMessage>(frame: SerializedFrame) -> M {
    match frame {
        SerializedFrame::Text(text) => text.into(),
        SerializedFrame::Binary(bytes) => bytes.into(),
    }
}

pub(super) enum Payload<'a> {
    Data(&'a [u8]),
    Close,
    Control,
}

pub(super) trait WireMessage: From<String> + From<Vec<u8>> {
    fn payload(&self) -> Payload<'_>;
}

impl WireMessage for Message {
    fn payload(&self) -> Payload<'_> {
        match self {
            Self::Text(text) => Payload::Data(text.as_bytes()),
            Self::Binary(bytes) => Payload::Data(bytes),
            Self::Close(_) => Payload::Close,
            _ => Payload::Control,
        }
    }
}
