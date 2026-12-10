// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! Frame serialization for WebSocket transport protocols.

pub mod exotel;
pub mod genesys;
pub mod json;
pub mod plivo;
pub mod protobuf;
pub mod telnyx;
pub mod twilio;
pub mod upstream_protobuf;
pub mod vonage;

mod audio_proto;
mod wire;

use crate::frames::{FrameEnum, ParseKeypadEntryError};

/// An outbound wire message, text or binary.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SerializedFrame {
    Text(String),
    Binary(Vec<u8>),
}

/// An inbound wire message, tagged the way the transport received it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WireData<'a> {
    Text(&'a str),
    Binary(&'a [u8]),
}

impl<'a> WireData<'a> {
    /// The message payload, whichever way it was framed.
    pub fn as_bytes(&self) -> &'a [u8] {
        match *self {
            Self::Text(text) => text.as_bytes(),
            Self::Binary(bytes) => bytes,
        }
    }

    /// The payload as text. A binary message qualifies when it is UTF-8.
    pub fn as_str(&self) -> Result<&'a str, std::str::Utf8Error> {
        match *self {
            Self::Text(text) => Ok(text),
            Self::Binary(bytes) => std::str::from_utf8(bytes),
        }
    }
}

impl<'a> From<&'a SerializedFrame> for WireData<'a> {
    fn from(frame: &'a SerializedFrame) -> Self {
        match frame {
            SerializedFrame::Text(text) => Self::Text(text),
            SerializedFrame::Binary(bytes) => Self::Binary(bytes),
        }
    }
}

/// What one inbound message decoded to.
///
/// Both lists are empty when the message was understood and consumed by the
/// serializer itself, such as a handshake or stream metadata.
#[derive(Debug, Default)]
pub struct Deserialized {
    /// Frames for the pipeline, in order.
    pub frames: Vec<FrameEnum>,
    /// Messages the protocol requires the transport to send back to the peer.
    pub replies: Vec<SerializedFrame>,
}

impl Deserialized {
    /// A message that decoded to exactly one pipeline frame.
    pub fn frame(frame: impl Into<FrameEnum>) -> Self {
        Self {
            frames: vec![frame.into()],
            replies: Vec::new(),
        }
    }

    /// Add messages to send back to the peer.
    pub fn with_replies(mut self, replies: impl IntoIterator<Item = SerializedFrame>) -> Self {
        self.replies.extend(replies);
        self
    }
}

/// Why an inbound message could not be decoded.
#[derive(Debug, thiserror::Error)]
pub enum SerializerError {
    /// The message is not valid JSON for this protocol.
    #[error("malformed JSON message: {0}")]
    Json(#[from] serde_json::Error),
    /// The message is not a valid protobuf frame.
    #[error("malformed protobuf message: {0}")]
    Protobuf(#[from] prost::DecodeError),
    /// A protobuf wrapper arrived without a frame in it.
    #[error("protobuf message carries no frame")]
    EmptyProtobuf,
    /// A text protocol received bytes that are not UTF-8.
    #[error("message is not UTF-8 text: {0}")]
    Utf8(#[from] std::str::Utf8Error),
    /// An audio payload is not valid base64.
    #[error("audio payload is not valid base64")]
    Base64,
    /// A DTMF event names something other than a keypad symbol.
    #[error(transparent)]
    Dtmf(#[from] ParseKeypadEntryError),
}

/// Converts pipeline frames to and from one wire protocol.
///
/// A serializer is owned by the session that reads and writes its socket.
/// Decoding takes `&mut self` because protocols carry state learned from the
/// peer, such as the stream identifier in a provider's start event.
pub trait FrameSerializer: Send {
    /// Check if a frame should be ignored during serialization.
    fn should_ignore_frame(&self, _frame: &FrameEnum) -> bool {
        false
    }

    /// Serialize a frame to wire format. `None` means the protocol has no
    /// message for this frame.
    fn serialize(&self, frame: &FrameEnum) -> Option<SerializedFrame>;

    /// Decode one inbound message into pipeline frames and protocol replies.
    fn deserialize(&mut self, data: WireData<'_>) -> Result<Deserialized, SerializerError>;
}

impl<S: FrameSerializer + ?Sized> FrameSerializer for Box<S> {
    fn should_ignore_frame(&self, frame: &FrameEnum) -> bool {
        (**self).should_ignore_frame(frame)
    }

    fn serialize(&self, frame: &FrameEnum) -> Option<SerializedFrame> {
        (**self).serialize(frame)
    }

    fn deserialize(&mut self, data: WireData<'_>) -> Result<Deserialized, SerializerError> {
        (**self).deserialize(data)
    }
}

#[cfg(test)]
pub(crate) mod testing {
    use super::*;

    /// Decode a message that must yield at most one frame and no reply.
    pub(crate) fn decode(
        serializer: &mut impl FrameSerializer,
        data: WireData<'_>,
    ) -> Option<FrameEnum> {
        let decoded = serializer.deserialize(data).expect("message should decode");
        assert!(decoded.replies.is_empty(), "unexpected replies");
        let mut frames = decoded.frames.into_iter();
        let frame = frames.next();
        assert!(frames.next().is_none(), "more than one frame");
        frame
    }

    /// [`decode`] for a text message.
    pub(crate) fn decode_text(
        serializer: &mut impl FrameSerializer,
        text: &str,
    ) -> Option<FrameEnum> {
        decode(serializer, WireData::Text(text))
    }

    /// [`decode`] for a binary message.
    pub(crate) fn decode_binary(
        serializer: &mut impl FrameSerializer,
        bytes: &[u8],
    ) -> Option<FrameEnum> {
        decode(serializer, WireData::Binary(bytes))
    }

    /// The text of a serialized frame; panics for binary output.
    pub(crate) fn text(frame: Option<SerializedFrame>) -> String {
        match frame {
            Some(SerializedFrame::Text(text)) => text,
            other => panic!("expected a text message, got {other:?}"),
        }
    }
}
