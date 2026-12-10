// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! Pieces of the telephony media-stream protocols that the provider
//! serializers have in common: base64 audio payloads, DTMF digits and the
//! stream-addressed `media` / `mark` / `clear` messages.

use std::borrow::Cow;

use serde::ser::SerializeMap;
use serde::{Deserialize, Serialize, Serializer};

use super::{Deserialized, SerializedFrame, SerializerError, WireData};
use crate::audio::codec::{pcm_to_ulaw, resample_linear, ulaw_to_pcm};
use crate::frames::{
    EndFrame, FrameEnum, InputAudioRawFrame, InputDTMFFrame, InputTransportMessageFrame,
};
use crate::utils::helpers::{decode_base64, encode_base64};

/// Parse a JSON event. Providers send events as text; a binary message that
/// holds UTF-8 JSON is read the same way.
pub(super) fn parse_json<'a, T: Deserialize<'a>>(data: WireData<'a>) -> Result<T, SerializerError> {
    Ok(serde_json::from_str(data.as_str()?)?)
}

/// Serialize a JSON message as a text frame.
pub(super) fn json_text(message: &impl Serialize) -> Option<SerializedFrame> {
    serde_json::to_string(message)
        .ok()
        .map(SerializedFrame::Text)
}

/// An inbound event of a protocol in the Twilio Media Streams family. `S` is
/// the provider's `start` object.
#[derive(Deserialize)]
#[serde(tag = "event", rename_all = "lowercase")]
pub(super) enum StreamEvent<'a, S> {
    Connected,
    Start {
        start: S,
    },
    Media {
        #[serde(borrow)]
        media: MediaIn<'a>,
    },
    Dtmf {
        #[serde(borrow)]
        dtmf: DtmfIn<'a>,
    },
    Stop,
    Mark {
        mark: MarkIn,
    },
    #[serde(other)]
    Unknown,
}

/// `media` object of an inbound event.
#[derive(Deserialize)]
pub(super) struct MediaIn<'a> {
    /// Base64-encoded audio.
    #[serde(borrow)]
    pub payload: Cow<'a, str>,
}

/// `dtmf` object of an inbound event.
#[derive(Deserialize)]
pub(super) struct DtmfIn<'a> {
    #[serde(borrow)]
    pub digit: Cow<'a, str>,
}

/// `mark` object of an inbound event.
#[derive(Deserialize)]
pub(super) struct MarkIn {
    pub name: String,
}

impl<S> StreamEvent<'_, S> {
    /// Map the event to pipeline frames.
    ///
    /// `connected` and `start` are the handshake: they produce no frame, and
    /// the `start` object goes to `on_start`. `media` is decoded by `audio`
    /// from its base64 payload, `dtmf` is a keypad press, `stop` ends the
    /// session, and an acknowledged playback mark is reported as a transport
    /// message of type `mark_type`.
    pub(super) fn into_frames(
        self,
        mark_type: &'static str,
        on_start: impl FnOnce(S),
        audio: impl FnOnce(&str) -> Result<Deserialized, SerializerError>,
    ) -> Result<Deserialized, SerializerError> {
        match self {
            Self::Connected | Self::Unknown => Ok(Deserialized::default()),
            Self::Start { start } => {
                on_start(start);
                Ok(Deserialized::default())
            }
            Self::Media { media } => audio(&media.payload),
            Self::Dtmf { dtmf } => dtmf_frame(&dtmf.digit),
            Self::Stop => Ok(Deserialized::frame(EndFrame::new())),
            Self::Mark { mark } => Ok(Deserialized::frame(InputTransportMessageFrame::new(
                serde_json::json!({ "type": mark_type, "name": mark.name }),
            ))),
        }
    }
}

/// A keypad digit pressed by the caller.
pub(super) fn dtmf_frame(digit: &str) -> Result<Deserialized, SerializerError> {
    Ok(Deserialized::frame(InputDTMFFrame::new(digit.parse()?)))
}

/// Mono PCM received at `wire_rate`, as a pipeline frame at `sample_rate`.
/// Audio without a whole sample yields no frame.
pub(super) fn pcm_audio(pcm: &[u8], wire_rate: u32, sample_rate: u32) -> Deserialized {
    let pcm = resample_linear(pcm, wire_rate, sample_rate);
    if pcm.is_empty() {
        Deserialized::default()
    } else {
        Deserialized::frame(InputAudioRawFrame::new(pcm.into_owned(), sample_rate, 1))
    }
}

fn decode_payload(payload: &str) -> Result<Vec<u8>, SerializerError> {
    decode_base64(payload).ok_or(SerializerError::Base64)
}

/// A base64 PCM payload received at `wire_rate`.
pub(super) fn pcm_payload_audio(
    payload: &str,
    wire_rate: u32,
    sample_rate: u32,
) -> Result<Deserialized, SerializerError> {
    Ok(pcm_audio(&decode_payload(payload)?, wire_rate, sample_rate))
}

/// A base64 mu-law payload received at `wire_rate`.
pub(super) fn ulaw_payload_audio(
    payload: &str,
    wire_rate: u32,
    sample_rate: u32,
) -> Result<Deserialized, SerializerError> {
    let pcm = ulaw_to_pcm(&decode_payload(payload)?);
    Ok(pcm_audio(&pcm, wire_rate, sample_rate))
}

/// Pipeline PCM as a base64 PCM payload at `wire_rate`. `None` when the
/// audio holds no whole sample.
pub(super) fn pcm_payload(pcm: &[u8], sample_rate: u32, wire_rate: u32) -> Option<String> {
    let pcm = resample_linear(pcm, sample_rate, wire_rate);
    (!pcm.is_empty()).then(|| encode_base64(&pcm))
}

/// Pipeline PCM as mu-law bytes at `wire_rate`. `None` when the audio holds
/// no whole sample.
pub(super) fn ulaw_bytes(pcm: &[u8], sample_rate: u32, wire_rate: u32) -> Option<Vec<u8>> {
    let pcm = resample_linear(pcm, sample_rate, wire_rate);
    pcm_to_ulaw(&pcm).filter(|ulaw| !ulaw.is_empty())
}

/// Pipeline PCM as a base64 mu-law payload at `wire_rate`.
pub(super) fn ulaw_payload(pcm: &[u8], sample_rate: u32, wire_rate: u32) -> Option<String> {
    ulaw_bytes(pcm, sample_rate, wire_rate).map(|ulaw| encode_base64(&ulaw))
}

/// An outbound message of a protocol that addresses media, playback marks
/// and buffer clears by stream identifier. Providers differ in how they
/// spell the identifier's key.
struct StreamMessage<'a> {
    id_key: &'static str,
    stream_id: &'a str,
    body: StreamBody<'a>,
}

enum StreamBody<'a> {
    Media { payload: String },
    Mark { name: &'a str },
    Clear,
}

#[derive(Serialize)]
pub(super) struct MediaOut<'a> {
    pub payload: &'a str,
}

#[derive(Serialize)]
struct MarkOut<'a> {
    name: &'a str,
}

impl Serialize for StreamMessage<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(None)?;
        let event = match self.body {
            StreamBody::Media { .. } => "media",
            StreamBody::Mark { .. } => "mark",
            StreamBody::Clear => "clear",
        };
        map.serialize_entry("event", event)?;
        map.serialize_entry(self.id_key, self.stream_id)?;
        match &self.body {
            StreamBody::Media { payload } => map.serialize_entry("media", &MediaOut { payload })?,
            StreamBody::Mark { name } => map.serialize_entry("mark", &MarkOut { name })?,
            StreamBody::Clear => {}
        }
        map.end()
    }
}

/// Serialize the frames a stream-addressed protocol has messages for:
/// output audio becomes `media`, an interruption `clear`, and the end of a
/// TTS response a `mark` named after its context.
///
/// Nothing can be addressed before the stream identifier is known, so every
/// frame is dropped until then. `payload` encodes PCM at a given sample rate
/// for the provider and returns `None` when there is nothing to send.
pub(super) fn serialize_stream_frame(
    frame: &FrameEnum,
    id_key: &'static str,
    stream_id: Option<&str>,
    payload: impl FnOnce(&[u8], u32) -> Option<String>,
) -> Option<SerializedFrame> {
    let stream_id = stream_id?;
    let body = match frame {
        FrameEnum::OutputAudioRaw(audio) => StreamBody::Media {
            payload: payload(&audio.audio.audio, audio.audio.sample_rate)?,
        },
        FrameEnum::Interruption(_) => StreamBody::Clear,
        FrameEnum::TTSStopped(stopped) => StreamBody::Mark {
            name: stopped.context_id.as_deref().unwrap_or("tts_stopped"),
        },
        _ => return None,
    };
    json_text(&StreamMessage {
        id_key,
        stream_id,
        body,
    })
}
