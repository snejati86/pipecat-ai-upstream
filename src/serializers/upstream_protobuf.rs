// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! WebSocket protobuf format from the official Python `pipecat-ai` 1.18.0 release.
//! The schema in `proto/upstream.proto` is the release's `pipecat/frames/frames.proto`.
//! Select this serializer explicitly for upstream clients. The Rust-specific
//! [protobuf serializer](super::protobuf::ProtobufFrameSerializer) has different wire tags.

use prost::Message;

use super::audio_proto::AudioRaw;
use super::{Deserialized, FrameSerializer, SerializedFrame, SerializerError, WireData};
use crate::frames::{
    Frame, FrameEnum, FrameFields, InputAudioRawFrame, InputTransportMessageFrame,
    InterruptionFrame, TextFrame, TranscriptionFrame,
};

mod proto {
    include!(concat!(env!("OUT_DIR"), "/pipecat.rs"));
}

use proto::frame::Frame as Payload;

/// `oneof` field number of `audio` in the `Frame` wrapper.
const AUDIO_TAG: u32 = 2;

/// Metadata key for an incoming peer's name. Rust frames have static type
/// names, so the serializer retains the peer's name here for forwarding.
pub const WIRE_NAME_KEY: &str = "pipecat.protobuf.name";

/// Server-side upstream protocol. Audio and transport messages are encoded
/// from output frames and decoded into input frames. The other wire types
/// (text, transcription and interruption) have the same type in each direction.
#[derive(Debug, Default)]
pub struct UpstreamProtobufFrameSerializer;

impl UpstreamProtobufFrameSerializer {
    /// Create an upstream-compatible serializer.
    pub fn new() -> Self {
        Self
    }
}

fn wire_name(frame: &impl Frame) -> String {
    frame
        .metadata()
        .get(WIRE_NAME_KEY)
        .and_then(serde_json::Value::as_str)
        .unwrap_or_else(|| frame.name())
        .to_owned()
}

fn restore_identity(fields: &mut FrameFields, id: u64, name: String) {
    // Upstream uses zero and the empty string for unspecified identity.
    if id != 0 {
        fields.id = id;
    }
    if !name.is_empty() {
        fields
            .metadata
            .get_or_insert_with(Default::default)
            .insert(WIRE_NAME_KEY.to_owned(), name.into());
    }
}

impl FrameSerializer for UpstreamProtobufFrameSerializer {
    fn serialize(&self, frame: &FrameEnum) -> Option<SerializedFrame> {
        let payload = match frame {
            FrameEnum::Text(f) => Payload::Text(proto::TextFrame {
                id: f.id(),
                name: wire_name(f),
                text: f.text.clone(),
            }),
            FrameEnum::OutputAudioRaw(f) => {
                let audio = AudioRaw {
                    id: f.id(),
                    name: &wire_name(f),
                    audio: &f.audio.audio,
                    sample_rate: f.audio.sample_rate,
                    num_channels: f.audio.num_channels,
                    pts: f.pts(),
                };
                return Some(SerializedFrame::Binary(audio.encode_wrapped(AUDIO_TAG)));
            }
            FrameEnum::Transcription(f) => Payload::Transcription(proto::TranscriptionFrame {
                id: f.id(),
                name: wire_name(f),
                text: f.text.clone(),
                user_id: f.user_id.clone(),
                timestamp: f.timestamp.clone(),
            }),
            FrameEnum::OutputTransportMessage(f) => Payload::Message(proto::MessageFrame {
                data: f.message.to_string(),
            }),
            FrameEnum::OutputTransportMessageUrgent(f) => Payload::Message(proto::MessageFrame {
                data: f.message.to_string(),
            }),
            FrameEnum::Interruption(f) => Payload::Interruption(proto::InterruptionFrame {
                id: f.id(),
                name: wire_name(f),
            }),
            _ => return None,
        };
        let wrapper = proto::Frame {
            frame: Some(payload),
        };
        Some(SerializedFrame::Binary(wrapper.encode_to_vec()))
    }

    fn deserialize(&mut self, data: WireData<'_>) -> Result<Deserialized, SerializerError> {
        let payload = proto::Frame::decode(data.as_bytes())?
            .frame
            .ok_or(SerializerError::EmptyProtobuf)?;
        let frame: FrameEnum = match payload {
            Payload::Text(f) => {
                let mut frame = TextFrame::new(f.text);
                restore_identity(&mut frame.fields, f.id, f.name);
                frame.into()
            }
            Payload::Audio(f) => {
                let mut frame = InputAudioRawFrame::new(f.audio, f.sample_rate, f.num_channels);
                frame.set_pts(f.pts);
                restore_identity(&mut frame.fields, f.id, f.name);
                frame.into()
            }
            Payload::Transcription(f) => {
                let mut frame = TranscriptionFrame::new(f.text, f.user_id, f.timestamp);
                restore_identity(&mut frame.fields, f.id, f.name);
                frame.into()
            }
            Payload::Message(f) => {
                InputTransportMessageFrame::new(serde_json::from_str(&f.data)?).into()
            }
            Payload::Interruption(f) => {
                let mut frame = InterruptionFrame::new();
                restore_identity(&mut frame.fields, f.id, f.name);
                frame.into()
            }
        };
        Ok(Deserialized::frame(frame))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::frames::{EndFrame, OutputAudioRawFrame, OutputTransportMessageUrgentFrame};
    use crate::serializers::audio_proto;
    use crate::serializers::testing::decode_binary;

    // Golden bytes generated by pipecat-ai 1.18.0 frames_pb2.Frame.SerializeToString().
    const TEXT: &[u8] = b"\x0a\x0c\x08*\x12\x01t\x1a\x05hello";
    const TRANSCRIPTION: &[u8] = b"\x1a\x14\x08*\x12\x01t\x1a\x05hello\x22\x01u\x2a\x03now";
    const INTERRUPTION: &[u8] = b"\x2a\x05\x08*\x12\x01i";
    const AUDIO: &[u8] = b"\x12\x12\x08*\x12\x01a\x1a\x041234\x20\x80\x7d\x28\x01\x30\x0a";
    const RTVI_MESSAGE: &[u8] = b"\x22\x15\x0a\x13{\"label\":\"rtvi-ai\"}";

    fn encoded(frame: &FrameEnum) -> Vec<u8> {
        match UpstreamProtobufFrameSerializer.serialize(frame) {
            Some(SerializedFrame::Binary(data)) => data,
            _ => panic!("expected a binary protobuf message"),
        }
    }

    #[test]
    fn upstream_text_transcription_and_interruption_keep_wire_identity() {
        for bytes in [TEXT, TRANSCRIPTION, INTERRUPTION] {
            let frame = decode_binary(&mut UpstreamProtobufFrameSerializer, bytes).unwrap();
            match &frame {
                FrameEnum::Text(f) => assert_eq!(f.text, "hello"),
                FrameEnum::Transcription(f) => {
                    assert_eq!(f.text, "hello");
                    assert_eq!(f.user_id, "u");
                    assert_eq!(f.timestamp, "now");
                }
                FrameEnum::Interruption(_) => {}
                _ => panic!("unexpected frame type"),
            }
            assert_eq!(frame.id(), 42);
            assert_eq!(encoded(&frame), bytes);
        }
    }

    #[test]
    fn upstream_audio_decodes_to_input_and_encodes_from_output() {
        let frame = decode_binary(&mut UpstreamProtobufFrameSerializer, AUDIO).unwrap();
        assert!(UpstreamProtobufFrameSerializer.serialize(&frame).is_none());
        let FrameEnum::InputAudioRaw(input) = frame else {
            panic!("expected input audio");
        };
        assert_eq!(input.audio.audio, b"1234");
        assert_eq!(input.audio.sample_rate, 16_000);
        assert_eq!(input.audio.num_channels, 1);
        assert_eq!(input.pts(), Some(10));
        let mut output = OutputAudioRawFrame::new(input.audio.audio, 16_000, 1);
        output.fields = input.fields;
        assert_eq!(encoded(&output.into()), AUDIO);
    }

    #[test]
    fn urgent_rtvi_message_uses_standard_message_tag() {
        let message = serde_json::json!({"label": "rtvi-ai"});
        assert_eq!(
            encoded(&OutputTransportMessageUrgentFrame::new(message.clone()).into()),
            RTVI_MESSAGE,
        );
        let frame = decode_binary(&mut UpstreamProtobufFrameSerializer, RTVI_MESSAGE).unwrap();
        let FrameEnum::InputTransportMessage(input) = frame else {
            panic!("expected input transport message");
        };
        assert_eq!(input.message, message);
    }

    #[test]
    fn unsupported_or_invalid_frames_are_dropped() {
        let mut serializer = UpstreamProtobufFrameSerializer;
        assert!(serializer.serialize(&EndFrame::new().into()).is_none());
        for bytes in [&[][..], &[0xff], &[0x32, 0], b"\x22\x03\x0a\x01!"] {
            assert!(serializer.deserialize(WireData::Binary(bytes)).is_err());
        }
    }

    #[test]
    fn borrowed_audio_encodes_like_the_generated_message() {
        for audio in audio_proto::cases() {
            let generated = proto::Frame {
                frame: Some(Payload::Audio(proto::AudioRawFrame {
                    id: audio.id,
                    name: audio.name.to_owned(),
                    audio: audio.audio.to_vec(),
                    sample_rate: audio.sample_rate,
                    num_channels: audio.num_channels,
                    pts: audio.pts,
                })),
            };
            assert_eq!(audio.encode_wrapped(AUDIO_TAG), generated.encode_to_vec());
        }
    }
}
