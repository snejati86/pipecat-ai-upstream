// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! Protobuf-based frame serializer.
//!
//! Provides efficient binary serialization and deserialization of common
//! pipeline frames using Protocol Buffers via `prost`. Unlike the JSON
//! serializer, audio data is transmitted as raw bytes (no base64 encoding),
//! making this format significantly more compact for audio-heavy workloads.
//!
//! # Wire format
//!
//! Each serialized message is a single protobuf `Frame` wrapper containing
//! exactly one frame variant via a `oneof` field:
//!
//! - `text` -- [`TextFrame`](crate::frames::TextFrame)
//! - `audio_input` -- [`InputAudioRawFrame`](crate::frames::InputAudioRawFrame)
//! - `audio_output` -- [`OutputAudioRawFrame`](crate::frames::OutputAudioRawFrame)
//! - `transcription` -- [`TranscriptionFrame`](crate::frames::TranscriptionFrame)
//! - `interim_transcription` -- [`InterimTranscriptionFrame`](crate::frames::InterimTranscriptionFrame)
//! - `message_input` -- [`InputTransportMessageFrame`](crate::frames::InputTransportMessageFrame)
//! - `message_output` -- [`OutputTransportMessageFrame`](crate::frames::OutputTransportMessageFrame)
//! - `start` -- [`StartFrame`](crate::frames::StartFrame)
//! - `end` -- [`EndFrame`](crate::frames::EndFrame)
//! - `cancel` -- [`CancelFrame`](crate::frames::CancelFrame)
//! - `error` -- [`ErrorFrame`](crate::frames::ErrorFrame)

use prost::Message;
use tracing::warn;

use super::audio_proto::AudioRaw;
use crate::frames::{self, AudioRawData, Frame, FrameEnum};
use crate::serializers::{
    Deserialized, FrameSerializer, SerializedFrame, SerializerError, WireData,
};

/// Include the generated protobuf types from the `pipecat.frames` package.
pub mod proto {
    include!(concat!(env!("OUT_DIR"), "/pipecat.frames.rs"));
}

/// A protobuf frame serializer for common Pipecat frame types.
///
/// Supports the same frame types as [`JsonFrameSerializer`](crate::serializers::json::JsonFrameSerializer),
/// but uses Protocol Buffers for a compact binary wire format. Audio data is
/// encoded as raw bytes (no base64 overhead).
///
/// All serialized output uses [`SerializedFrame::Binary`] since protobuf is a
/// binary format.
#[derive(Debug)]
pub struct ProtobufFrameSerializer;

impl ProtobufFrameSerializer {
    /// Create a new protobuf frame serializer.
    pub fn new() -> Self {
        Self
    }
}

impl Default for ProtobufFrameSerializer {
    fn default() -> Self {
        Self::new()
    }
}

/// `oneof` field numbers of the audio variants in the `Frame` wrapper.
const AUDIO_INPUT_TAG: u32 = 2;
const AUDIO_OUTPUT_TAG: u32 = 3;

fn audio_raw<'a>(frame: &'a impl Frame, audio: &'a AudioRawData) -> AudioRaw<'a> {
    AudioRaw {
        id: frame.id(),
        name: frame.name(),
        audio: &audio.audio,
        sample_rate: audio.sample_rate,
        num_channels: audio.num_channels,
        pts: frame.pts(),
    }
}

impl FrameSerializer for ProtobufFrameSerializer {
    fn serialize(&self, frame: &FrameEnum) -> Option<SerializedFrame> {
        let bytes = match frame {
            FrameEnum::InputAudioRaw(f) => audio_raw(f, &f.audio).encode_wrapped(AUDIO_INPUT_TAG),
            FrameEnum::OutputAudioRaw(f) => audio_raw(f, &f.audio).encode_wrapped(AUDIO_OUTPUT_TAG),
            other => serialize_frame_to_proto(other)?.encode_to_vec(),
        };
        Some(SerializedFrame::Binary(bytes))
    }

    fn deserialize(&mut self, data: WireData<'_>) -> Result<Deserialized, SerializerError> {
        let frame = proto::Frame::decode(data.as_bytes())?
            .frame
            .ok_or(SerializerError::EmptyProtobuf)?;
        Ok(Deserialized::frame(deserialize_frame_from_proto(frame)?))
    }
}

/// Serialize a pipeline frame other than raw audio to a protobuf `Frame`
/// wrapper.
///
/// Returns `None` if the frame type is not supported.
fn serialize_frame_to_proto(frame: &FrameEnum) -> Option<proto::Frame> {
    match frame {
        // TextFrame
        FrameEnum::Text(f) => Some(proto::Frame {
            frame: Some(proto::frame::Frame::Text(proto::TextFrame {
                id: f.id(),
                name: f.name().to_string(),
                text: f.text.clone(),
            })),
        }),
        // TranscriptionFrame
        FrameEnum::Transcription(f) => Some(proto::Frame {
            frame: Some(proto::frame::Frame::Transcription(
                proto::TranscriptionFrame {
                    id: f.id(),
                    name: f.name().to_string(),
                    text: f.text.clone(),
                    user_id: f.user_id.clone(),
                    timestamp: f.timestamp.clone(),
                    language: f.language.clone(),
                },
            )),
        }),
        // InterimTranscriptionFrame
        FrameEnum::InterimTranscription(f) => Some(proto::Frame {
            frame: Some(proto::frame::Frame::InterimTranscription(
                proto::InterimTranscriptionFrame {
                    id: f.id(),
                    name: f.name().to_string(),
                    text: f.text.clone(),
                    user_id: f.user_id.clone(),
                    timestamp: f.timestamp.clone(),
                    language: f.language.clone(),
                },
            )),
        }),
        // InputTransportMessageFrame
        FrameEnum::InputTransportMessage(f) => {
            let data = serde_json::to_string(&f.message).ok()?;
            Some(proto::Frame {
                frame: Some(proto::frame::Frame::MessageInput(
                    proto::TransportMessageFrame { data },
                )),
            })
        }
        // OutputTransportMessageFrame
        FrameEnum::OutputTransportMessage(f) => {
            let data = serde_json::to_string(&f.message).ok()?;
            Some(proto::Frame {
                frame: Some(proto::frame::Frame::MessageOutput(
                    proto::TransportMessageFrame { data },
                )),
            })
        }
        // StartFrame
        FrameEnum::Start(f) => Some(proto::Frame {
            frame: Some(proto::frame::Frame::Start(proto::StartFrame {
                audio_in_sample_rate: f.audio_in_sample_rate,
                audio_out_sample_rate: f.audio_out_sample_rate,
                allow_interruptions: f.allow_interruptions,
                enable_metrics: f.enable_metrics,
            })),
        }),
        // EndFrame
        FrameEnum::End(_) => Some(proto::Frame {
            frame: Some(proto::frame::Frame::End(proto::EndFrame {})),
        }),
        // CancelFrame
        FrameEnum::Cancel(f) => Some(proto::Frame {
            frame: Some(proto::frame::Frame::Cancel(proto::CancelFrame {
                reason: f.reason.clone(),
            })),
        }),
        // ErrorFrame
        FrameEnum::Error(f) => Some(proto::Frame {
            frame: Some(proto::frame::Frame::Error(proto::ErrorFrame {
                error: f.error.clone(),
                fatal: f.fatal,
            })),
        }),
        _ => {
            warn!(
                "ProtobufFrameSerializer: unsupported frame type '{}'",
                frame.name()
            );
            None
        }
    }
}

/// Convert a decoded protobuf frame to a pipeline frame.
fn deserialize_frame_from_proto(
    frame: proto::frame::Frame,
) -> Result<frames::FrameEnum, SerializerError> {
    use frames::FrameEnum;
    Ok(match frame {
        proto::frame::Frame::Text(f) => FrameEnum::Text(frames::TextFrame::new(f.text)),
        proto::frame::Frame::Transcription(f) => {
            let mut frame = frames::TranscriptionFrame::new(f.text, f.user_id, f.timestamp);
            frame.language = f.language;
            FrameEnum::Transcription(frame)
        }
        proto::frame::Frame::InterimTranscription(f) => {
            let mut frame = frames::InterimTranscriptionFrame::new(f.text, f.user_id, f.timestamp);
            frame.language = f.language;
            FrameEnum::InterimTranscription(frame)
        }
        proto::frame::Frame::AudioInput(f) => FrameEnum::InputAudioRaw(
            frames::InputAudioRawFrame::new(f.audio, f.sample_rate, f.num_channels),
        ),
        proto::frame::Frame::AudioOutput(f) => FrameEnum::OutputAudioRaw(
            frames::OutputAudioRawFrame::new(f.audio, f.sample_rate, f.num_channels),
        ),
        proto::frame::Frame::MessageInput(f) => FrameEnum::InputTransportMessage(
            frames::InputTransportMessageFrame::new(serde_json::from_str(&f.data)?),
        ),
        proto::frame::Frame::MessageOutput(f) => FrameEnum::OutputTransportMessage(
            frames::OutputTransportMessageFrame::new(serde_json::from_str(&f.data)?),
        ),
        proto::frame::Frame::Start(f) => FrameEnum::Start(frames::StartFrame::new(
            f.audio_in_sample_rate,
            f.audio_out_sample_rate,
            f.allow_interruptions,
            f.enable_metrics,
        )),
        proto::frame::Frame::End(_) => FrameEnum::End(frames::EndFrame::new()),
        proto::frame::Frame::Cancel(f) => FrameEnum::Cancel(frames::CancelFrame::new(f.reason)),
        proto::frame::Frame::Error(f) => {
            FrameEnum::Error(frames::ErrorFrame::new(f.error, f.fatal))
        }
    })
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::frames::*;
    use crate::serializers::audio_proto;
    use crate::serializers::testing::decode;

    /// Helper to serialize and then deserialize a frame through the serializer.
    fn roundtrip(serializer: &ProtobufFrameSerializer, frame: &FrameEnum) -> FrameEnum {
        let serialized = serializer.serialize(frame).unwrap();
        decode(&mut ProtobufFrameSerializer::new(), (&serialized).into()).unwrap()
    }

    // -----------------------------------------------------------------------
    // Serialization format tests
    // -----------------------------------------------------------------------

    #[test]
    fn test_serializes_to_binary_format() {
        let serializer = ProtobufFrameSerializer::new();
        let frame = FrameEnum::from(TextFrame::new("hello"));

        let serialized = serializer.serialize(&frame).unwrap();
        assert!(
            matches!(serialized, SerializedFrame::Binary(_)),
            "Protobuf serializer should produce Binary frames"
        );
    }

    #[test]
    fn test_binary_is_smaller_than_json_for_audio() {
        let serializer = ProtobufFrameSerializer::new();
        let json_serializer = crate::serializers::json::JsonFrameSerializer::new();

        // Create a reasonably sized audio frame
        let audio_data = vec![0xABu8; 1024];
        let frame = FrameEnum::from(InputAudioRawFrame::new(audio_data, 16000, 1));

        let proto_serialized = serializer.serialize(&frame).unwrap();
        let json_serialized = json_serializer.serialize(&frame).unwrap();

        let proto_size = match &proto_serialized {
            SerializedFrame::Binary(b) => b.len(),
            SerializedFrame::Text(t) => t.len(),
        };
        let json_size = match &json_serialized {
            SerializedFrame::Binary(b) => b.len(),
            SerializedFrame::Text(t) => t.len(),
        };

        assert!(
            proto_size < json_size,
            "Protobuf ({} bytes) should be smaller than JSON ({} bytes) for audio",
            proto_size,
            json_size
        );
    }

    // -----------------------------------------------------------------------
    // Roundtrip tests
    // -----------------------------------------------------------------------

    #[test]
    fn test_roundtrip_text_frame() {
        let serializer = ProtobufFrameSerializer::new();
        let frame = FrameEnum::from(TextFrame::new("hello world".to_string()));

        match &roundtrip(&serializer, &frame) {
            FrameEnum::Text(tf) => assert_eq!(tf.text, "hello world"),
            other => panic!("expected TextFrame, got {}", other),
        }
    }

    #[test]
    fn test_roundtrip_text_frame_empty() {
        let serializer = ProtobufFrameSerializer::new();
        let frame = FrameEnum::from(TextFrame::new(""));

        match &roundtrip(&serializer, &frame) {
            FrameEnum::Text(tf) => assert_eq!(tf.text, ""),
            other => panic!("expected TextFrame, got {}", other),
        }
    }

    #[test]
    fn test_roundtrip_text_frame_unicode() {
        let serializer = ProtobufFrameSerializer::new();
        let unicode_text = "Hello, world! \u{041f}\u{0440}\u{0438}\u{0432}\u{0435}\u{0442} \u{043c}\u{0438}\u{0440}! \u{4f60}\u{597d}\u{4e16}\u{754c}!";
        let frame = FrameEnum::from(TextFrame::new(unicode_text));

        match &roundtrip(&serializer, &frame) {
            FrameEnum::Text(tf) => assert_eq!(tf.text, unicode_text),
            other => panic!("expected TextFrame, got {}", other),
        }
    }

    #[test]
    fn test_roundtrip_transcription_frame() {
        let serializer = ProtobufFrameSerializer::new();
        let frame = FrameEnum::from(TranscriptionFrame::new(
            "testing".to_string(),
            "user-1".to_string(),
            "2024-01-01T00:00:00Z".to_string(),
        ));

        match &roundtrip(&serializer, &frame) {
            FrameEnum::Transcription(tf) => {
                assert_eq!(tf.text, "testing");
                assert_eq!(tf.user_id, "user-1");
                assert_eq!(tf.timestamp, "2024-01-01T00:00:00Z");
                assert_eq!(tf.language, None);
            }
            other => panic!("expected TranscriptionFrame, got {}", other),
        }
    }

    #[test]
    fn test_roundtrip_transcription_frame_with_language() {
        let serializer = ProtobufFrameSerializer::new();
        let mut tf = TranscriptionFrame::new(
            "hola".to_string(),
            "user-2".to_string(),
            "2024-01-01T00:00:00Z".to_string(),
        );
        tf.language = Some("es".to_string());
        let frame = FrameEnum::from(tf);

        match &roundtrip(&serializer, &frame) {
            FrameEnum::Transcription(tf) => {
                assert_eq!(tf.text, "hola");
                assert_eq!(tf.language, Some("es".to_string()));
            }
            other => panic!("expected TranscriptionFrame, got {}", other),
        }
    }

    #[test]
    fn test_roundtrip_interim_transcription_frame() {
        let serializer = ProtobufFrameSerializer::new();
        let frame = FrameEnum::from(InterimTranscriptionFrame::new(
            "partial".to_string(),
            "user-3".to_string(),
            "2024-06-15T12:00:00Z".to_string(),
        ));

        match &roundtrip(&serializer, &frame) {
            FrameEnum::InterimTranscription(tf) => {
                assert_eq!(tf.text, "partial");
                assert_eq!(tf.user_id, "user-3");
                assert_eq!(tf.timestamp, "2024-06-15T12:00:00Z");
                assert_eq!(tf.language, None);
            }
            other => panic!("expected InterimTranscriptionFrame, got {}", other),
        }
    }

    #[test]
    fn test_roundtrip_interim_transcription_frame_with_language() {
        let serializer = ProtobufFrameSerializer::new();
        let mut itf = InterimTranscriptionFrame::new(
            "bonjour".to_string(),
            "user-4".to_string(),
            "2024-06-15T12:00:00Z".to_string(),
        );
        itf.language = Some("fr".to_string());
        let frame = FrameEnum::from(itf);

        match &roundtrip(&serializer, &frame) {
            FrameEnum::InterimTranscription(tf) => {
                assert_eq!(tf.text, "bonjour");
                assert_eq!(tf.language, Some("fr".to_string()));
            }
            other => panic!("expected InterimTranscriptionFrame, got {}", other),
        }
    }

    #[test]
    fn test_roundtrip_input_audio_frame() {
        let serializer = ProtobufFrameSerializer::new();
        let audio_data = vec![0u8, 1, 2, 3, 4, 5, 6, 7];
        let frame = FrameEnum::from(InputAudioRawFrame::new(audio_data.clone(), 16000, 1));

        match &roundtrip(&serializer, &frame) {
            FrameEnum::InputAudioRaw(af) => {
                assert_eq!(af.audio.audio, audio_data);
                assert_eq!(af.audio.sample_rate, 16000);
                assert_eq!(af.audio.num_channels, 1);
            }
            other => panic!("expected InputAudioRawFrame, got {}", other),
        }
    }

    #[test]
    fn test_roundtrip_input_audio_frame_stereo() {
        let serializer = ProtobufFrameSerializer::new();
        let audio_data = vec![0u8; 16];
        let frame = FrameEnum::from(InputAudioRawFrame::new(audio_data.clone(), 48000, 2));

        match &roundtrip(&serializer, &frame) {
            FrameEnum::InputAudioRaw(af) => {
                assert_eq!(af.audio.audio, audio_data);
                assert_eq!(af.audio.sample_rate, 48000);
                assert_eq!(af.audio.num_channels, 2);
            }
            other => panic!("expected InputAudioRawFrame, got {}", other),
        }
    }

    #[test]
    fn test_roundtrip_output_audio_frame() {
        let serializer = ProtobufFrameSerializer::new();
        let audio_data = vec![10u8, 20, 30, 40];
        let frame = FrameEnum::from(OutputAudioRawFrame::new(audio_data.clone(), 24000, 2));

        match &roundtrip(&serializer, &frame) {
            FrameEnum::OutputAudioRaw(af) => {
                assert_eq!(af.audio.audio, audio_data);
                assert_eq!(af.audio.sample_rate, 24000);
                assert_eq!(af.audio.num_channels, 2);
            }
            other => panic!("expected OutputAudioRawFrame, got {}", other),
        }
    }

    #[test]
    fn test_roundtrip_input_audio_empty() {
        let serializer = ProtobufFrameSerializer::new();
        let frame = FrameEnum::from(InputAudioRawFrame::new(vec![], 16000, 1));

        match &roundtrip(&serializer, &frame) {
            FrameEnum::InputAudioRaw(af) => {
                assert!(af.audio.audio.is_empty());
                assert_eq!(af.audio.sample_rate, 16000);
            }
            other => panic!("expected InputAudioRawFrame, got {}", other),
        }
    }

    #[test]
    fn test_roundtrip_message_frames() {
        let serializer = ProtobufFrameSerializer::new();

        // Output message
        let msg = serde_json::json!({"key": "value", "count": 42});
        let frame = FrameEnum::from(OutputTransportMessageFrame::new(msg.clone()));
        match &roundtrip(&serializer, &frame) {
            FrameEnum::OutputTransportMessage(mf) => assert_eq!(mf.message, msg),
            other => panic!("expected OutputTransportMessageFrame, got {}", other),
        }

        // Input message
        let frame2 = FrameEnum::from(InputTransportMessageFrame::new(msg.clone()));
        match &roundtrip(&serializer, &frame2) {
            FrameEnum::InputTransportMessage(mf2) => assert_eq!(mf2.message, msg),
            other => panic!("expected InputTransportMessageFrame, got {}", other),
        }
    }

    #[test]
    fn test_roundtrip_message_frame_complex_json() {
        let serializer = ProtobufFrameSerializer::new();
        let msg = serde_json::json!({
            "nested": {"a": [1, 2, 3]},
            "bool_val": true,
            "null_val": null,
            "float_val": std::f64::consts::PI
        });
        let frame = FrameEnum::from(InputTransportMessageFrame::new(msg.clone()));

        match &roundtrip(&serializer, &frame) {
            FrameEnum::InputTransportMessage(mf) => assert_eq!(mf.message, msg),
            other => panic!("expected InputTransportMessageFrame, got {}", other),
        }
    }

    #[test]
    fn test_roundtrip_start_frame() {
        let serializer = ProtobufFrameSerializer::new();
        let frame = FrameEnum::from(StartFrame::new(16000, 24000, true, true));

        match &roundtrip(&serializer, &frame) {
            FrameEnum::Start(sf) => {
                assert_eq!(sf.audio_in_sample_rate, 16000);
                assert_eq!(sf.audio_out_sample_rate, 24000);
                assert!(sf.allow_interruptions);
                assert!(sf.enable_metrics);
            }
            other => panic!("expected StartFrame, got {}", other),
        }
    }

    #[test]
    fn test_roundtrip_start_frame_defaults() {
        let serializer = ProtobufFrameSerializer::new();
        let frame = FrameEnum::from(StartFrame::new(8000, 8000, false, false));

        match &roundtrip(&serializer, &frame) {
            FrameEnum::Start(sf) => {
                assert_eq!(sf.audio_in_sample_rate, 8000);
                assert_eq!(sf.audio_out_sample_rate, 8000);
                assert!(!sf.allow_interruptions);
                assert!(!sf.enable_metrics);
            }
            other => panic!("expected StartFrame, got {}", other),
        }
    }

    #[test]
    fn test_roundtrip_end_frame() {
        let serializer = ProtobufFrameSerializer::new();
        let frame = FrameEnum::from(EndFrame::new());
        assert!(matches!(roundtrip(&serializer, &frame), FrameEnum::End(_)));
    }

    #[test]
    fn test_roundtrip_cancel_frame() {
        let serializer = ProtobufFrameSerializer::new();
        let frame = FrameEnum::from(CancelFrame::new(Some("test reason".to_string())));

        match &roundtrip(&serializer, &frame) {
            FrameEnum::Cancel(cf) => assert_eq!(cf.reason, Some("test reason".to_string())),
            other => panic!("expected CancelFrame, got {}", other),
        }
    }

    #[test]
    fn test_roundtrip_cancel_frame_no_reason() {
        let serializer = ProtobufFrameSerializer::new();
        let frame = FrameEnum::from(CancelFrame::new(None));

        match &roundtrip(&serializer, &frame) {
            FrameEnum::Cancel(cf) => assert_eq!(cf.reason, None),
            other => panic!("expected CancelFrame, got {}", other),
        }
    }

    #[test]
    fn test_roundtrip_error_frame() {
        let serializer = ProtobufFrameSerializer::new();
        let frame = FrameEnum::from(ErrorFrame::new("something went wrong".to_string(), false));

        match &roundtrip(&serializer, &frame) {
            FrameEnum::Error(ef) => {
                assert_eq!(ef.error, "something went wrong");
                assert!(!ef.fatal);
            }
            other => panic!("expected ErrorFrame, got {}", other),
        }
    }

    #[test]
    fn test_roundtrip_error_frame_fatal() {
        let serializer = ProtobufFrameSerializer::new();
        let frame = FrameEnum::from(ErrorFrame::new("fatal error".to_string(), true));

        match &roundtrip(&serializer, &frame) {
            FrameEnum::Error(ef) => {
                assert_eq!(ef.error, "fatal error");
                assert!(ef.fatal);
            }
            other => panic!("expected ErrorFrame, got {}", other),
        }
    }

    // -----------------------------------------------------------------------
    // Error handling tests
    // -----------------------------------------------------------------------

    #[test]
    fn test_malformed_data_returns_none() {
        let mut serializer = ProtobufFrameSerializer::new();
        assert!(matches!(
            serializer.deserialize(WireData::Binary(b"not protobuf data!!!!")),
            Err(SerializerError::Protobuf(_))
        ));
    }

    #[test]
    fn test_empty_data_returns_none() {
        let mut serializer = ProtobufFrameSerializer::new();
        // An empty protobuf message decodes as Frame { frame: None }.
        assert!(matches!(
            serializer.deserialize(WireData::Binary(b"")),
            Err(SerializerError::EmptyProtobuf)
        ));
    }

    #[test]
    fn test_unsupported_frame_type_returns_none() {
        let serializer = ProtobufFrameSerializer::new();
        // LLMTextFrame is not supported by the serializer
        let frame = FrameEnum::from(crate::frames::LLMTextFrame::new("hello".to_string()));
        assert!(serializer.serialize(&frame).is_none());
    }

    // -----------------------------------------------------------------------
    // Large payload tests
    // -----------------------------------------------------------------------

    #[test]
    fn test_roundtrip_large_audio_frame() {
        let serializer = ProtobufFrameSerializer::new();
        let audio_data = vec![0xABu8; 32000];
        let frame = FrameEnum::from(InputAudioRawFrame::new(audio_data.clone(), 16000, 1));

        match &roundtrip(&serializer, &frame) {
            FrameEnum::InputAudioRaw(af) => assert_eq!(af.audio.audio, audio_data),
            other => panic!("expected InputAudioRawFrame, got {}", other),
        }
    }

    #[test]
    fn test_roundtrip_large_text_frame() {
        let serializer = ProtobufFrameSerializer::new();
        let long_text = "x".repeat(100_000);
        let frame = FrameEnum::from(TextFrame::new(long_text.clone()));

        match &roundtrip(&serializer, &frame) {
            FrameEnum::Text(tf) => assert_eq!(tf.text, long_text),
            other => panic!("expected TextFrame, got {}", other),
        }
    }

    // -----------------------------------------------------------------------
    // Default constructor test
    // -----------------------------------------------------------------------

    #[test]
    fn test_default_constructor() {
        let _serializer = ProtobufFrameSerializer::new();
        // Just ensures Default is implemented and doesn't panic
    }

    // -----------------------------------------------------------------------
    // Audio direction disambiguation tests
    // -----------------------------------------------------------------------

    #[test]
    fn test_input_and_output_audio_are_distinct() {
        let serializer = ProtobufFrameSerializer::new();
        let audio_data = vec![1u8, 2, 3, 4];

        let input_frame = FrameEnum::from(InputAudioRawFrame::new(audio_data.clone(), 16000, 1));
        let input_deserialized = roundtrip(&serializer, &input_frame);

        let output_frame = FrameEnum::from(OutputAudioRawFrame::new(audio_data, 16000, 1));
        let output_deserialized = roundtrip(&serializer, &output_frame);

        assert!(matches!(input_deserialized, FrameEnum::InputAudioRaw(_)));
        assert!(!matches!(input_deserialized, FrameEnum::OutputAudioRaw(_)));

        assert!(matches!(output_deserialized, FrameEnum::OutputAudioRaw(_)));
        assert!(!matches!(output_deserialized, FrameEnum::InputAudioRaw(_)));
    }

    #[test]
    fn test_input_and_output_messages_are_distinct() {
        let serializer = ProtobufFrameSerializer::new();
        let msg = serde_json::json!({"direction": "test"});

        let input_frame = FrameEnum::from(InputTransportMessageFrame::new(msg.clone()));
        let input_deserialized = roundtrip(&serializer, &input_frame);

        let output_frame = FrameEnum::from(OutputTransportMessageFrame::new(msg));
        let output_deserialized = roundtrip(&serializer, &output_frame);

        assert!(matches!(
            input_deserialized,
            FrameEnum::InputTransportMessage(_)
        ));
        assert!(!matches!(
            input_deserialized,
            FrameEnum::OutputTransportMessage(_)
        ));

        assert!(matches!(
            output_deserialized,
            FrameEnum::OutputTransportMessage(_)
        ));
        assert!(!matches!(
            output_deserialized,
            FrameEnum::InputTransportMessage(_)
        ));
    }

    // -----------------------------------------------------------------------
    // Transcription vs interim transcription distinction
    // -----------------------------------------------------------------------

    #[test]
    fn test_transcription_and_interim_are_distinct() {
        let serializer = ProtobufFrameSerializer::new();

        let final_frame = FrameEnum::from(TranscriptionFrame::new(
            "final".to_string(),
            "user-1".to_string(),
            "ts".to_string(),
        ));
        let interim_frame = FrameEnum::from(InterimTranscriptionFrame::new(
            "interim".to_string(),
            "user-1".to_string(),
            "ts".to_string(),
        ));

        let final_deserialized = roundtrip(&serializer, &final_frame);
        let interim_deserialized = roundtrip(&serializer, &interim_frame);

        assert!(matches!(final_deserialized, FrameEnum::Transcription(_)));
        assert!(!matches!(
            final_deserialized,
            FrameEnum::InterimTranscription(_)
        ));

        assert!(matches!(
            interim_deserialized,
            FrameEnum::InterimTranscription(_)
        ));
        assert!(!matches!(interim_deserialized, FrameEnum::Transcription(_)));
    }

    #[test]
    fn borrowed_audio_encodes_like_the_generated_message() {
        for audio in audio_proto::cases() {
            let generated = || proto::AudioRawFrame {
                id: audio.id,
                name: audio.name.to_owned(),
                audio: audio.audio.to_vec(),
                sample_rate: audio.sample_rate,
                num_channels: audio.num_channels,
                pts: audio.pts,
            };
            let input = proto::Frame {
                frame: Some(proto::frame::Frame::AudioInput(generated())),
            };
            assert_eq!(audio.encode_wrapped(AUDIO_INPUT_TAG), input.encode_to_vec());
            let output = proto::Frame {
                frame: Some(proto::frame::Frame::AudioOutput(generated())),
            };
            assert_eq!(
                audio.encode_wrapped(AUDIO_OUTPUT_TAG),
                output.encode_to_vec()
            );
        }
    }

    #[test]
    fn audio_frames_carry_their_identity_on_the_wire() {
        let mut frame = OutputAudioRawFrame::new(vec![1, 2, 3, 4], 24000, 2);
        frame.set_pts(Some(99));
        let id = frame.id();
        let Some(SerializedFrame::Binary(bytes)) =
            ProtobufFrameSerializer::new().serialize(&frame.into())
        else {
            panic!("expected a binary message");
        };
        let Some(proto::frame::Frame::AudioOutput(audio)) =
            proto::Frame::decode(bytes.as_slice()).unwrap().frame
        else {
            panic!("expected output audio");
        };
        assert_eq!(audio.id, id);
        assert_eq!(audio.name, "OutputAudioRawFrame");
        assert_eq!(audio.audio, [1, 2, 3, 4]);
        assert_eq!(audio.sample_rate, 24000);
        assert_eq!(audio.num_channels, 2);
        assert_eq!(audio.pts, Some(99));
    }
}
