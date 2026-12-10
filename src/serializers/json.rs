//! JSON-based frame serializer.
//!
//! Provides serialization and deserialization of common pipeline frames
//! to and from JSON. Audio data is base64-encoded within the JSON payload.
//!
//! # Wire format
//!
//! Each serialized message is a JSON object with a `type` field that
//! identifies the frame kind, plus frame-specific fields:
//!
//! ```json
//! { "type": "text", "text": "Hello world" }
//! { "type": "transcription", "text": "...", "user_id": "...", "timestamp": "..." }
//! { "type": "audio_input",  "audio": "<base64>", "sample_rate": 16000, "num_channels": 1 }
//! { "type": "audio_output", "audio": "<base64>", "sample_rate": 16000, "num_channels": 1 }
//! { "type": "message_input",  "message": { ... } }
//! { "type": "message_output", "message": { ... } }
//! { "type": "start", "audio_in_sample_rate": 16000, "audio_out_sample_rate": 24000, "allow_interruptions": false, "enable_metrics": false }
//! { "type": "end" }
//! { "type": "cancel" }
//! { "type": "error", "error": "...", "fatal": false }
//! ```

use base64::display::Base64Display;
use base64::engine::general_purpose::STANDARD;
use serde::{Deserialize, Serialize, Serializer};
use tracing::warn;

use crate::frames::*;
use crate::serializers::{
    Deserialized, FrameSerializer, SerializedFrame, SerializerError, WireData,
};
use crate::utils::helpers::decode_base64;

/// A JSON frame serializer for common Pipecat frame types.
///
/// Supports `TextFrame`, `TranscriptionFrame`, `InputAudioRawFrame`,
/// `OutputAudioRawFrame`, `InputTransportMessageFrame`,
/// `OutputTransportMessageFrame`, `StartFrame`, `EndFrame`,
/// `CancelFrame`, and `ErrorFrame`.
///
/// Audio bytes are base64-encoded in the JSON payload to keep the format
/// text-safe for WebSocket text messages.
#[derive(Debug)]
pub struct JsonFrameSerializer;

impl JsonFrameSerializer {
    /// Create a new JSON frame serializer.
    pub fn new() -> Self {
        Self
    }
}

impl Default for JsonFrameSerializer {
    fn default() -> Self {
        Self::new()
    }
}

/// Audio bytes written as a base64 JSON string.
struct Base64<'a>(&'a [u8]);

impl Serialize for Base64<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(&Base64Display::new(self.0, &STANDARD))
    }
}

/// An outbound message, borrowing from the frame it encodes.
///
/// Fields are declared in the order they appear on the wire: `type` leads
/// the messages with a payload object and is sorted among the keys of the
/// others.
#[derive(Serialize)]
#[serde(untagged)]
enum WireOut<'a> {
    Text {
        text: &'a str,
        r#type: &'static str,
    },
    Transcription {
        r#type: &'static str,
        #[serde(skip_serializing_if = "Option::is_none")]
        language: Option<&'a str>,
        text: &'a str,
        timestamp: &'a str,
        user_id: &'a str,
    },
    Audio {
        r#type: &'static str,
        audio: Base64<'a>,
        num_channels: u32,
        sample_rate: u32,
    },
    Message {
        r#type: &'static str,
        message: &'a serde_json::Value,
    },
    Start {
        r#type: &'static str,
        allow_interruptions: bool,
        audio_in_sample_rate: u32,
        audio_out_sample_rate: u32,
        enable_metrics: bool,
    },
    End {
        r#type: &'static str,
    },
    Cancel {
        reason: Option<&'a str>,
        r#type: &'static str,
    },
    Error {
        #[serde(skip_serializing_if = "Option::is_none")]
        category: Option<ErrorCategory>,
        error: &'a str,
        fatal: bool,
        r#type: &'static str,
    },
}

impl<'a> WireOut<'a> {
    fn audio(r#type: &'static str, audio: &'a AudioRawData) -> Self {
        Self::Audio {
            r#type,
            audio: Base64(&audio.audio),
            num_channels: audio.num_channels,
            sample_rate: audio.sample_rate,
        }
    }

    /// The wire message for a frame, or `None` when the format has none.
    fn from_frame(frame: &'a FrameEnum) -> Option<Self> {
        Some(match frame {
            FrameEnum::Text(f) => Self::Text {
                text: &f.text,
                r#type: "text",
            },
            FrameEnum::Transcription(f) => Self::Transcription {
                r#type: "transcription",
                language: f.language.as_deref(),
                text: &f.text,
                timestamp: &f.timestamp,
                user_id: &f.user_id,
            },
            FrameEnum::InputAudioRaw(f) => Self::audio("audio_input", &f.audio),
            FrameEnum::OutputAudioRaw(f) => Self::audio("audio_output", &f.audio),
            FrameEnum::InputTransportMessage(f) => Self::Message {
                r#type: "message_input",
                message: &f.message,
            },
            FrameEnum::OutputTransportMessage(f) => Self::Message {
                r#type: "message_output",
                message: &f.message,
            },
            FrameEnum::Start(f) => Self::Start {
                r#type: "start",
                allow_interruptions: f.allow_interruptions,
                audio_in_sample_rate: f.audio_in_sample_rate,
                audio_out_sample_rate: f.audio_out_sample_rate,
                enable_metrics: f.enable_metrics,
            },
            FrameEnum::End(_) => Self::End { r#type: "end" },
            FrameEnum::Cancel(f) => Self::Cancel {
                reason: f.reason.as_deref(),
                r#type: "cancel",
            },
            FrameEnum::Error(f) => Self::Error {
                category: (f.category != ErrorCategory::Unknown).then_some(f.category),
                error: &f.error,
                fatal: f.fatal,
                r#type: "error",
            },
            _ => return None,
        })
    }
}

/// An inbound message.
#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum WireIn {
    Text {
        text: String,
    },
    Transcription {
        text: String,
        user_id: String,
        timestamp: String,
        #[serde(default)]
        language: Option<String>,
    },
    AudioInput(WireAudioIn),
    AudioOutput(WireAudioIn),
    MessageInput {
        message: serde_json::Value,
    },
    MessageOutput {
        message: serde_json::Value,
    },
    Start {
        audio_in_sample_rate: u32,
        audio_out_sample_rate: u32,
        allow_interruptions: bool,
        enable_metrics: bool,
    },
    End,
    Cancel {
        #[serde(default)]
        reason: Option<String>,
    },
    Error {
        error: String,
        fatal: bool,
        #[serde(default)]
        category: ErrorCategory,
    },
    #[serde(other)]
    Unknown,
}

#[derive(Deserialize)]
struct WireAudioIn {
    /// Base64-encoded PCM audio bytes.
    audio: String,
    sample_rate: u32,
    num_channels: u32,
}

impl WireAudioIn {
    fn decode(self) -> Result<(Vec<u8>, u32, u32), SerializerError> {
        let audio = decode_base64(&self.audio).ok_or(SerializerError::Base64)?;
        Ok((audio, self.sample_rate, self.num_channels))
    }
}

impl FrameSerializer for JsonFrameSerializer {
    fn serialize(&self, frame: &FrameEnum) -> Option<SerializedFrame> {
        let Some(wire) = WireOut::from_frame(frame) else {
            warn!(
                "JsonFrameSerializer: unsupported frame type '{}'",
                frame.name()
            );
            return None;
        };
        serde_json::to_string(&wire).ok().map(SerializedFrame::Text)
    }

    fn deserialize(&mut self, data: WireData<'_>) -> Result<Deserialized, SerializerError> {
        let frame: FrameEnum = match serde_json::from_str(data.as_str()?)? {
            WireIn::Text { text } => TextFrame::new(text).into(),
            WireIn::Transcription {
                text,
                user_id,
                timestamp,
                language,
            } => {
                let mut frame = TranscriptionFrame::new(text, user_id, timestamp);
                frame.language = language;
                frame.into()
            }
            WireIn::AudioInput(audio) => {
                let (audio, sample_rate, num_channels) = audio.decode()?;
                InputAudioRawFrame::new(audio, sample_rate, num_channels).into()
            }
            WireIn::AudioOutput(audio) => {
                let (audio, sample_rate, num_channels) = audio.decode()?;
                OutputAudioRawFrame::new(audio, sample_rate, num_channels).into()
            }
            WireIn::MessageInput { message } => InputTransportMessageFrame::new(message).into(),
            WireIn::MessageOutput { message } => OutputTransportMessageFrame::new(message).into(),
            WireIn::Start {
                audio_in_sample_rate,
                audio_out_sample_rate,
                allow_interruptions,
                enable_metrics,
            } => StartFrame::new(
                audio_in_sample_rate,
                audio_out_sample_rate,
                allow_interruptions,
                enable_metrics,
            )
            .into(),
            WireIn::End => EndFrame::new().into(),
            WireIn::Cancel { reason } => CancelFrame::new(reason).into(),
            WireIn::Error {
                error,
                fatal,
                category,
            } => ErrorFrame::new(error, fatal).with_category(category).into(),
            WireIn::Unknown => return Ok(Deserialized::default()),
        };
        Ok(Deserialized::frame(frame))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::serializers::testing::{decode, decode_text, text};

    /// Helper to serialize and then deserialize a frame through the serializer.
    fn roundtrip(serializer: &JsonFrameSerializer, frame: &FrameEnum) -> FrameEnum {
        let serialized = serializer.serialize(frame).unwrap();
        decode(&mut JsonFrameSerializer::new(), (&serialized).into()).unwrap()
    }

    #[test]
    fn test_roundtrip_text_frame() {
        let serializer = JsonFrameSerializer::new();
        let frame = FrameEnum::from(TextFrame::new("hello world".to_string()));

        let deserialized = roundtrip(&serializer, &frame);
        match &deserialized {
            FrameEnum::Text(tf) => assert_eq!(tf.text, "hello world"),
            other => panic!("expected TextFrame, got {}", other),
        }
    }

    #[test]
    fn test_roundtrip_transcription_frame() {
        let serializer = JsonFrameSerializer::new();
        let frame = FrameEnum::from(TranscriptionFrame::new(
            "testing".to_string(),
            "user-1".to_string(),
            "2024-01-01T00:00:00Z".to_string(),
        ));

        let deserialized = roundtrip(&serializer, &frame);
        match &deserialized {
            FrameEnum::Transcription(tf) => {
                assert_eq!(tf.text, "testing");
                assert_eq!(tf.user_id, "user-1");
                assert_eq!(tf.timestamp, "2024-01-01T00:00:00Z");
            }
            other => panic!("expected TranscriptionFrame, got {}", other),
        }
    }

    #[test]
    fn test_roundtrip_transcription_frame_with_language() {
        let serializer = JsonFrameSerializer::new();
        let mut tf = TranscriptionFrame::new(
            "hola".to_string(),
            "user-2".to_string(),
            "2024-01-01T00:00:00Z".to_string(),
        );
        tf.language = Some("es".to_string());
        let frame = FrameEnum::from(tf);

        let deserialized = roundtrip(&serializer, &frame);
        match &deserialized {
            FrameEnum::Transcription(tf) => {
                assert_eq!(tf.text, "hola");
                assert_eq!(tf.language, Some("es".to_string()));
            }
            other => panic!("expected TranscriptionFrame, got {}", other),
        }
    }

    #[test]
    fn test_roundtrip_input_audio_frame() {
        let serializer = JsonFrameSerializer::new();
        let audio_data = vec![0u8, 1, 2, 3, 4, 5, 6, 7];
        let frame = FrameEnum::from(InputAudioRawFrame::new(audio_data.clone(), 16000, 1));

        let deserialized = roundtrip(&serializer, &frame);
        match &deserialized {
            FrameEnum::InputAudioRaw(af) => {
                assert_eq!(af.audio.audio, audio_data);
                assert_eq!(af.audio.sample_rate, 16000);
                assert_eq!(af.audio.num_channels, 1);
            }
            other => panic!("expected InputAudioRawFrame, got {}", other),
        }
    }

    #[test]
    fn test_roundtrip_output_audio_frame() {
        let serializer = JsonFrameSerializer::new();
        let audio_data = vec![10u8, 20, 30, 40];
        let frame = FrameEnum::from(OutputAudioRawFrame::new(audio_data.clone(), 24000, 2));

        let deserialized = roundtrip(&serializer, &frame);
        match &deserialized {
            FrameEnum::OutputAudioRaw(af) => {
                assert_eq!(af.audio.audio, audio_data);
                assert_eq!(af.audio.sample_rate, 24000);
                assert_eq!(af.audio.num_channels, 2);
            }
            other => panic!("expected OutputAudioRawFrame, got {}", other),
        }
    }

    #[test]
    fn test_roundtrip_message_frames() {
        let serializer = JsonFrameSerializer::new();

        // Output message
        let msg = serde_json::json!({"key": "value", "count": 42});
        let frame = FrameEnum::from(OutputTransportMessageFrame::new(msg.clone()));
        let deserialized = roundtrip(&serializer, &frame);
        match &deserialized {
            FrameEnum::OutputTransportMessage(mf) => assert_eq!(mf.message, msg),
            other => panic!("expected OutputTransportMessageFrame, got {}", other),
        }

        // Input message
        let frame2 = FrameEnum::from(InputTransportMessageFrame::new(msg.clone()));
        let deserialized2 = roundtrip(&serializer, &frame2);
        match &deserialized2 {
            FrameEnum::InputTransportMessage(mf2) => assert_eq!(mf2.message, msg),
            other => panic!("expected InputTransportMessageFrame, got {}", other),
        }
    }

    #[test]
    fn test_roundtrip_start_frame() {
        let serializer = JsonFrameSerializer::new();
        let frame = FrameEnum::from(StartFrame::new(16000, 24000, true, true));

        let deserialized = roundtrip(&serializer, &frame);
        match &deserialized {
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
    fn test_roundtrip_end_frame() {
        let serializer = JsonFrameSerializer::new();
        let frame = FrameEnum::from(EndFrame::new());

        let deserialized = roundtrip(&serializer, &frame);
        assert!(matches!(deserialized, FrameEnum::End(_)));
    }

    #[test]
    fn test_roundtrip_cancel_frame() {
        let serializer = JsonFrameSerializer::new();
        let frame = FrameEnum::from(CancelFrame::new(Some("test reason".to_string())));

        let deserialized = roundtrip(&serializer, &frame);
        match &deserialized {
            FrameEnum::Cancel(cf) => assert_eq!(cf.reason, Some("test reason".to_string())),
            other => panic!("expected CancelFrame, got {}", other),
        }
    }

    #[test]
    fn test_roundtrip_cancel_frame_no_reason() {
        let serializer = JsonFrameSerializer::new();
        let frame = FrameEnum::from(CancelFrame::new(None));

        let deserialized = roundtrip(&serializer, &frame);
        match &deserialized {
            FrameEnum::Cancel(cf) => assert_eq!(cf.reason, None),
            other => panic!("expected CancelFrame, got {}", other),
        }
    }

    #[test]
    fn test_roundtrip_error_frame() {
        let serializer = JsonFrameSerializer::new();
        let frame = FrameEnum::from(ErrorFrame::new("something went wrong".to_string(), false));

        let deserialized = roundtrip(&serializer, &frame);
        match &deserialized {
            FrameEnum::Error(ef) => {
                assert_eq!(ef.error, "something went wrong");
                assert!(!ef.fatal);
            }
            other => panic!("expected ErrorFrame, got {}", other),
        }
    }

    #[test]
    fn test_roundtrip_error_frame_fatal() {
        let serializer = JsonFrameSerializer::new();
        let frame = FrameEnum::from(ErrorFrame::new("fatal error".to_string(), true));

        let deserialized = roundtrip(&serializer, &frame);
        match &deserialized {
            FrameEnum::Error(ef) => {
                assert_eq!(ef.error, "fatal error");
                assert!(ef.fatal);
            }
            other => panic!("expected ErrorFrame, got {}", other),
        }
    }

    #[test]
    fn test_unknown_frame_type_returns_none() {
        let mut serializer = JsonFrameSerializer::new();
        let data = r#"{"type": "unknown_type", "foo": "bar"}"#;
        assert!(decode_text(&mut serializer, data).is_none());
    }

    #[test]
    fn test_malformed_json_returns_none() {
        let mut serializer = JsonFrameSerializer::new();
        assert!(matches!(
            serializer.deserialize(WireData::Text("not json")),
            Err(SerializerError::Json(_))
        ));
        assert!(matches!(
            serializer.deserialize(WireData::Text(r#"{"type":"text"}"#)),
            Err(SerializerError::Json(_))
        ));
        assert!(matches!(
            serializer.deserialize(WireData::Text(
                r#"{"type":"audio_input","audio":"!!!","sample_rate":16000,"num_channels":1}"#
            )),
            Err(SerializerError::Base64)
        ));
        assert!(matches!(
            serializer.deserialize(WireData::Binary(&[0xFF, 0xFE])),
            Err(SerializerError::Utf8(_))
        ));
    }

    #[test]
    fn binary_messages_holding_json_are_decoded() {
        let mut serializer = JsonFrameSerializer::new();
        let frame = decode(&mut serializer, WireData::Binary(br#"{"type":"end"}"#));
        assert!(matches!(frame, Some(FrameEnum::End(_))));
    }

    #[test]
    fn wire_output_is_byte_exact() {
        let serializer = JsonFrameSerializer::new();
        let wire = |frame: FrameEnum| text(serializer.serialize(&frame));

        let mut transcription =
            TranscriptionFrame::new("hi".to_string(), "u1".to_string(), "t0".to_string());
        assert_eq!(
            wire(transcription.clone().into()),
            r#"{"type":"transcription","text":"hi","timestamp":"t0","user_id":"u1"}"#
        );
        transcription.language = Some("en".into());
        assert_eq!(
            wire(transcription.into()),
            r#"{"type":"transcription","language":"en","text":"hi","timestamp":"t0","user_id":"u1"}"#
        );
        assert_eq!(
            wire(TextFrame::new("he\"llo").into()),
            r#"{"text":"he\"llo","type":"text"}"#
        );
        assert_eq!(
            wire(InputAudioRawFrame::new(vec![1, 2, 3, 4], 16000, 1).into()),
            r#"{"type":"audio_input","audio":"AQIDBA==","num_channels":1,"sample_rate":16000}"#
        );
        assert_eq!(
            wire(OutputAudioRawFrame::new(vec![1, 2, 3, 4], 24000, 2).into()),
            r#"{"type":"audio_output","audio":"AQIDBA==","num_channels":2,"sample_rate":24000}"#
        );
        assert_eq!(
            wire(InputTransportMessageFrame::new(serde_json::json!({"b": 1, "a": [1, 2]})).into()),
            r#"{"type":"message_input","message":{"a":[1,2],"b":1}}"#
        );
        assert_eq!(
            wire(OutputTransportMessageFrame::new(serde_json::json!({"b": 1, "a": null})).into()),
            r#"{"type":"message_output","message":{"a":null,"b":1}}"#
        );
        assert_eq!(
            wire(StartFrame::new(16000, 24000, true, false).into()),
            r#"{"type":"start","allow_interruptions":true,"audio_in_sample_rate":16000,"audio_out_sample_rate":24000,"enable_metrics":false}"#
        );
        assert_eq!(wire(EndFrame::new().into()), r#"{"type":"end"}"#);
        assert_eq!(
            wire(CancelFrame::new(None).into()),
            r#"{"reason":null,"type":"cancel"}"#
        );
        assert_eq!(
            wire(CancelFrame::new(Some("why".into())).into()),
            r#"{"reason":"why","type":"cancel"}"#
        );
        assert_eq!(
            wire(ErrorFrame::new("boom", true).into()),
            r#"{"error":"boom","fatal":true,"type":"error"}"#
        );
        assert_eq!(
            wire(ErrorFrame::new("boom", false).into()),
            r#"{"error":"boom","fatal":false,"type":"error"}"#
        );
    }
}
