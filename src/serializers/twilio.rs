// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! Twilio Media Streams frame serializer.
//!
//! Handles the Twilio Media Streams WebSocket protocol, converting between
//! Twilio's mu-law 8kHz audio format and Pipecat's linear PCM pipeline format.
//!
//! # Twilio Media Streams Protocol
//!
//! Twilio sends JSON messages over WebSocket with the following event types:
//!
//! - `connected` - Initial connection established
//! - `start` - Stream started, contains `streamSid` and call metadata
//! - `media` - Audio payload as base64-encoded mu-law at 8kHz mono
//! - `stop` - Stream stopped
//! - `mark` - Playback position marker acknowledgment
//! - `dtmf` - DTMF digit pressed
//!
//! The serializer sends outgoing messages as:
//!
//! - `media` - Base64-encoded mu-law audio
//! - `mark` - Playback tracking markers
//! - `clear` - Clear the audio queue (for interruptions)
//!
//! # Frames
//!
//! `connected` and `start` are consumed by the serializer, which learns the
//! stream identifier from `start`. `media` becomes `InputAudioRawFrame`,
//! `dtmf` `InputDTMFFrame`, `stop` `EndFrame`, and `mark` an
//! `InputTransportMessageFrame` of type `twilio_mark`.
//!
//! # Audio Conversion
//!
//! Inbound: mu-law 8kHz -> linear PCM 16-bit -> resample to pipeline rate
//! Outbound: linear PCM at pipeline rate -> resample to 8kHz -> mu-law encode -> base64

use std::collections::HashMap;

use serde::Deserialize;
use tracing::debug;

use super::wire::{self, StreamEvent};
use crate::frames::FrameEnum;
use crate::serializers::{
    Deserialized, FrameSerializer, SerializedFrame, SerializerError, WireData,
};

/// Twilio's native audio sample rate (8kHz).
const TWILIO_SAMPLE_RATE: u32 = 8000;

/// `start` object of the start event.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct TwilioStart {
    stream_sid: String,
    #[serde(default)]
    call_sid: Option<String>,
    #[serde(default)]
    account_sid: Option<String>,
    #[serde(default)]
    custom_parameters: HashMap<String, String>,
}

/// Serializer for the Twilio Media Streams WebSocket protocol.
///
/// Converts between Twilio's mu-law 8kHz audio format and Pipecat's
/// linear PCM pipeline format. Handles all Twilio Media Streams event types.
///
/// # Example
///
/// ```
/// use pipecat::serializers::twilio::TwilioFrameSerializer;
///
/// let serializer = TwilioFrameSerializer::new(16000);
/// ```
#[derive(Debug)]
pub struct TwilioFrameSerializer {
    /// The pipeline's audio sample rate in Hz.
    pub sample_rate: u32,
    /// The Twilio stream SID. Learned from the "start" event unless it was
    /// given at construction; nothing is sent to Twilio until it is known.
    pub stream_sid: Option<String>,
    /// The Twilio call SID from the "start" event.
    pub call_sid: Option<String>,
    /// The Twilio account SID from the "start" event.
    pub account_sid: Option<String>,
    /// The `<Parameter>` values of the TwiML `<Stream>`, from the "start" event.
    pub custom_parameters: HashMap<String, String>,
}

impl TwilioFrameSerializer {
    /// Create a new Twilio serializer targeting the given pipeline sample rate.
    ///
    /// The `sample_rate` should match the pipeline's audio input sample rate
    /// (commonly 16000 or 24000 Hz). The stream SID is taken from the "start"
    /// event when it arrives.
    pub fn new(sample_rate: u32) -> Self {
        Self {
            sample_rate,
            stream_sid: None,
            call_sid: None,
            account_sid: None,
            custom_parameters: HashMap::new(),
        }
    }

    /// Create a new Twilio serializer for a stream whose SID is already known.
    pub fn with_stream_sid(sample_rate: u32, stream_sid: String) -> Self {
        Self {
            stream_sid: Some(stream_sid),
            ..Self::new(sample_rate)
        }
    }
}

impl FrameSerializer for TwilioFrameSerializer {
    fn serialize(&self, frame: &FrameEnum) -> Option<SerializedFrame> {
        wire::serialize_stream_frame(
            frame,
            "streamSid",
            self.stream_sid.as_deref(),
            |pcm, sample_rate| wire::ulaw_payload(pcm, sample_rate, TWILIO_SAMPLE_RATE),
        )
    }

    fn deserialize(&mut self, data: WireData<'_>) -> Result<Deserialized, SerializerError> {
        let sample_rate = self.sample_rate;
        wire::parse_json::<StreamEvent<'_, TwilioStart>>(data)?.into_frames(
            "twilio_mark",
            |start| {
                debug!(stream_sid = %start.stream_sid, "Twilio: stream started");
                self.stream_sid = Some(start.stream_sid);
                self.call_sid = start.call_sid;
                self.account_sid = start.account_sid;
                self.custom_parameters = start.custom_parameters;
            },
            |payload| wire::ulaw_payload_audio(payload, TWILIO_SAMPLE_RATE, sample_rate),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::frames::*;
    use crate::serializers::testing::{decode_text, text};
    use crate::utils::helpers::{decode_base64, encode_base64};

    // -----------------------------------------------------------------------
    // Resampling tests (via serialize/deserialize roundtrip)
    // -----------------------------------------------------------------------

    #[test]
    fn test_resample_same_rate_no_resampling() {
        // At 8kHz pipeline rate, no resampling occurs — exact PCM preserved through mu-law
        let serializer = TwilioFrameSerializer::with_stream_sid(8000, "MZ-test".to_string());
        let pcm_data = vec![0x00, 0x00]; // 1 sample of silence
        let frame = FrameEnum::from(OutputAudioRawFrame::new(pcm_data, 8000, 1));

        let result = serializer.serialize(&frame);
        assert!(result.is_some());

        if let Some(SerializedFrame::Text(json_str)) = result {
            let parsed: serde_json::Value = serde_json::from_str(&json_str).unwrap();
            let payload = parsed["media"]["payload"].as_str().unwrap();
            let mulaw = decode_base64(payload).unwrap();
            assert_eq!(mulaw.len(), 1); // 1 sample in, 1 mu-law byte out
        }
    }

    #[test]
    fn test_resample_upsample_8k_to_16k() {
        // Deserialize path: 8kHz mu-law -> 16kHz pipeline.
        let mut serializer = TwilioFrameSerializer::new(16000);

        // 320 mu-law silence samples at 8kHz (40ms)
        let mulaw_data = vec![0xFFu8; 320];
        let payload = encode_base64(&mulaw_data);
        let json = format!(
            r#"{{"event": "media", "media": {{"payload": "{}"}}}}"#,
            payload
        );

        let frame = decode_text(&mut serializer, &json).unwrap();
        let audio = match &frame {
            FrameEnum::InputAudioRaw(f) => f,
            _ => panic!("Expected InputAudioRawFrame"),
        };
        assert_eq!(audio.audio.sample_rate, 16000);

        // 320 samples at 8kHz -> ~640 samples at 16kHz (minus filter latency)
        let out_samples = audio.audio.audio.len() / 2;
        assert!(
            out_samples > 0 && out_samples <= 700,
            "Expected >0 and <=700 samples, got {}",
            out_samples
        );
    }

    #[test]
    fn test_resample_downsample_16k_to_8k() {
        // Serialize path: 16kHz pipeline -> 8kHz Twilio.
        let serializer = TwilioFrameSerializer::with_stream_sid(16000, "MZ-test".to_string());

        // 640 samples at 16kHz (40ms of audio)
        let samples: Vec<i16> = (0..640)
            .map(|i| ((i as f64 * 0.1).sin() * 5000.0) as i16)
            .collect();
        let pcm_bytes: Vec<u8> = samples.iter().flat_map(|s| s.to_le_bytes()).collect();

        let frame = FrameEnum::from(OutputAudioRawFrame::new(pcm_bytes, 16000, 1));
        let result = serializer.serialize(&frame).unwrap();

        if let SerializedFrame::Text(json_str) = result {
            let parsed: serde_json::Value = serde_json::from_str(&json_str).unwrap();
            let payload = parsed["media"]["payload"].as_str().unwrap();
            let mulaw = decode_base64(payload).unwrap();
            // 640 samples at 16kHz -> ~320 mu-law bytes at 8kHz (minus filter latency)
            assert!(
                (200..=330).contains(&mulaw.len()),
                "Expected ~250-320 mu-law bytes, got {}",
                mulaw.len()
            );
        }
    }

    #[test]
    fn test_resample_downsample_24k_to_8k() {
        // 24kHz is common for OpenAI TTS output (3:1 ratio).
        let serializer = TwilioFrameSerializer::with_stream_sid(24000, "MZ-test".to_string());

        // 960 samples at 24kHz (40ms of audio)
        let samples: Vec<i16> = (0..960)
            .map(|i| ((i as f64 * 0.1).sin() * 5000.0) as i16)
            .collect();
        let pcm_bytes: Vec<u8> = samples.iter().flat_map(|s| s.to_le_bytes()).collect();

        let frame = FrameEnum::from(OutputAudioRawFrame::new(pcm_bytes, 24000, 1));
        let result = serializer.serialize(&frame).unwrap();

        if let SerializedFrame::Text(json_str) = result {
            let parsed: serde_json::Value = serde_json::from_str(&json_str).unwrap();
            let payload = parsed["media"]["payload"].as_str().unwrap();
            let mulaw = decode_base64(payload).unwrap();
            // 960 samples at 24kHz -> ~320 mu-law bytes at 8kHz.
            assert!(
                (250..=330).contains(&mulaw.len()),
                "Expected ~270-320 mu-law bytes, got {}",
                mulaw.len()
            );
        }
    }

    #[test]
    fn test_resample_upsample_8k_to_24k() {
        // Deserialize path with 24kHz pipeline rate.
        let mut serializer = TwilioFrameSerializer::new(24000);

        // 320 mu-law samples at 8kHz (40ms)
        let mulaw_data = vec![0xFFu8; 320];
        let payload = encode_base64(&mulaw_data);
        let json = format!(
            r#"{{"event": "media", "media": {{"payload": "{}"}}}}"#,
            payload
        );

        let frame = decode_text(&mut serializer, &json).unwrap();
        let audio = match &frame {
            FrameEnum::InputAudioRaw(f) => f,
            _ => panic!("Expected InputAudioRawFrame"),
        };
        assert_eq!(audio.audio.sample_rate, 24000);

        // 320 samples at 8kHz -> ~960 samples at 24kHz (minus filter latency)
        let out_samples = audio.audio.audio.len() / 2;
        assert!(
            out_samples > 0 && out_samples <= 1000,
            "Expected >0 and <=1000 samples, got {}",
            out_samples
        );
    }

    #[test]
    fn test_resample_empty_input_serialize() {
        // Empty audio frame returns None (nothing to resample)
        let serializer = TwilioFrameSerializer::with_stream_sid(16000, "MZ-test".to_string());
        let frame = FrameEnum::from(OutputAudioRawFrame::new(vec![], 16000, 1));

        let result = serializer.serialize(&frame);
        assert!(result.is_none());
    }

    // -----------------------------------------------------------------------
    // Deserialize tests: Twilio incoming messages
    // -----------------------------------------------------------------------

    #[test]
    fn test_deserialize_connected_event() {
        let mut serializer = TwilioFrameSerializer::new(16000);
        let json = r#"{"event": "connected", "protocol": "Call", "version": "1.0.0"}"#;

        // The connection announcement is handshake only.
        assert!(decode_text(&mut serializer, json).is_none());
    }

    #[test]
    fn test_deserialize_start_event() {
        let mut serializer = TwilioFrameSerializer::new(16000);
        let json = r#"{
            "event": "start",
            "start": {
                "streamSid": "MZ18ad3ab5a668481ce02b83e7395059f0",
                "callSid": "CA1234567890",
                "accountSid": "AC1234567890",
                "tracks": ["inbound"],
                "mediaFormat": {
                    "encoding": "audio/x-mulaw",
                    "sampleRate": 8000,
                    "channels": 1
                },
                "customParameters": {"caller": "+15550100"}
            }
        }"#;

        // The start event is consumed: its metadata is kept by the serializer.
        assert!(decode_text(&mut serializer, json).is_none());
        assert_eq!(
            serializer.stream_sid.as_deref(),
            Some("MZ18ad3ab5a668481ce02b83e7395059f0")
        );
        assert_eq!(serializer.call_sid.as_deref(), Some("CA1234567890"));
        assert_eq!(serializer.account_sid.as_deref(), Some("AC1234567890"));
        assert_eq!(serializer.custom_parameters["caller"], "+15550100");
    }

    #[test]
    fn test_deserialize_start_event_missing_payload() {
        let mut serializer = TwilioFrameSerializer::new(16000);
        let json = r#"{"event": "start"}"#;

        assert!(matches!(
            serializer.deserialize(WireData::Text(json)),
            Err(SerializerError::Json(_))
        ));
        assert!(serializer.stream_sid.is_none());
    }

    #[test]
    fn test_deserialize_media_event() {
        let mut serializer = TwilioFrameSerializer::new(16000);

        // Twilio sends 20ms frames: 160 samples at 8kHz.
        let mulaw_silence = vec![0xFFu8; 160];
        let payload = encode_base64(&mulaw_silence);

        let json = format!(
            r#"{{
                "event": "media",
                "media": {{
                    "payload": "{}",
                    "track": "inbound",
                    "chunk": "1",
                    "timestamp": "0"
                }},
                "streamSid": "MZ123"
            }}"#,
            payload
        );

        let frame = decode_text(&mut serializer, &json);
        assert!(frame.is_some());

        let frame = frame.unwrap();
        let audio = match &frame {
            FrameEnum::InputAudioRaw(f) => f,
            _ => panic!("Expected InputAudioRawFrame"),
        };
        assert_eq!(audio.audio.sample_rate, 16000); // Resampled to pipeline rate
        assert_eq!(audio.audio.num_channels, 1);
        // 160 samples at 8kHz → ~320 samples at 16kHz (minus filter latency)
        assert!(!audio.audio.audio.is_empty());
    }

    #[test]
    fn test_deserialize_media_event_same_rate() {
        let mut serializer = TwilioFrameSerializer::new(8000);

        let mulaw_data = vec![0xFFu8; 5];
        let payload = encode_base64(&mulaw_data);

        let json = format!(
            r#"{{
                "event": "media",
                "media": {{
                    "payload": "{}"
                }}
            }}"#,
            payload
        );

        let frame = decode_text(&mut serializer, &json);
        assert!(frame.is_some());

        let frame = frame.unwrap();
        let audio = match &frame {
            FrameEnum::InputAudioRaw(f) => f,
            _ => panic!("Expected InputAudioRawFrame"),
        };
        assert_eq!(audio.audio.sample_rate, 8000); // No resampling needed
        assert_eq!(audio.audio.num_channels, 1);
        // 5 mu-law bytes -> 5 PCM samples -> 10 bytes
        assert_eq!(audio.audio.audio.len(), 10);
    }

    #[test]
    fn test_deserialize_media_event_invalid_base64() {
        let mut serializer = TwilioFrameSerializer::new(16000);
        let json = r#"{
            "event": "media",
            "media": {
                "payload": "not-valid-base64!!!"
            }
        }"#;

        assert!(matches!(
            serializer.deserialize(WireData::Text(json)),
            Err(SerializerError::Base64)
        ));
    }

    #[test]
    fn test_deserialize_stop_event() {
        let mut serializer = TwilioFrameSerializer::new(16000);
        let json = r#"{"event": "stop", "streamSid": "MZ123"}"#;

        // The end of the stream ends the session.
        assert!(matches!(
            decode_text(&mut serializer, json),
            Some(FrameEnum::End(_))
        ));
    }

    #[test]
    fn test_deserialize_mark_event() {
        let mut serializer = TwilioFrameSerializer::new(16000);
        let json = r#"{
            "event": "mark",
            "mark": {
                "name": "my-mark-1"
            },
            "streamSid": "MZ123"
        }"#;

        let frame = decode_text(&mut serializer, json);
        assert!(frame.is_some());

        let frame = frame.unwrap();
        let msg = match &frame {
            FrameEnum::InputTransportMessage(f) => f,
            _ => panic!("Expected InputTransportMessageFrame"),
        };
        assert_eq!(msg.message["type"], "twilio_mark");
        assert_eq!(msg.message["name"], "my-mark-1");
    }

    #[test]
    fn test_deserialize_mark_event_missing_payload() {
        let mut serializer = TwilioFrameSerializer::new(16000);
        let json = r#"{"event": "mark"}"#;

        assert!(matches!(
            serializer.deserialize(WireData::Text(json)),
            Err(SerializerError::Json(_))
        ));
    }

    #[test]
    fn test_deserialize_dtmf_event() {
        let mut serializer = TwilioFrameSerializer::new(16000);
        let json = r#"{
            "event": "dtmf",
            "dtmf": {
                "digit": "5"
            },
            "streamSid": "MZ123"
        }"#;

        // A digit pressed by the caller is input to the pipeline.
        let frame = decode_text(&mut serializer, json).unwrap();
        let dtmf = match &frame {
            FrameEnum::InputDTMF(f) => f,
            other => panic!("Expected InputDTMFFrame, got {}", other.name()),
        };
        assert_eq!(dtmf.button, KeypadEntry::Five);
    }

    #[test]
    fn test_deserialize_dtmf_star() {
        let mut serializer = TwilioFrameSerializer::new(16000);
        let json = r#"{
            "event": "dtmf",
            "dtmf": {
                "digit": "*"
            }
        }"#;

        let frame = decode_text(&mut serializer, json).unwrap();
        let dtmf = match &frame {
            FrameEnum::InputDTMF(f) => f,
            other => panic!("Expected InputDTMFFrame, got {}", other.name()),
        };
        assert_eq!(dtmf.button, KeypadEntry::Star);
    }

    #[test]
    fn test_deserialize_dtmf_pound() {
        let mut serializer = TwilioFrameSerializer::new(16000);
        let json = r##"{
            "event": "dtmf",
            "dtmf": {
                "digit": "#"
            }
        }"##;

        let frame = decode_text(&mut serializer, json).unwrap();
        let dtmf = match &frame {
            FrameEnum::InputDTMF(f) => f,
            other => panic!("Expected InputDTMFFrame, got {}", other.name()),
        };
        assert_eq!(dtmf.button, KeypadEntry::Pound);
    }

    #[test]
    fn test_deserialize_dtmf_unknown_digit() {
        let mut serializer = TwilioFrameSerializer::new(16000);
        let json = r#"{
            "event": "dtmf",
            "dtmf": {
                "digit": "A"
            }
        }"#;

        assert!(matches!(
            serializer.deserialize(WireData::Text(json)),
            Err(SerializerError::Dtmf(_))
        ));
    }

    #[test]
    fn test_deserialize_dtmf_missing_payload() {
        let mut serializer = TwilioFrameSerializer::new(16000);
        let json = r#"{"event": "dtmf"}"#;

        assert!(matches!(
            serializer.deserialize(WireData::Text(json)),
            Err(SerializerError::Json(_))
        ));
    }

    #[test]
    fn test_deserialize_unknown_event() {
        let mut serializer = TwilioFrameSerializer::new(16000);
        let json = r#"{"event": "unknown_event"}"#;

        let frame = decode_text(&mut serializer, json);
        assert!(frame.is_none());
    }

    #[test]
    fn test_deserialize_invalid_json() {
        let mut serializer = TwilioFrameSerializer::new(16000);
        assert!(matches!(
            serializer.deserialize(WireData::Text("not json at all")),
            Err(SerializerError::Json(_))
        ));
    }

    #[test]
    fn test_deserialize_invalid_utf8() {
        let mut serializer = TwilioFrameSerializer::new(16000);
        assert!(matches!(
            serializer.deserialize(WireData::Binary(&[0xFF, 0xFE, 0xFD])),
            Err(SerializerError::Utf8(_))
        ));
    }

    // -----------------------------------------------------------------------
    // Serialize tests: outgoing Twilio messages
    // -----------------------------------------------------------------------

    #[test]
    fn test_serialize_output_audio_frame() {
        let serializer = TwilioFrameSerializer::with_stream_sid(16000, "MZ123".to_string());

        let samples: Vec<i16> = (0..320)
            .map(|i| ((i as f64 * 0.1).sin() * 5000.0) as i16)
            .collect();
        let pcm_data: Vec<u8> = samples.iter().flat_map(|s| s.to_le_bytes()).collect();
        let frame = FrameEnum::from(OutputAudioRawFrame::new(pcm_data, 16000, 1));

        let result = serializer.serialize(&frame);
        assert!(result.is_some());

        if let Some(SerializedFrame::Text(json_str)) = result {
            let parsed: serde_json::Value = serde_json::from_str(&json_str).unwrap();
            assert_eq!(parsed["event"], "media");
            assert_eq!(parsed["streamSid"], "MZ123");
            assert!(parsed["media"]["payload"].is_string());
            // The payload should be valid base64
            let payload = parsed["media"]["payload"].as_str().unwrap();
            assert!(decode_base64(payload).is_some());
        } else {
            panic!("Expected Text serialized frame");
        }
    }

    #[test]
    fn test_serialize_output_audio_at_8k() {
        // Audio already at 8kHz should not be resampled
        let serializer = TwilioFrameSerializer::with_stream_sid(8000, "MZ123".to_string());

        let pcm_data = vec![0x00, 0x00]; // 1 sample of silence
        let frame = FrameEnum::from(OutputAudioRawFrame::new(pcm_data, 8000, 1));

        let result = serializer.serialize(&frame);
        assert!(result.is_some());

        if let Some(SerializedFrame::Text(json_str)) = result {
            let parsed: serde_json::Value = serde_json::from_str(&json_str).unwrap();
            assert_eq!(parsed["event"], "media");

            // Decode the payload and verify it's 1 mu-law byte
            let payload = parsed["media"]["payload"].as_str().unwrap();
            let mulaw = decode_base64(payload).unwrap();
            assert_eq!(mulaw.len(), 1);
        }
    }

    #[test]
    fn test_serialize_interruption_frame() {
        let serializer = TwilioFrameSerializer::with_stream_sid(16000, "MZ456".to_string());
        let frame = FrameEnum::from(InterruptionFrame::new());

        let result = serializer.serialize(&frame);
        assert!(result.is_some());

        if let Some(SerializedFrame::Text(json_str)) = result {
            let parsed: serde_json::Value = serde_json::from_str(&json_str).unwrap();
            assert_eq!(parsed["event"], "clear");
            assert_eq!(parsed["streamSid"], "MZ456");
        } else {
            panic!("Expected Text serialized frame");
        }
    }

    #[test]
    fn test_serialize_tts_stopped_frame() {
        let serializer = TwilioFrameSerializer::with_stream_sid(16000, "MZ789".to_string());
        let frame = FrameEnum::from(TTSStoppedFrame::new(Some("ctx-42".to_string())));

        let result = serializer.serialize(&frame);
        assert!(result.is_some());

        if let Some(SerializedFrame::Text(json_str)) = result {
            let parsed: serde_json::Value = serde_json::from_str(&json_str).unwrap();
            assert_eq!(parsed["event"], "mark");
            assert_eq!(parsed["streamSid"], "MZ789");
            assert_eq!(parsed["mark"]["name"], "ctx-42");
        } else {
            panic!("Expected Text serialized frame");
        }
    }

    #[test]
    fn test_serialize_tts_stopped_frame_no_context() {
        let serializer = TwilioFrameSerializer::with_stream_sid(16000, "MZ789".to_string());
        let frame = FrameEnum::from(TTSStoppedFrame::new(None));

        let result = serializer.serialize(&frame);
        assert!(result.is_some());

        if let Some(SerializedFrame::Text(json_str)) = result {
            let parsed: serde_json::Value = serde_json::from_str(&json_str).unwrap();
            assert_eq!(parsed["mark"]["name"], "tts_stopped");
        }
    }

    #[test]
    fn test_serialize_unsupported_frame() {
        let serializer = TwilioFrameSerializer::new(16000);
        let frame = FrameEnum::from(TextFrame::new("hello".to_string()));

        let result = serializer.serialize(&frame);
        assert!(result.is_none());
    }

    #[test]
    fn test_serialize_with_empty_stream_sid() {
        // Twilio addresses every message by stream SID, so nothing can be
        // sent until the start event has announced it.
        let mut serializer = TwilioFrameSerializer::new(8000);
        let clear = FrameEnum::from(InterruptionFrame::new());
        let audio = FrameEnum::from(OutputAudioRawFrame::new(vec![0; 320], 8000, 1));
        assert!(serializer.serialize(&clear).is_none());
        assert!(serializer.serialize(&audio).is_none());

        let start = r#"{"event": "start", "start": {"streamSid": "MZ-learned"}}"#;
        assert!(decode_text(&mut serializer, start).is_none());

        assert_eq!(
            text(serializer.serialize(&clear)),
            r#"{"event":"clear","streamSid":"MZ-learned"}"#
        );
        let media: serde_json::Value =
            serde_json::from_str(&text(serializer.serialize(&audio))).unwrap();
        assert_eq!(media["streamSid"], "MZ-learned");
    }

    // -----------------------------------------------------------------------
    // End-to-end audio roundtrip tests
    // -----------------------------------------------------------------------

    #[test]
    fn test_audio_roundtrip_through_twilio() {
        // Simulate: output audio -> serialize -> (wire) -> deserialize -> input audio.
        let mut serializer = TwilioFrameSerializer::with_stream_sid(16000, "MZ-test".to_string());

        // 1600 samples at 16kHz = 100ms of audio
        let samples: Vec<i16> = (0..1600)
            .map(|i| ((i as f64 * 0.1).sin() * 10000.0) as i16)
            .collect();
        let pcm_bytes: Vec<u8> = samples.iter().flat_map(|s| s.to_le_bytes()).collect();

        // Serialize (output audio -> Twilio media JSON)
        let out_frame = FrameEnum::from(OutputAudioRawFrame::new(pcm_bytes.clone(), 16000, 1));
        let serialized = serializer.serialize(&out_frame).unwrap();

        // Extract the media JSON and re-wrap as incoming
        if let SerializedFrame::Text(json_str) = &serialized {
            let parsed: serde_json::Value = serde_json::from_str(json_str).unwrap();
            let incoming_json = serde_json::json!({
                "event": "media",
                "media": {
                    "payload": parsed["media"]["payload"],
                },
                "streamSid": "MZ-test",
            });
            let incoming_str = serde_json::to_string(&incoming_json).unwrap();

            // Deserialize (Twilio media JSON -> input audio)
            let in_frame = decode_text(&mut serializer, &incoming_str).unwrap();
            let audio = match &in_frame {
                FrameEnum::InputAudioRaw(f) => f,
                _ => panic!("Expected InputAudioRawFrame"),
            };

            assert_eq!(audio.audio.sample_rate, 16000);
            assert_eq!(audio.audio.num_channels, 1);
            // The number of output samples should be in the right ballpark.
            let out_samples = pcm_bytes.len() / 2;
            let in_samples = audio.audio.audio.len() / 2;
            let ratio = in_samples as f64 / out_samples as f64;
            assert!(
                ratio > 0.5 && ratio < 1.2,
                "Sample count ratio {} out of expected range (original={}, roundtrip={})",
                ratio,
                out_samples,
                in_samples
            );
        }
    }

    #[test]
    fn test_audio_roundtrip_8khz_no_resample() {
        // When pipeline rate matches Twilio rate, no resampling should occur
        let mut serializer = TwilioFrameSerializer::with_stream_sid(8000, "MZ-8k".to_string());

        let samples: Vec<i16> = vec![0, 500, 1000, -500, -1000];
        let pcm_bytes: Vec<u8> = samples.iter().flat_map(|s| s.to_le_bytes()).collect();

        let out_frame = FrameEnum::from(OutputAudioRawFrame::new(pcm_bytes.clone(), 8000, 1));
        let serialized = serializer.serialize(&out_frame).unwrap();

        if let SerializedFrame::Text(json_str) = &serialized {
            let parsed: serde_json::Value = serde_json::from_str(json_str).unwrap();
            let incoming_json = serde_json::json!({
                "event": "media",
                "media": {
                    "payload": parsed["media"]["payload"],
                },
            });
            let incoming_str = serde_json::to_string(&incoming_json).unwrap();

            let in_frame = decode_text(&mut serializer, &incoming_str).unwrap();
            let audio = match &in_frame {
                FrameEnum::InputAudioRaw(f) => f,
                _ => panic!("Expected InputAudioRawFrame"),
            };

            // No resampling, so exact same number of samples
            assert_eq!(audio.audio.audio.len(), pcm_bytes.len());
            assert_eq!(audio.audio.sample_rate, 8000);

            // Verify samples are close (mu-law quantization only)
            for (i, original) in samples.iter().enumerate() {
                let decoded =
                    i16::from_le_bytes([audio.audio.audio[i * 2], audio.audio.audio[i * 2 + 1]]);
                let error = (decoded - original).abs();
                assert!(
                    error < 200,
                    "Sample {}: original={}, decoded={}, error={}",
                    i,
                    original,
                    decoded,
                    error
                );
            }
        }
    }

    // -----------------------------------------------------------------------
    // Constructor tests
    // -----------------------------------------------------------------------

    #[test]
    fn test_new_serializer() {
        let s = TwilioFrameSerializer::new(16000);
        assert_eq!(s.sample_rate, 16000);
        assert!(s.stream_sid.is_none());
        assert!(s.call_sid.is_none());
        assert!(s.account_sid.is_none());
    }

    #[test]
    fn test_with_stream_sid() {
        let s = TwilioFrameSerializer::with_stream_sid(24000, "MZ-abc".to_string());
        assert_eq!(s.sample_rate, 24000);
        assert_eq!(s.stream_sid, Some("MZ-abc".to_string()));
    }

    // -----------------------------------------------------------------------
    // Mu-law known value tests (reference values from the standard)
    // -----------------------------------------------------------------------

    #[test]
    fn dtmf_digits_decode_through_the_wire_path() {
        let mut serializer = TwilioFrameSerializer::new(8000);
        let event = |digit: &str| format!(r#"{{"event":"dtmf","dtmf":{{"digit":"{digit}"}}}}"#);
        let keys = [
            ("0", KeypadEntry::Zero),
            ("1", KeypadEntry::One),
            ("2", KeypadEntry::Two),
            ("3", KeypadEntry::Three),
            ("4", KeypadEntry::Four),
            ("5", KeypadEntry::Five),
            ("6", KeypadEntry::Six),
            ("7", KeypadEntry::Seven),
            ("8", KeypadEntry::Eight),
            ("9", KeypadEntry::Nine),
            ("#", KeypadEntry::Pound),
            ("*", KeypadEntry::Star),
        ];
        for (digit, key) in keys {
            match decode_text(&mut serializer, &event(digit)) {
                Some(FrameEnum::InputDTMF(frame)) => assert_eq!(frame.button, key),
                other => panic!("digit {digit}: {other:?}"),
            }
        }
        for invalid in ["A", "", "10"] {
            assert!(matches!(
                serializer.deserialize(WireData::Text(&event(invalid))),
                Err(SerializerError::Dtmf(_))
            ));
        }
    }

    #[test]
    fn outbound_messages_are_wire_exact() {
        let serializer = TwilioFrameSerializer::with_stream_sid(8000, "MZ1".to_string());
        // 0, 1000, -1000 and full-scale samples as G.711 mu-law.
        let pcm: Vec<u8> = [0i16, 1000, -1000, i16::MAX, i16::MIN]
            .iter()
            .flat_map(|s| s.to_le_bytes())
            .collect();
        assert_eq!(
            text(serializer.serialize(&OutputAudioRawFrame::new(pcm, 8000, 1).into())),
            r#"{"event":"media","streamSid":"MZ1","media":{"payload":"/85OgAA="}}"#
        );
        assert_eq!(
            text(serializer.serialize(&InterruptionFrame::new().into())),
            r#"{"event":"clear","streamSid":"MZ1"}"#
        );
        assert_eq!(
            text(serializer.serialize(&TTSStoppedFrame::new(None).into())),
            r#"{"event":"mark","streamSid":"MZ1","mark":{"name":"tts_stopped"}}"#
        );
    }

    #[test]
    fn audio_with_degenerate_format_is_dropped_not_fatal() {
        let serializer = TwilioFrameSerializer::with_stream_sid(16000, "MZ1".to_string());
        // A zero sample rate and a lone trailing byte carry no whole sample.
        for (pcm, rate) in [(vec![1u8, 2, 3, 4], 0), (vec![7u8], 16000), (vec![], 16000)] {
            let frame = FrameEnum::from(OutputAudioRawFrame::new(pcm, rate, 1));
            assert!(serializer.serialize(&frame).is_none());
        }
        // An odd trailing byte is ignored; the whole samples before it are sent.
        let frame = FrameEnum::from(OutputAudioRawFrame::new(vec![0, 0, 0, 0, 9], 8000, 1));
        let media: serde_json::Value =
            serde_json::from_str(&text(serializer.serialize(&frame))).unwrap();
        assert_eq!(media["media"]["payload"], encode_base64(&[0xFF, 0xFF]));
    }
}
