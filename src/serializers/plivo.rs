// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! Plivo Audio Streaming WebSocket protocol serializer.
//!
//! Converts between Pipecat pipeline frames and Plivo's JSON-over-WebSocket
//! audio streaming format.  Plivo sends/receives G.711 mu-law (PCMU) audio at
//! 8 kHz mono.  This serializer transparently converts between that telephony
//! encoding and 16-bit linear PCM at the pipeline's sample rate.
//!
//! # Wire format (Plivo -> Pipecat)
//!
//! ```json
//! { "event": "start",  "start": { "streamId": "...", ... }, ... }
//! { "event": "media",  "media": { "payload": "<base64 mu-law>" }, ... }
//! { "event": "stop",   ... }
//! ```
//!
//! # Wire format (Pipecat -> Plivo)
//!
//! ```json
//! { "event": "playAudio", "media": { "contentType": "audio/x-mulaw", "payload": "<base64>", "sampleRate": 8000 }, "streamId": "..." }
//! { "event": "clearAudio", "streamId": "..." }
//! ```
//!
//! # Frames
//!
//! `start` is consumed by the serializer, which learns the stream identifier
//! from it. `media` becomes `InputAudioRawFrame` and `stop` `EndFrame`.

use serde::{Deserialize, Serialize};
use tracing::debug;

use super::wire::{self, MediaIn};
use crate::frames::{EndFrame, FrameEnum};
use crate::serializers::{
    Deserialized, FrameSerializer, SerializedFrame, SerializerError, WireData,
};

/// A message Plivo sends on an audio stream.
#[derive(Deserialize)]
#[serde(tag = "event", rename_all = "lowercase")]
enum PlivoEvent<'a> {
    Start {
        start: PlivoStart,
    },
    Media {
        #[serde(borrow)]
        media: MediaIn<'a>,
    },
    Stop,
    #[serde(other)]
    Unknown,
}

/// `start` object of the start event.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct PlivoStart {
    stream_id: String,
}

/// A message sent to Plivo.
#[derive(Serialize)]
#[serde(tag = "event", rename_all = "camelCase")]
enum PlivoMessage<'a> {
    #[serde(rename_all = "camelCase")]
    PlayAudio {
        media: PlivoMediaOut<'a>,
        stream_id: &'a str,
    },
    #[serde(rename_all = "camelCase")]
    ClearAudio { stream_id: &'a str },
}

/// `media` object of a `playAudio` message.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct PlivoMediaOut<'a> {
    content_type: &'static str,
    payload: &'a str,
    sample_rate: u32,
}

/// Serializer for the Plivo Audio Streaming WebSocket protocol.
///
/// Converts between Pipecat pipeline frames and Plivo's JSON messages.
/// Audio is transmitted as base64-encoded G.711 mu-law at 8 kHz mono.
///
/// # Example
///
/// ```
/// use pipecat::serializers::plivo::PlivoFrameSerializer;
///
/// let serializer = PlivoFrameSerializer::new("stream-123");
/// assert_eq!(serializer.stream_id(), Some("stream-123"));
/// ```
#[derive(Debug)]
pub struct PlivoFrameSerializer {
    /// The Plivo stream identifier, included in outbound messages. Nothing
    /// is sent to Plivo until it is known.
    stream_id: Option<String>,
    /// Sample rate used by Plivo (always 8000 Hz).
    plivo_sample_rate: u32,
    /// Pipeline sample rate for PCM audio.
    pipeline_sample_rate: u32,
}

impl PlivoFrameSerializer {
    /// Create a new Plivo serializer with the given stream ID.
    ///
    /// Uses Plivo's default 8 kHz mu-law rate and a 16 kHz pipeline rate.
    pub fn new(stream_id: impl Into<String>) -> Self {
        Self {
            stream_id: Some(stream_id.into()),
            ..Self::awaiting_start()
        }
    }

    /// Create a serializer for a stream whose identifier arrives in the
    /// "start" event.
    pub fn awaiting_start() -> Self {
        Self {
            stream_id: None,
            plivo_sample_rate: 8000,
            pipeline_sample_rate: 16000,
        }
    }

    /// Override the pipeline sample rate (default 16000 Hz).
    pub fn with_pipeline_sample_rate(mut self, rate: u32) -> Self {
        self.pipeline_sample_rate = rate;
        self
    }

    /// Override the Plivo-side sample rate (default 8000 Hz).
    ///
    /// Only change this if Plivo starts supporting a different telephony rate.
    pub fn with_plivo_sample_rate(mut self, rate: u32) -> Self {
        self.plivo_sample_rate = rate;
        self
    }

    /// The stream identifier, given at construction or learned from the
    /// "start" event.
    pub fn stream_id(&self) -> Option<&str> {
        self.stream_id.as_deref()
    }
}

impl FrameSerializer for PlivoFrameSerializer {
    fn serialize(&self, frame: &FrameEnum) -> Option<SerializedFrame> {
        let stream_id = self.stream_id.as_deref()?;
        match frame {
            FrameEnum::Interruption(_) => wire::json_text(&PlivoMessage::ClearAudio { stream_id }),
            FrameEnum::OutputAudioRaw(audio) => {
                let payload = wire::ulaw_payload(
                    &audio.audio.audio,
                    audio.audio.sample_rate,
                    self.plivo_sample_rate,
                )?;
                wire::json_text(&PlivoMessage::PlayAudio {
                    media: PlivoMediaOut {
                        content_type: "audio/x-mulaw",
                        payload: &payload,
                        sample_rate: self.plivo_sample_rate,
                    },
                    stream_id,
                })
            }
            _ => None,
        }
    }

    fn deserialize(&mut self, data: WireData<'_>) -> Result<Deserialized, SerializerError> {
        match wire::parse_json(data)? {
            PlivoEvent::Start { start } => {
                debug!(stream_id = %start.stream_id, "Plivo: stream started");
                self.stream_id = Some(start.stream_id);
                Ok(Deserialized::default())
            }
            PlivoEvent::Media { media } => wire::ulaw_payload_audio(
                &media.payload,
                self.plivo_sample_rate,
                self.pipeline_sample_rate,
            ),
            PlivoEvent::Stop => Ok(Deserialized::frame(EndFrame::new())),
            PlivoEvent::Unknown => Ok(Deserialized::default()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::audio::codec::linear_to_ulaw;
    use crate::frames::*;
    use crate::serializers::testing::{decode_text, text};
    use crate::utils::helpers::{decode_base64, encode_base64};

    // -----------------------------------------------------------------------
    // Serializer: deserialization tests
    // -----------------------------------------------------------------------

    fn make_serializer() -> PlivoFrameSerializer {
        PlivoFrameSerializer::new("test-stream-id")
    }

    #[test]
    fn test_deserialize_start_event() {
        let mut serializer = PlivoFrameSerializer::awaiting_start();
        assert_eq!(serializer.stream_id(), None);
        let json = r#"{"event":"start","start":{"callId":"c1","streamId":"stream-42","tracks":["inbound"]},"sequenceNumber":0}"#;

        // The start event is consumed: the serializer learns the stream from it.
        assert!(decode_text(&mut serializer, json).is_none());
        assert_eq!(serializer.stream_id(), Some("stream-42"));
    }

    #[test]
    fn test_deserialize_stop_event() {
        let mut serializer = make_serializer();
        let json = r#"{"event":"stop","streamId":"test-stream-id"}"#;
        let frame = decode_text(&mut serializer, json).unwrap();
        assert!(matches!(&frame, FrameEnum::End(_)));
    }

    #[test]
    fn test_deserialize_media_event() {
        let mut serializer = make_serializer();

        // Create a small mu-law payload (silence = 0xFF in mu-law)
        let ulaw_silence = vec![0xFFu8; 160]; // 20ms at 8kHz
        let payload_b64 = encode_base64(&ulaw_silence);

        let json = serde_json::json!({
            "event": "media",
            "media": {
                "payload": payload_b64,
            }
        });
        let data = serde_json::to_string(&json).unwrap();

        let frame = decode_text(&mut serializer, &data).unwrap();
        let audio = match &frame {
            FrameEnum::InputAudioRaw(inner) => inner,
            other => panic!("expected InputAudioRawFrame, got {other}"),
        };

        // Pipeline rate is 16kHz, Plivo sends at 8kHz, so 160 samples become ~320 samples.
        // Each sample is 2 bytes, so ~640 bytes.
        assert_eq!(audio.audio.sample_rate, 16000);
        assert_eq!(audio.audio.num_channels, 1);
        assert_eq!(audio.audio.audio.len(), 320 * 2); // 320 samples * 2 bytes
    }

    #[test]
    fn test_deserialize_media_event_with_real_audio() {
        let mut serializer = make_serializer();

        // Encode a known PCM signal to mu-law, then base64
        let pcm_samples: Vec<i16> = (0..80).map(|i| (i * 400) as i16).collect();
        let ulaw_bytes: Vec<u8> = pcm_samples.iter().map(|&s| linear_to_ulaw(s)).collect();
        let payload_b64 = encode_base64(&ulaw_bytes);

        let json = serde_json::json!({
            "event": "media",
            "media": { "payload": payload_b64 },
        });
        let data = serde_json::to_string(&json).unwrap();

        let frame = decode_text(&mut serializer, &data).unwrap();
        let audio = match &frame {
            FrameEnum::InputAudioRaw(inner) => inner,
            other => panic!("expected InputAudioRawFrame, got {other}"),
        };

        // 80 samples at 8kHz -> 160 samples at 16kHz -> 320 bytes
        assert_eq!(audio.audio.sample_rate, 16000);
        assert_eq!(audio.audio.audio.len(), 160 * 2);
    }

    #[test]
    fn test_deserialize_media_empty_payload() {
        let mut serializer = make_serializer();
        let json = r#"{"event":"media","media":{"payload":""}}"#;
        assert!(decode_text(&mut serializer, json).is_none());
    }

    #[test]
    fn test_deserialize_media_missing_payload() {
        let mut serializer = make_serializer();
        let json = r#"{"event":"media","media":{}}"#;
        assert!(matches!(
            serializer.deserialize(WireData::Text(json)),
            Err(SerializerError::Json(_))
        ));
    }

    #[test]
    fn test_deserialize_media_missing_media() {
        let mut serializer = make_serializer();
        let json = r#"{"event":"media"}"#;
        assert!(matches!(
            serializer.deserialize(WireData::Text(json)),
            Err(SerializerError::Json(_))
        ));
    }

    #[test]
    fn test_deserialize_unknown_event() {
        let mut serializer = make_serializer();
        let json = r#"{"event":"unknown","streamId":"test"}"#;
        assert!(decode_text(&mut serializer, json).is_none());
    }

    #[test]
    fn test_deserialize_invalid_json() {
        let mut serializer = make_serializer();
        assert!(matches!(
            serializer.deserialize(WireData::Text("not json at all")),
            Err(SerializerError::Json(_))
        ));
    }

    #[test]
    fn test_deserialize_invalid_base64() {
        let mut serializer = make_serializer();
        let json = r#"{"event":"media","media":{"payload":"!!!not-base64!!!"}}"#;
        assert!(matches!(
            serializer.deserialize(WireData::Text(json)),
            Err(SerializerError::Base64)
        ));
    }

    // -----------------------------------------------------------------------
    // Serializer: serialization tests
    // -----------------------------------------------------------------------

    #[test]
    fn test_serialize_interruption_frame() {
        let serializer = make_serializer();
        let frame = FrameEnum::from(InterruptionFrame::new());

        let result = serializer.serialize(&frame).unwrap();
        let text = match result {
            SerializedFrame::Text(t) => t,
            SerializedFrame::Binary(_) => panic!("expected text"),
        };

        let parsed: serde_json::Value = serde_json::from_str(&text).unwrap();
        assert_eq!(parsed["event"], "clearAudio");
        assert_eq!(parsed["streamId"], "test-stream-id");
    }

    #[test]
    fn test_serialize_output_audio_frame() {
        let serializer = make_serializer();

        // Create PCM audio at pipeline rate (16kHz): 320 samples = 20ms
        let pcm_samples: Vec<i16> = (0..320).map(|i| ((i % 100) * 100) as i16).collect();
        let mut pcm_bytes = Vec::with_capacity(320 * 2);
        for s in &pcm_samples {
            pcm_bytes.extend_from_slice(&s.to_le_bytes());
        }

        let frame = FrameEnum::from(OutputAudioRawFrame::new(pcm_bytes, 16000, 1));
        let result = serializer.serialize(&frame).unwrap();
        let text = match result {
            SerializedFrame::Text(t) => t,
            SerializedFrame::Binary(_) => panic!("expected text"),
        };

        let parsed: serde_json::Value = serde_json::from_str(&text).unwrap();
        assert_eq!(parsed["event"], "playAudio");
        assert_eq!(parsed["streamId"], "test-stream-id");
        assert_eq!(parsed["media"]["contentType"], "audio/x-mulaw");
        assert_eq!(parsed["media"]["sampleRate"], 8000);

        // The payload should be valid base64.
        let payload = parsed["media"]["payload"].as_str().unwrap();
        let decoded = decode_base64(payload).unwrap();

        // 320 samples at 16kHz -> 160 samples at 8kHz -> 160 mu-law bytes
        assert_eq!(decoded.len(), 160);
    }

    #[test]
    fn test_serialize_end_frame_returns_none() {
        let serializer = make_serializer();
        let frame = FrameEnum::from(EndFrame::new());
        assert!(serializer.serialize(&frame).is_none());
    }

    #[test]
    fn test_serialize_cancel_frame_returns_none() {
        let serializer = make_serializer();
        let frame = FrameEnum::from(CancelFrame::new(None));
        assert!(serializer.serialize(&frame).is_none());
    }

    #[test]
    fn test_serialize_unsupported_frame_returns_none() {
        let serializer = make_serializer();
        let frame = FrameEnum::from(TextFrame::new("hello".to_string()));
        assert!(serializer.serialize(&frame).is_none());
    }

    // -----------------------------------------------------------------------
    // Round-trip tests (serialize -> deserialize audio)
    // -----------------------------------------------------------------------

    #[test]
    fn test_audio_roundtrip_preserves_signal() {
        let mut serializer = make_serializer();

        // Generate a simple ramp signal at pipeline rate.
        let original_samples: Vec<i16> = (0..320).map(|i| ((i * 100) % 20000) as i16).collect();
        let mut pcm_bytes = Vec::with_capacity(original_samples.len() * 2);
        for s in &original_samples {
            pcm_bytes.extend_from_slice(&s.to_le_bytes());
        }

        // Serialize (pipeline PCM -> Plivo mu-law JSON)
        let frame = FrameEnum::from(OutputAudioRawFrame::new(pcm_bytes, 16000, 1));
        let serialized = serializer.serialize(&frame).unwrap();
        let text = match serialized {
            SerializedFrame::Text(t) => t,
            SerializedFrame::Binary(_) => panic!("expected text"),
        };

        // Deserialize (Plivo mu-law JSON -> pipeline PCM)
        // Wrap the serialized playAudio as a media event for deserialization.
        let parsed: serde_json::Value = serde_json::from_str(&text).unwrap();
        let media_msg = serde_json::json!({
            "event": "media",
            "media": {
                "payload": parsed["media"]["payload"],
            }
        });
        let media_str = serde_json::to_string(&media_msg).unwrap();
        let result = decode_text(&mut serializer, &media_str).unwrap();
        let audio = match &result {
            FrameEnum::InputAudioRaw(inner) => inner,
            other => panic!("expected InputAudioRawFrame, got {other}"),
        };

        // Should be at pipeline rate and non-empty.
        assert_eq!(audio.audio.sample_rate, 16000);
        assert!(!audio.audio.audio.is_empty());
        // The roundtrip goes 16k->8k->16k with mu-law lossy compression,
        // so the length should be the same (within rounding).
        assert_eq!(audio.audio.audio.len(), original_samples.len() * 2);
    }

    // -----------------------------------------------------------------------
    // Configuration / builder tests
    // -----------------------------------------------------------------------

    #[test]
    fn test_with_pipeline_sample_rate() {
        let serializer = PlivoFrameSerializer::new("s1").with_pipeline_sample_rate(24000);
        assert_eq!(serializer.pipeline_sample_rate, 24000);
    }

    #[test]
    fn test_with_plivo_sample_rate() {
        let serializer = PlivoFrameSerializer::new("s1").with_plivo_sample_rate(16000);
        assert_eq!(serializer.plivo_sample_rate, 16000);
    }

    #[test]
    fn test_default_rates() {
        let serializer = PlivoFrameSerializer::new("s1");
        assert_eq!(serializer.plivo_sample_rate, 8000);
        assert_eq!(serializer.pipeline_sample_rate, 16000);
    }

    #[test]
    fn test_debug_impl() {
        let serializer = PlivoFrameSerializer::new("my-stream");
        let debug_str = format!("{:?}", serializer);
        assert!(debug_str.contains("PlivoFrameSerializer"));
        assert!(debug_str.contains("my-stream"));
    }

    // -----------------------------------------------------------------------
    // Custom pipeline rate tests
    // -----------------------------------------------------------------------

    #[test]
    fn test_deserialize_media_at_24khz_pipeline_rate() {
        let mut serializer = PlivoFrameSerializer::new("s").with_pipeline_sample_rate(24000);

        let ulaw_data = vec![0xFFu8; 80]; // 80 samples = 10ms at 8kHz
        let payload_b64 = encode_base64(&ulaw_data);

        let json = serde_json::json!({
            "event": "media",
            "media": { "payload": payload_b64 },
        });
        let data = serde_json::to_string(&json).unwrap();

        let frame = decode_text(&mut serializer, &data).unwrap();
        let audio = match &frame {
            FrameEnum::InputAudioRaw(inner) => inner,
            other => panic!("expected InputAudioRawFrame, got {other}"),
        };

        // 80 samples at 8kHz -> 240 samples at 24kHz -> 480 bytes
        assert_eq!(audio.audio.sample_rate, 24000);
        assert_eq!(audio.audio.audio.len(), 240 * 2);
    }

    #[test]
    fn test_serialize_audio_at_24khz_pipeline_rate() {
        let serializer = PlivoFrameSerializer::new("s").with_pipeline_sample_rate(24000);

        // 240 samples at 24kHz = 10ms of audio
        let pcm_samples: Vec<i16> = (0..240).map(|i| (i * 50) as i16).collect();
        let mut pcm_bytes = Vec::with_capacity(240 * 2);
        for s in &pcm_samples {
            pcm_bytes.extend_from_slice(&s.to_le_bytes());
        }

        let frame = FrameEnum::from(OutputAudioRawFrame::new(pcm_bytes, 24000, 1));
        let result = serializer.serialize(&frame).unwrap();
        let text = match result {
            SerializedFrame::Text(t) => t,
            SerializedFrame::Binary(_) => panic!("expected text"),
        };

        let parsed: serde_json::Value = serde_json::from_str(&text).unwrap();
        let payload = parsed["media"]["payload"].as_str().unwrap();
        let decoded = decode_base64(payload).unwrap();

        // 240 samples at 24kHz -> 80 samples at 8kHz -> 80 mu-law bytes
        assert_eq!(decoded.len(), 80);
    }

    // -----------------------------------------------------------------------
    // Edge cases
    // -----------------------------------------------------------------------

    #[test]
    fn test_deserialize_start_event_with_extra_fields() {
        let mut serializer = make_serializer();
        let json = r#"{"event":"start","start":{"streamId":"sid","mediaFormat":{"encoding":"audio/x-mulaw","sampleRate":8000}},"extra_headers":"{}"}"#;
        assert!(decode_text(&mut serializer, json).is_none());
        assert_eq!(serializer.stream_id(), Some("sid"));
    }

    #[test]
    fn test_deserialize_stop_event_with_extra_fields() {
        let mut serializer = make_serializer();
        let json = r#"{"event":"stop","streamId":"sid","reason":"caller_hangup"}"#;
        let frame = decode_text(&mut serializer, json).unwrap();
        assert!(matches!(&frame, FrameEnum::End(_)));
    }

    #[test]
    fn test_serialize_empty_audio_returns_none() {
        let serializer = make_serializer();
        let frame = FrameEnum::from(OutputAudioRawFrame::new(vec![], 16000, 1));
        // Empty audio should result in no output (empty mu-law payload).
        assert!(serializer.serialize(&frame).is_none());
    }

    #[test]
    fn test_deserialize_non_utf8_returns_none() {
        let mut serializer = make_serializer();
        assert!(matches!(
            serializer.deserialize(WireData::Binary(&[0xFF, 0xFE, 0xFD])),
            Err(SerializerError::Utf8(_))
        ));
    }

    #[test]
    fn nothing_is_sent_before_the_stream_is_known() {
        let mut serializer = PlivoFrameSerializer::awaiting_start();
        let audio = FrameEnum::from(OutputAudioRawFrame::new(vec![0; 640], 16000, 1));
        assert!(serializer.serialize(&audio).is_none());
        assert!(serializer
            .serialize(&InterruptionFrame::new().into())
            .is_none());

        let start = r#"{"event":"start","start":{"streamId":"s"}}"#;
        assert!(decode_text(&mut serializer, start).is_none());
        assert_eq!(
            text(serializer.serialize(&InterruptionFrame::new().into())),
            r#"{"event":"clearAudio","streamId":"s"}"#
        );
    }

    #[test]
    fn outbound_messages_are_wire_exact() {
        let serializer = PlivoFrameSerializer::new("s").with_pipeline_sample_rate(8000);
        let pcm: Vec<u8> = [0i16, 1000, -1000, i16::MAX, i16::MIN]
            .iter()
            .flat_map(|s| s.to_le_bytes())
            .collect();
        assert_eq!(
            text(serializer.serialize(&OutputAudioRawFrame::new(pcm, 8000, 1).into())),
            r#"{"event":"playAudio","media":{"contentType":"audio/x-mulaw","payload":"/85OgAA=","sampleRate":8000},"streamId":"s"}"#
        );
    }

    #[test]
    fn audio_with_a_zero_sample_rate_is_dropped() {
        let serializer = make_serializer();
        let frame = FrameEnum::from(OutputAudioRawFrame::new(vec![0; 640], 0, 1));
        assert!(serializer.serialize(&frame).is_none());

        let mut zero_rate = PlivoFrameSerializer::new("s").with_pipeline_sample_rate(0);
        let json = format!(
            r#"{{"event":"media","media":{{"payload":"{}"}}}}"#,
            encode_base64(&[0xFF; 160])
        );
        assert!(decode_text(&mut zero_rate, &json).is_none());
    }
}
