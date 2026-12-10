// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! Telnyx Media Streaming WebSocket frame serializer.
//!
//! Handles conversion between Pipecat frames and Telnyx's WebSocket media
//! streaming protocol. Audio is transmitted as base64-encoded mu-law (G.711
//! PCMU) at 8 kHz and converted to/from 16-bit signed little-endian PCM at
//! the pipeline's sample rate.
//!
//! # Telnyx wire format
//!
//! Incoming messages from Telnyx:
//! ```json
//! { "event": "media", "media": { "payload": "<base64 ulaw>" } }
//! { "event": "start", "stream_id": "...", "start": { "media_format": { "encoding": "audio/x-mulaw", "sample_rate": 8000, "channels": 1 } } }
//! { "event": "stop" }
//! ```
//!
//! Outgoing messages to Telnyx:
//! ```json
//! { "event": "media", "media": { "payload": "<base64 ulaw>" } }
//! { "event": "clear" }
//! ```
//!
//! # Frames
//!
//! `start` is consumed by the serializer, which learns the stream identifier
//! from it. `media` becomes `InputAudioRawFrame` and `stop` `EndFrame`.

use serde::{Deserialize, Serialize};
use tracing::debug;

use super::wire::{self, MediaIn, MediaOut};
use crate::frames::{EndFrame, FrameEnum};
use crate::serializers::{
    Deserialized, FrameSerializer, SerializedFrame, SerializerError, WireData,
};

/// A message Telnyx sends on a media stream.
#[derive(Deserialize)]
#[serde(tag = "event", rename_all = "lowercase")]
enum TelnyxEvent<'a> {
    Start {
        stream_id: String,
    },
    Media {
        #[serde(borrow)]
        media: MediaIn<'a>,
    },
    Stop,
    #[serde(other)]
    Unknown,
}

/// A message sent to Telnyx.
#[derive(Serialize)]
#[serde(tag = "event", rename_all = "lowercase")]
enum TelnyxMessage<'a> {
    Media { media: MediaOut<'a> },
    Clear,
}

/// Configuration parameters for the Telnyx serializer.
#[derive(Debug, Clone)]
pub struct TelnyxParams {
    /// Sample rate used by Telnyx (always 8000 Hz for G.711).
    pub telnyx_sample_rate: u32,
    /// Pipeline sample rate for input audio.
    pub sample_rate: u32,
}

impl Default for TelnyxParams {
    fn default() -> Self {
        Self {
            telnyx_sample_rate: 8000,
            sample_rate: 16000,
        }
    }
}

/// Frame serializer for the Telnyx Media Streaming WebSocket protocol.
///
/// Converts between Pipecat pipeline frames and the Telnyx WebSocket JSON
/// wire format. Audio is transmitted as base64-encoded mu-law (PCMU) at
/// 8 kHz and converted to/from 16-bit PCM at the pipeline's sample rate.
///
/// # Usage
///
/// ```
/// use pipecat::serializers::telnyx::TelnyxFrameSerializer;
///
/// let serializer = TelnyxFrameSerializer::new("stream-123".to_string());
/// assert_eq!(serializer.stream_id(), Some("stream-123"));
/// ```
#[derive(Debug)]
pub struct TelnyxFrameSerializer {
    /// The Telnyx stream identifier, once known.
    stream_id: Option<String>,
    /// Configuration parameters.
    params: TelnyxParams,
}

impl TelnyxFrameSerializer {
    /// Create a new Telnyx frame serializer with default parameters.
    pub fn new(stream_id: String) -> Self {
        Self::with_params(stream_id, TelnyxParams::default())
    }

    /// Create a new Telnyx frame serializer with custom parameters.
    pub fn with_params(stream_id: String, params: TelnyxParams) -> Self {
        Self {
            stream_id: Some(stream_id),
            params,
        }
    }

    /// Create a serializer for a stream whose identifier arrives in the
    /// "start" event.
    pub fn awaiting_start(params: TelnyxParams) -> Self {
        Self {
            stream_id: None,
            params,
        }
    }

    /// The stream identifier, given at construction or learned from the
    /// "start" event.
    pub fn stream_id(&self) -> Option<&str> {
        self.stream_id.as_deref()
    }
}

impl FrameSerializer for TelnyxFrameSerializer {
    fn serialize(&self, frame: &FrameEnum) -> Option<SerializedFrame> {
        match frame {
            FrameEnum::Interruption(_) => wire::json_text(&TelnyxMessage::Clear),
            FrameEnum::OutputAudioRaw(audio) => {
                let payload = wire::ulaw_payload(
                    &audio.audio.audio,
                    audio.audio.sample_rate,
                    self.params.telnyx_sample_rate,
                )?;
                wire::json_text(&TelnyxMessage::Media {
                    media: MediaOut { payload: &payload },
                })
            }
            // Hang-up is done through the Telnyx call control API.
            _ => None,
        }
    }

    fn deserialize(&mut self, data: WireData<'_>) -> Result<Deserialized, SerializerError> {
        match wire::parse_json(data)? {
            TelnyxEvent::Start { stream_id } => {
                debug!(%stream_id, "Telnyx: stream started");
                self.stream_id = Some(stream_id);
                Ok(Deserialized::default())
            }
            TelnyxEvent::Media { media } => wire::ulaw_payload_audio(
                &media.payload,
                self.params.telnyx_sample_rate,
                self.params.sample_rate,
            ),
            TelnyxEvent::Stop => Ok(Deserialized::frame(EndFrame::new())),
            TelnyxEvent::Unknown => Ok(Deserialized::default()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::frames::*;
    use crate::serializers::testing::{decode, decode_text, text};
    use crate::utils::helpers::{decode_base64, encode_base64};

    // -----------------------------------------------------------------------
    // Serializer deserialization tests
    // -----------------------------------------------------------------------

    fn make_serializer() -> TelnyxFrameSerializer {
        TelnyxFrameSerializer::new("test-stream-id".to_string())
    }

    fn make_serializer_with_rate(sample_rate: u32) -> TelnyxFrameSerializer {
        TelnyxFrameSerializer::with_params(
            "test-stream-id".to_string(),
            TelnyxParams {
                telnyx_sample_rate: 8000,
                sample_rate,
            },
        )
    }

    #[test]
    fn test_deserialize_media_event() {
        let mut serializer = make_serializer_with_rate(8000);

        // Create a simple ulaw payload: silence byte (0xFF in mu-law).
        let ulaw_bytes = vec![0xFF; 160]; // 160 samples = 20ms at 8kHz
        let payload = encode_base64(&ulaw_bytes);
        let json = format!(r#"{{"event":"media","media":{{"payload":"{}"}}}}"#, payload);

        let frame = decode_text(&mut serializer, &json).unwrap();
        let audio = match &frame {
            FrameEnum::InputAudioRaw(inner) => inner,
            other => panic!("expected InputAudioRawFrame, got {other}"),
        };
        assert_eq!(audio.audio.sample_rate, 8000);
        assert_eq!(audio.audio.num_channels, 1);
        // 160 ulaw samples -> 160 PCM samples -> 320 bytes
        assert_eq!(audio.audio.audio.len(), 320);
    }

    #[test]
    fn test_deserialize_media_event_with_resampling() {
        let mut serializer = make_serializer_with_rate(16000);

        // 80 ulaw bytes at 8kHz
        let ulaw_bytes = vec![0xFF; 80];
        let payload = encode_base64(&ulaw_bytes);
        let json = format!(r#"{{"event":"media","media":{{"payload":"{}"}}}}"#, payload);

        let frame = decode_text(&mut serializer, &json).unwrap();
        let audio = match &frame {
            FrameEnum::InputAudioRaw(inner) => inner,
            other => panic!("expected InputAudioRawFrame, got {other}"),
        };
        assert_eq!(audio.audio.sample_rate, 16000);
        assert_eq!(audio.audio.num_channels, 1);
        // 80 ulaw samples -> 80 PCM samples at 8kHz -> ~160 PCM samples at 16kHz -> 320 bytes
        assert_eq!(audio.audio.audio.len(), 320);
    }

    #[test]
    fn test_deserialize_start_event() {
        let mut serializer = TelnyxFrameSerializer::awaiting_start(TelnyxParams::default());
        assert_eq!(serializer.stream_id(), None);
        let json = r#"{"event":"start","stream_id":"abc-123","start":{"media_format":{"encoding":"audio/x-mulaw","sample_rate":8000,"channels":1}}}"#;

        // The start event is consumed: the serializer learns the stream from it.
        assert!(decode_text(&mut serializer, json).is_none());
        assert_eq!(serializer.stream_id(), Some("abc-123"));
    }

    #[test]
    fn test_deserialize_stop_event() {
        let mut serializer = make_serializer();
        let json = r#"{"event":"stop"}"#;

        // The end of the stream ends the session.
        assert!(matches!(
            decode_text(&mut serializer, json),
            Some(FrameEnum::End(_))
        ));
    }

    #[test]
    fn test_deserialize_unknown_event() {
        let mut serializer = make_serializer();
        let json = r#"{"event":"unknown_event"}"#;

        let result = decode_text(&mut serializer, json);
        assert!(result.is_none());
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
    fn test_deserialize_media_empty_payload() {
        let mut serializer = make_serializer();
        let payload = encode_base64(&[]);
        let json = format!(r#"{{"event":"media","media":{{"payload":"{}"}}}}"#, payload);

        let result = decode_text(&mut serializer, &json);
        assert!(result.is_none());
    }

    #[test]
    fn test_deserialize_media_invalid_base64() {
        let mut serializer = make_serializer();
        let json = r#"{"event":"media","media":{"payload":"!!!not-base64!!!"}}"#;

        assert!(matches!(
            serializer.deserialize(WireData::Text(json)),
            Err(SerializerError::Base64)
        ));
    }

    #[test]
    fn test_deserialize_media_missing_media_field() {
        let mut serializer = make_serializer();
        let json = r#"{"event":"media"}"#;

        assert!(matches!(
            serializer.deserialize(WireData::Text(json)),
            Err(SerializerError::Json(_))
        ));
    }

    // -----------------------------------------------------------------------
    // Serializer serialization tests
    // -----------------------------------------------------------------------

    #[test]
    fn test_serialize_output_audio_frame() {
        let serializer = make_serializer_with_rate(8000);

        // Create a small PCM audio frame at 8kHz (no resampling needed).
        let samples: Vec<i16> = vec![0, 1000, -1000, 5000, -5000];
        let pcm: Vec<u8> = samples.iter().flat_map(|s| s.to_le_bytes()).collect();
        let frame = FrameEnum::from(OutputAudioRawFrame::new(pcm, 8000, 1));

        let result = serializer.serialize(&frame).unwrap();
        let text = match result {
            SerializedFrame::Text(t) => t,
            SerializedFrame::Binary(_) => panic!("expected text"),
        };

        // Parse the JSON and verify structure.
        let parsed: serde_json::Value = serde_json::from_str(&text).unwrap();
        assert_eq!(parsed["event"], "media");
        assert!(parsed["media"]["payload"].is_string());

        // Decode the payload and verify it's valid ulaw data.
        let payload_str = parsed["media"]["payload"].as_str().unwrap();
        let ulaw_bytes = decode_base64(payload_str).unwrap();
        assert_eq!(ulaw_bytes.len(), 5); // 5 PCM samples -> 5 ulaw bytes
    }

    #[test]
    fn test_serialize_output_audio_with_resampling() {
        let serializer = make_serializer_with_rate(16000);

        // Create 160 PCM samples at 16kHz (10ms of audio).
        let samples: Vec<i16> = (0..160).map(|i| (i * 100) as i16).collect();
        let pcm: Vec<u8> = samples.iter().flat_map(|s| s.to_le_bytes()).collect();
        let frame = FrameEnum::from(OutputAudioRawFrame::new(pcm, 16000, 1));

        let result = serializer.serialize(&frame).unwrap();
        let text = match result {
            SerializedFrame::Text(t) => t,
            SerializedFrame::Binary(_) => panic!("expected text"),
        };

        let parsed: serde_json::Value = serde_json::from_str(&text).unwrap();
        assert_eq!(parsed["event"], "media");

        let payload_str = parsed["media"]["payload"].as_str().unwrap();
        let ulaw_bytes = decode_base64(payload_str).unwrap();
        // 160 samples at 16kHz -> 80 samples at 8kHz -> 80 ulaw bytes
        assert_eq!(ulaw_bytes.len(), 80);
    }

    #[test]
    fn test_serialize_empty_audio_returns_none() {
        let serializer = make_serializer();
        let frame = FrameEnum::from(OutputAudioRawFrame::new(vec![], 16000, 1));

        let result = serializer.serialize(&frame);
        assert!(result.is_none());
    }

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
        assert_eq!(parsed["event"], "clear");
    }

    #[test]
    fn test_serialize_end_frame_returns_none() {
        let serializer = make_serializer();
        let frame = FrameEnum::from(EndFrame::new());

        let result = serializer.serialize(&frame);
        assert!(result.is_none());
    }

    #[test]
    fn test_serialize_cancel_frame_returns_none() {
        let serializer = make_serializer();
        let frame = FrameEnum::from(CancelFrame::new(None));

        let result = serializer.serialize(&frame);
        assert!(result.is_none());
    }

    #[test]
    fn test_serialize_unsupported_frame_returns_none() {
        let serializer = make_serializer();
        let frame = FrameEnum::from(TextFrame::new("hello".to_string()));

        let result = serializer.serialize(&frame);
        assert!(result.is_none());
    }

    // -----------------------------------------------------------------------
    // Roundtrip tests
    // -----------------------------------------------------------------------

    #[test]
    fn test_audio_roundtrip_at_same_rate() {
        // Serialize OutputAudioRawFrame -> Telnyx JSON, then deserialize back.
        // Using 8kHz so no resampling artifacts.
        let mut serializer = make_serializer_with_rate(8000);

        let original_samples: Vec<i16> = vec![0, 1000, -1000, 5000, -5000, 10000, -10000];
        let pcm: Vec<u8> = original_samples
            .iter()
            .flat_map(|s| s.to_le_bytes())
            .collect();
        let frame = FrameEnum::from(OutputAudioRawFrame::new(pcm, 8000, 1));

        let serialized = serializer.serialize(&frame).unwrap();
        let deserialized = decode(&mut serializer, (&serialized).into()).unwrap();
        let audio = match &deserialized {
            FrameEnum::InputAudioRaw(inner) => inner,
            other => panic!("expected InputAudioRawFrame, got {other}"),
        };

        assert_eq!(audio.audio.sample_rate, 8000);
        assert_eq!(audio.audio.num_channels, 1);

        // Audio went through ulaw encoding/decoding, so check with tolerance.
        let decoded_samples: Vec<i16> = audio
            .audio
            .audio
            .as_chunks::<2>()
            .0
            .iter()
            .copied()
            .map(i16::from_le_bytes)
            .collect();

        assert_eq!(decoded_samples.len(), original_samples.len());
        for (orig, decoded) in original_samples.iter().zip(decoded_samples.iter()) {
            let error = (*orig as i32 - *decoded as i32).unsigned_abs();
            assert!(
                error < 500,
                "roundtrip orig={}, decoded={}, error={}",
                orig,
                decoded,
                error
            );
        }
    }

    // -----------------------------------------------------------------------
    // Constructor tests
    // -----------------------------------------------------------------------

    #[test]
    fn test_new_serializer() {
        let s = TelnyxFrameSerializer::new("stream-abc".to_string());
        assert_eq!(s.stream_id(), Some("stream-abc"));
        assert_eq!(s.params.telnyx_sample_rate, 8000);
        assert_eq!(s.params.sample_rate, 16000);
    }

    #[test]
    fn test_with_params_serializer() {
        let params = TelnyxParams {
            telnyx_sample_rate: 8000,
            sample_rate: 24000,
        };
        let s = TelnyxFrameSerializer::with_params("stream-xyz".to_string(), params);
        assert_eq!(s.stream_id(), Some("stream-xyz"));
        assert_eq!(s.params.sample_rate, 24000);
    }

    // -----------------------------------------------------------------------
    // FrameSerializer trait method tests
    // -----------------------------------------------------------------------

    #[test]
    fn test_should_ignore_frame_default() {
        let serializer = make_serializer();
        let frame = FrameEnum::from(TextFrame::new("test".to_string()));
        assert!(!serializer.should_ignore_frame(&frame));
    }

    // -----------------------------------------------------------------------
    // Edge case: deserialization of non-UTF8 data
    // -----------------------------------------------------------------------

    #[test]
    fn test_deserialize_non_utf8_returns_none() {
        let mut serializer = make_serializer();
        assert!(matches!(
            serializer.deserialize(WireData::Binary(&[0xFF, 0xFE, 0xFD])),
            Err(SerializerError::Utf8(_))
        ));
    }

    #[test]
    fn outbound_messages_are_wire_exact() {
        let serializer = make_serializer_with_rate(8000);
        let pcm: Vec<u8> = [0i16, 1000, -1000, i16::MAX, i16::MIN]
            .iter()
            .flat_map(|s| s.to_le_bytes())
            .collect();
        assert_eq!(
            text(serializer.serialize(&OutputAudioRawFrame::new(pcm, 8000, 1).into())),
            r#"{"event":"media","media":{"payload":"/85OgAA="}}"#
        );
        assert_eq!(
            text(serializer.serialize(&InterruptionFrame::new().into())),
            r#"{"event":"clear"}"#
        );
    }

    #[test]
    fn extreme_samples_and_degenerate_rates_do_not_panic() {
        let serializer = make_serializer();
        let pcm: Vec<u8> = [i16::MIN; 4].iter().flat_map(|s| s.to_le_bytes()).collect();
        // The most negative sample has no positive counterpart in 16 bits.
        let frame = FrameEnum::from(OutputAudioRawFrame::new(pcm.clone(), 8000, 1));
        let media: serde_json::Value =
            serde_json::from_str(&text(serializer.serialize(&frame))).unwrap();
        assert_eq!(media["media"]["payload"], encode_base64(&[0, 0, 0, 0]));
        // A frame that claims a zero sample rate carries no audio.
        let frame = FrameEnum::from(OutputAudioRawFrame::new(pcm, 0, 1));
        assert!(serializer.serialize(&frame).is_none());
        // Neither does a pipeline configured with one.
        let mut zero_rate = make_serializer_with_rate(0);
        let json = format!(
            r#"{{"event":"media","media":{{"payload":"{}"}}}}"#,
            encode_base64(&[0xFF; 160])
        );
        assert!(decode_text(&mut zero_rate, &json).is_none());
    }
}
