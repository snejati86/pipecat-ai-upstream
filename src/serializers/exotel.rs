// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! Exotel WebSocket streaming frame serializer.
//!
//! Handles the Exotel Stream / Voicebot applet protocol. Exotel carries audio
//! as base64-encoded raw 16-bit little-endian mono PCM (`raw/slin`) at 8kHz,
//! so only the sample rate is converted.
//!
//! # Exotel WebSocket Streaming Protocol
//!
//! Exotel sends JSON messages over WebSocket with the following event types:
//!
//! - `connected` - Initial connection established
//! - `start` - Stream started, contains `stream_sid`, `call_sid`, and
//!   `custom_parameters`
//! - `media` - Audio payload as base64-encoded PCM at 8kHz mono
//! - `dtmf` - DTMF digit pressed
//! - `stop` - Stream stopped
//! - `mark` - Playback position marker acknowledgment
//!
//! The serializer sends outgoing messages as:
//!
//! - `media` - Base64-encoded PCM audio with `stream_sid`
//! - `mark` - Playback tracking markers with `stream_sid`
//! - `clear` - Clear the audio queue (for interruptions) with `stream_sid`
//!
//! # Frames
//!
//! `connected` and `start` are consumed by the serializer, which learns the
//! stream identifier from `start`. `media` becomes `InputAudioRawFrame`,
//! `dtmf` `InputDTMFFrame`, `stop` `EndFrame`, and `mark` an
//! `InputTransportMessageFrame` of type `exotel_mark`.
//!
//! Ref docs: <https://support.exotel.com/support/solutions/articles/3000108630>

use std::collections::HashMap;

use serde::Deserialize;
use tracing::debug;

use super::wire::{self, StreamEvent};
use crate::frames::FrameEnum;
use crate::serializers::{
    Deserialized, FrameSerializer, SerializedFrame, SerializerError, WireData,
};

/// Exotel's default audio sample rate (8kHz).
const EXOTEL_SAMPLE_RATE: u32 = 8000;

/// `start` object of the start event.
#[derive(Deserialize)]
struct ExotelStart {
    stream_sid: String,
    #[serde(default)]
    call_sid: Option<String>,
    #[serde(default)]
    custom_parameters: HashMap<String, String>,
}

/// Serializer for the Exotel WebSocket streaming protocol.
///
/// Converts between Exotel's 8kHz PCM audio and the pipeline's sample rate,
/// and handles all Exotel streaming event types.
///
/// # Example
///
/// ```
/// use pipecat::serializers::exotel::ExotelFrameSerializer;
///
/// let serializer = ExotelFrameSerializer::new(16000);
/// ```
#[derive(Debug)]
pub struct ExotelFrameSerializer {
    /// The pipeline's audio sample rate in Hz.
    pub sample_rate: u32,
    /// The Exotel stream SID. Learned from the "start" event unless it was
    /// given at construction; nothing is sent to Exotel until it is known.
    pub stream_sid: Option<String>,
    /// The Exotel call SID from the "start" event.
    pub call_sid: Option<String>,
    /// The custom parameters of the stream URL, from the "start" event.
    pub custom_parameters: HashMap<String, String>,
}

impl ExotelFrameSerializer {
    /// Create a new Exotel serializer targeting the given pipeline sample rate.
    ///
    /// The `sample_rate` should match the pipeline's audio input sample rate
    /// (commonly 16000 or 24000 Hz). The stream SID is taken from the "start"
    /// event when it arrives.
    pub fn new(sample_rate: u32) -> Self {
        Self {
            sample_rate,
            stream_sid: None,
            call_sid: None,
            custom_parameters: HashMap::new(),
        }
    }

    /// Create a new Exotel serializer for a stream whose SID is already known.
    pub fn with_stream_sid(sample_rate: u32, stream_sid: String) -> Self {
        Self {
            stream_sid: Some(stream_sid),
            ..Self::new(sample_rate)
        }
    }
}

impl FrameSerializer for ExotelFrameSerializer {
    fn serialize(&self, frame: &FrameEnum) -> Option<SerializedFrame> {
        wire::serialize_stream_frame(
            frame,
            "stream_sid",
            self.stream_sid.as_deref(),
            |pcm, sample_rate| wire::pcm_payload(pcm, sample_rate, EXOTEL_SAMPLE_RATE),
        )
    }

    fn deserialize(&mut self, data: WireData<'_>) -> Result<Deserialized, SerializerError> {
        let sample_rate = self.sample_rate;
        wire::parse_json::<StreamEvent<'_, ExotelStart>>(data)?.into_frames(
            "exotel_mark",
            |start| {
                debug!(stream_sid = %start.stream_sid, "Exotel: stream started");
                self.stream_sid = Some(start.stream_sid);
                self.call_sid = start.call_sid;
                self.custom_parameters = start.custom_parameters;
            },
            |payload| wire::pcm_payload_audio(payload, EXOTEL_SAMPLE_RATE, sample_rate),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::frames::*;
    use crate::serializers::testing::{decode_text, text};
    use crate::utils::helpers::{decode_base64, encode_base64};

    fn pcm_bytes(samples: &[i16]) -> Vec<u8> {
        samples.iter().flat_map(|s| s.to_le_bytes()).collect()
    }

    fn media_event(pcm: &[u8]) -> String {
        format!(
            r#"{{"event":"media","stream_sid":"EX-1","media":{{"chunk":1,"timestamp":"0","payload":"{}"}}}}"#,
            encode_base64(pcm)
        )
    }

    fn expect_audio(frame: Option<FrameEnum>) -> InputAudioRawFrame {
        match frame {
            Some(FrameEnum::InputAudioRaw(audio)) => audio,
            other => panic!("expected InputAudioRawFrame, got {other:?}"),
        }
    }

    fn json(frame: Option<SerializedFrame>) -> serde_json::Value {
        serde_json::from_str(&text(frame)).unwrap()
    }

    // -----------------------------------------------------------------------
    // Constructor / configuration tests
    // -----------------------------------------------------------------------

    #[test]
    fn test_new_serializer() {
        let s = ExotelFrameSerializer::new(16000);
        assert_eq!(s.sample_rate, 16000);
        assert!(s.stream_sid.is_none());
        assert!(s.call_sid.is_none());
    }

    #[test]
    fn test_new_serializer_24k() {
        let s = ExotelFrameSerializer::new(24000);
        assert_eq!(s.sample_rate, 24000);
        assert!(s.stream_sid.is_none());
    }

    #[test]
    fn test_with_stream_sid() {
        let s = ExotelFrameSerializer::with_stream_sid(16000, "EX-abc123".to_string());
        assert_eq!(s.sample_rate, 16000);
        assert_eq!(s.stream_sid, Some("EX-abc123".to_string()));
        assert!(s.call_sid.is_none());
    }

    #[test]
    fn test_debug_impl() {
        let s = ExotelFrameSerializer::new(16000);
        let debug_str = format!("{:?}", s);
        assert!(debug_str.contains("ExotelFrameSerializer"));
        assert!(debug_str.contains("16000"));
    }

    // -----------------------------------------------------------------------
    // Deserialize tests: incoming Exotel messages
    // -----------------------------------------------------------------------

    #[test]
    fn test_deserialize_connected_event() {
        let mut serializer = ExotelFrameSerializer::new(16000);
        assert!(decode_text(&mut serializer, r#"{"event":"connected"}"#).is_none());
    }

    #[test]
    fn test_deserialize_start_event() {
        let mut serializer = ExotelFrameSerializer::new(16000);
        let json = r#"{
            "event": "start",
            "sequence_number": 1,
            "stream_sid": "EX-stream-001",
            "start": {
                "stream_sid": "EX-stream-001",
                "call_sid": "EX-call-001",
                "account_sid": "EX-account",
                "from": "+910000000000",
                "to": "+910000000001",
                "custom_parameters": {"key": "value"},
                "media_format": {"encoding": "raw/slin", "sample_rate": "8000", "bit_rate": "128kbps"}
            }
        }"#;

        // The start event is consumed: the serializer learns the stream from it.
        assert!(decode_text(&mut serializer, json).is_none());
        assert_eq!(serializer.stream_sid.as_deref(), Some("EX-stream-001"));
        assert_eq!(serializer.call_sid.as_deref(), Some("EX-call-001"));
        assert_eq!(serializer.custom_parameters["key"], "value");
    }

    #[test]
    fn test_deserialize_start_event_minimal() {
        let mut serializer = ExotelFrameSerializer::new(16000);
        let json = r#"{"event":"start","start":{"stream_sid":"EX-stream-002"}}"#;

        assert!(decode_text(&mut serializer, json).is_none());
        assert_eq!(serializer.stream_sid.as_deref(), Some("EX-stream-002"));
        assert!(serializer.call_sid.is_none());
        assert!(serializer.custom_parameters.is_empty());
    }

    #[test]
    fn test_deserialize_start_event_missing_payload() {
        let mut serializer = ExotelFrameSerializer::new(16000);
        assert!(matches!(
            serializer.deserialize(WireData::Text(r#"{"event": "start"}"#)),
            Err(SerializerError::Json(_))
        ));
        assert!(serializer.stream_sid.is_none());
    }

    #[test]
    fn test_deserialize_media_event() {
        let mut serializer = ExotelFrameSerializer::new(16000);
        let pcm = pcm_bytes(&[0; 10]);

        let audio = expect_audio(decode_text(&mut serializer, &media_event(&pcm)));
        assert_eq!(audio.audio.sample_rate, 16000);
        assert_eq!(audio.audio.num_channels, 1);
        // 10 samples at 8kHz -> 20 samples at 16kHz.
        assert_eq!(audio.audio.audio.len(), 40);
    }

    #[test]
    fn test_deserialize_media_event_same_rate() {
        let mut serializer = ExotelFrameSerializer::new(8000);
        let pcm = pcm_bytes(&[0, 500, -500, i16::MAX, i16::MIN]);

        let audio = expect_audio(decode_text(&mut serializer, &media_event(&pcm)));
        assert_eq!(audio.audio.sample_rate, 8000);
        assert_eq!(audio.audio.num_channels, 1);
        // The payload is linear PCM and is passed through untouched.
        assert_eq!(audio.audio.audio, pcm);
    }

    #[test]
    fn test_deserialize_media_empty_payload() {
        let mut serializer = ExotelFrameSerializer::new(16000);
        let json = r#"{"event":"media","media":{"payload":""}}"#;
        assert!(decode_text(&mut serializer, json).is_none());
    }

    #[test]
    fn test_deserialize_media_missing_media() {
        let mut serializer = ExotelFrameSerializer::new(16000);
        assert!(matches!(
            serializer.deserialize(WireData::Text(r#"{"event":"media"}"#)),
            Err(SerializerError::Json(_))
        ));
    }

    #[test]
    fn test_deserialize_media_invalid_base64() {
        let mut serializer = ExotelFrameSerializer::new(16000);
        let json = r#"{"event":"media","media":{"payload":"!!!not-base64!!!"}}"#;
        assert!(matches!(
            serializer.deserialize(WireData::Text(json)),
            Err(SerializerError::Base64)
        ));
    }

    #[test]
    fn test_deserialize_dtmf_event() {
        let mut serializer = ExotelFrameSerializer::new(16000);
        let json =
            r##"{"event":"dtmf","stream_sid":"EX-1","dtmf":{"duration":"100","digit":"#"}}"##;
        match decode_text(&mut serializer, json) {
            Some(FrameEnum::InputDTMF(dtmf)) => assert_eq!(dtmf.button, KeypadEntry::Pound),
            other => panic!("expected InputDTMFFrame, got {other:?}"),
        }

        let json = r#"{"event":"dtmf","dtmf":{"digit":"A"}}"#;
        assert!(matches!(
            serializer.deserialize(WireData::Text(json)),
            Err(SerializerError::Dtmf(_))
        ));
    }

    #[test]
    fn test_deserialize_stop_event() {
        let mut serializer = ExotelFrameSerializer::new(16000);
        let json = r#"{"event":"stop","stream_sid":"EX-1","stop":{"call_sid":"EX-call-001","account_sid":"a","reason":"callended"}}"#;

        // The end of the stream ends the session.
        assert!(matches!(
            decode_text(&mut serializer, json),
            Some(FrameEnum::End(_))
        ));
    }

    #[test]
    fn test_deserialize_stop_event_minimal() {
        let mut serializer = ExotelFrameSerializer::new(16000);
        assert!(matches!(
            decode_text(&mut serializer, r#"{"event": "stop"}"#),
            Some(FrameEnum::End(_))
        ));
    }

    #[test]
    fn test_deserialize_mark_event() {
        let mut serializer = ExotelFrameSerializer::new(16000);
        let json = r#"{"event":"mark","stream_sid":"EX-1","mark":{"name":"my-mark-1"}}"#;

        let frame = decode_text(&mut serializer, json).unwrap();
        let msg = match &frame {
            FrameEnum::InputTransportMessage(inner) => inner,
            other => panic!("expected InputTransportMessageFrame, got {other}"),
        };
        assert_eq!(msg.message["type"], "exotel_mark");
        assert_eq!(msg.message["name"], "my-mark-1");
    }

    #[test]
    fn test_deserialize_mark_event_missing_payload() {
        let mut serializer = ExotelFrameSerializer::new(16000);
        assert!(matches!(
            serializer.deserialize(WireData::Text(r#"{"event": "mark"}"#)),
            Err(SerializerError::Json(_))
        ));
    }

    #[test]
    fn test_deserialize_unknown_event() {
        let mut serializer = ExotelFrameSerializer::new(16000);
        assert!(decode_text(&mut serializer, r#"{"event": "unknown_event"}"#).is_none());
    }

    #[test]
    fn test_deserialize_invalid_json() {
        let mut serializer = ExotelFrameSerializer::new(16000);
        assert!(matches!(
            serializer.deserialize(WireData::Text("not json at all")),
            Err(SerializerError::Json(_))
        ));
    }

    #[test]
    fn test_deserialize_invalid_utf8() {
        let mut serializer = ExotelFrameSerializer::new(16000);
        assert!(matches!(
            serializer.deserialize(WireData::Binary(&[0xFF, 0xFE, 0xFD])),
            Err(SerializerError::Utf8(_))
        ));
    }

    #[test]
    fn test_deserialize_empty_input() {
        let mut serializer = ExotelFrameSerializer::new(16000);
        assert!(matches!(
            serializer.deserialize(WireData::Text("")),
            Err(SerializerError::Json(_))
        ));
    }

    #[test]
    fn test_deserialize_json_missing_event_field() {
        let mut serializer = ExotelFrameSerializer::new(16000);
        let json = r#"{"type": "media", "media": {"payload": "AAAA"}}"#;
        assert!(matches!(
            serializer.deserialize(WireData::Text(json)),
            Err(SerializerError::Json(_))
        ));
    }

    #[test]
    fn test_deserialize_large_media_payload() {
        let mut serializer = ExotelFrameSerializer::new(16000);

        // 160 samples = 20ms at 8kHz (a typical telephony frame).
        let pcm = pcm_bytes(&[1000; 160]);
        let audio = expect_audio(decode_text(&mut serializer, &media_event(&pcm)));

        // 160 samples at 8kHz -> 320 samples at 16kHz -> 640 bytes.
        assert_eq!(audio.audio.sample_rate, 16000);
        assert_eq!(audio.audio.audio.len(), 640);
    }

    // -----------------------------------------------------------------------
    // Serialize tests: outgoing Exotel messages
    // -----------------------------------------------------------------------

    #[test]
    fn test_serialize_output_audio_frame() {
        let serializer = ExotelFrameSerializer::with_stream_sid(16000, "EX-stream-001".to_string());

        // 4 samples at 16kHz -> 2 samples at 8kHz.
        let frame = FrameEnum::from(OutputAudioRawFrame::new(
            pcm_bytes(&[0, 1000, 2000, 3000]),
            16000,
            1,
        ));

        let parsed = json(serializer.serialize(&frame));
        assert_eq!(parsed["event"], "media");
        assert_eq!(parsed["stream_sid"], "EX-stream-001");
        let payload = decode_base64(parsed["media"]["payload"].as_str().unwrap()).unwrap();
        assert_eq!(payload, pcm_bytes(&[0, 2000]));
    }

    #[test]
    fn test_serialize_output_audio_at_8k() {
        // Audio already at 8kHz is sent as it is.
        let serializer = ExotelFrameSerializer::with_stream_sid(8000, "EX-stream-001".to_string());

        let pcm = pcm_bytes(&[0, 1000, -1000, i16::MAX, i16::MIN]);
        let frame = FrameEnum::from(OutputAudioRawFrame::new(pcm.clone(), 8000, 1));

        let parsed = json(serializer.serialize(&frame));
        let payload = decode_base64(parsed["media"]["payload"].as_str().unwrap()).unwrap();
        assert_eq!(payload, pcm);
    }

    #[test]
    fn test_serialize_empty_audio_returns_none() {
        let serializer = ExotelFrameSerializer::with_stream_sid(16000, "EX-1".to_string());
        let frame = FrameEnum::from(OutputAudioRawFrame::new(vec![], 16000, 1));
        assert!(serializer.serialize(&frame).is_none());
        let frame = FrameEnum::from(OutputAudioRawFrame::new(vec![0; 64], 0, 1));
        assert!(serializer.serialize(&frame).is_none());
    }

    #[test]
    fn outbound_messages_are_wire_exact() {
        let serializer = ExotelFrameSerializer::with_stream_sid(8000, "EX-1".to_string());

        let audio = FrameEnum::from(OutputAudioRawFrame::new(pcm_bytes(&[0, 1000]), 8000, 1));
        assert_eq!(
            text(serializer.serialize(&audio)),
            r#"{"event":"media","stream_sid":"EX-1","media":{"payload":"AADoAw=="}}"#
        );
        assert_eq!(
            text(serializer.serialize(&InterruptionFrame::new().into())),
            r#"{"event":"clear","stream_sid":"EX-1"}"#
        );
        assert_eq!(
            text(serializer.serialize(&TTSStoppedFrame::new(Some("ctx-42".to_string())).into())),
            r#"{"event":"mark","stream_sid":"EX-1","mark":{"name":"ctx-42"}}"#
        );
    }

    #[test]
    fn test_serialize_tts_stopped_frame_no_context() {
        let serializer = ExotelFrameSerializer::with_stream_sid(16000, "EX-stream-789".to_string());
        let frame = FrameEnum::from(TTSStoppedFrame::new(None));

        let parsed = json(serializer.serialize(&frame));
        assert_eq!(parsed["event"], "mark");
        assert_eq!(parsed["stream_sid"], "EX-stream-789");
        assert_eq!(parsed["mark"]["name"], "tts_stopped");
    }

    #[test]
    fn test_serialize_unsupported_frame() {
        let serializer = ExotelFrameSerializer::with_stream_sid(16000, "EX-1".to_string());
        let frame = FrameEnum::from(TextFrame::new("hello".to_string()));
        assert!(serializer.serialize(&frame).is_none());
    }

    #[test]
    fn nothing_is_sent_before_the_stream_is_known() {
        let mut serializer = ExotelFrameSerializer::new(8000);
        let audio = FrameEnum::from(OutputAudioRawFrame::new(pcm_bytes(&[0, 1000]), 8000, 1));
        assert!(serializer.serialize(&audio).is_none());
        assert!(serializer
            .serialize(&InterruptionFrame::new().into())
            .is_none());

        let start = r#"{"event":"start","start":{"stream_sid":"EX-late"}}"#;
        assert!(decode_text(&mut serializer, start).is_none());
        assert_eq!(json(serializer.serialize(&audio))["stream_sid"], "EX-late");
        assert_eq!(
            text(serializer.serialize(&InterruptionFrame::new().into())),
            r#"{"event":"clear","stream_sid":"EX-late"}"#
        );
    }

    // -----------------------------------------------------------------------
    // End-to-end audio roundtrip tests
    // -----------------------------------------------------------------------

    /// Send `samples` out at `rate` and feed the resulting payload back in.
    fn roundtrip(rate: u32, samples: &[i16]) -> InputAudioRawFrame {
        let mut serializer = ExotelFrameSerializer::with_stream_sid(rate, "EX-roundtrip".into());
        let frame = FrameEnum::from(OutputAudioRawFrame::new(pcm_bytes(samples), rate, 1));
        let parsed = json(serializer.serialize(&frame));
        let payload = decode_base64(parsed["media"]["payload"].as_str().unwrap()).unwrap();
        expect_audio(decode_text(&mut serializer, &media_event(&payload)))
    }

    #[test]
    fn test_audio_roundtrip_through_exotel() {
        let samples: Vec<i16> = (0..160)
            .map(|i| ((i as f64 * 0.1).sin() * 10000.0) as i16)
            .collect();

        let audio = roundtrip(16000, &samples);
        assert_eq!(audio.audio.sample_rate, 16000);
        assert_eq!(audio.audio.num_channels, 1);
        // 16k -> 8k -> 16k keeps the sample count.
        assert_eq!(audio.audio.audio.len(), samples.len() * 2);
    }

    #[test]
    fn test_audio_roundtrip_8khz_no_resample() {
        // When the pipeline rate matches Exotel's the audio survives exactly.
        let samples = [0, 500, 1000, -500, -1000];
        let audio = roundtrip(8000, &samples);
        assert_eq!(audio.audio.sample_rate, 8000);
        assert_eq!(audio.audio.audio, pcm_bytes(&samples));
    }

    #[test]
    fn test_audio_roundtrip_24khz() {
        // 240 samples at 24kHz = 10ms of audio.
        let samples: Vec<i16> = (0..240).map(|i| ((i * 50) % 10000) as i16).collect();
        let audio = roundtrip(24000, &samples);
        assert_eq!(audio.audio.sample_rate, 24000);
        assert_eq!(audio.audio.audio.len(), samples.len() * 2);
    }
}
