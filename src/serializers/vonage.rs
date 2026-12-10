// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! Vonage Audio Connector WebSocket frame serializer.
//!
//! Handles the Vonage Audio Connector WebSocket protocol, converting between
//! Vonage's raw 16-bit linear PCM audio and Pipecat's pipeline format.
//!
//! # Vonage Audio Connector Protocol
//!
//! Vonage sends two types of WebSocket messages:
//!
//! - **Binary**: Raw 16-bit linear PCM audio (mono, typically 16kHz)
//! - **Text (JSON)**: Event messages with an `"event"` field:
//!   - `websocket:connected` - Connection established
//!   - `websocket:cleared` - Audio buffer cleared (acknowledgment)
//!   - `websocket:notify` - Notification payload
//!   - `websocket:dtmf` - DTMF digit pressed
//!
//! The serializer sends outgoing messages as:
//!
//! - **Binary**: Raw 16-bit linear PCM audio bytes
//! - **Text (JSON)**: `{"action": "clear"}` for interruptions, or custom JSON
//!   commands from `OutputTransportMessageFrame`
//!
//! # Audio Conversion
//!
//! Unlike Twilio/Telnyx, Vonage uses raw PCM (not mu-law), so no codec
//! conversion is needed. Only sample rate conversion is performed when the
//! Vonage sample rate differs from the pipeline sample rate.
//!
//! Ref docs: <https://developer.vonage.com/en/video/guides/audio-connector>

use std::borrow::Cow;

use serde::{Deserialize, Serialize};

use super::wire::{self, DtmfIn};
use crate::audio::codec::resample_linear;
use crate::frames::FrameEnum;
use crate::serializers::{
    Deserialized, FrameSerializer, SerializedFrame, SerializerError, WireData,
};

/// A JSON event Vonage sends as a text message.
#[derive(Deserialize)]
#[serde(tag = "event")]
enum VonageEvent<'a> {
    #[serde(rename = "websocket:connected")]
    Connected,
    #[serde(rename = "websocket:cleared")]
    Cleared,
    #[serde(rename = "websocket:notify")]
    Notify,
    #[serde(rename = "websocket:dtmf")]
    Dtmf(#[serde(borrow)] VonageDtmf<'a>),
    #[serde(other)]
    Unknown,
}

/// Vonage reports the digit either at the top level of the event or inside
/// a `dtmf` object.
#[derive(Deserialize)]
#[serde(untagged)]
enum VonageDtmf<'a> {
    TopLevel {
        #[serde(borrow)]
        digit: Cow<'a, str>,
    },
    Nested {
        #[serde(borrow)]
        dtmf: DtmfIn<'a>,
    },
}

/// A JSON command sent to Vonage.
#[derive(Serialize)]
#[serde(tag = "action", rename_all = "lowercase")]
enum VonageAction {
    Clear,
}

/// Configuration parameters for the Vonage serializer.
#[derive(Debug, Clone)]
pub struct VonageParams {
    /// Sample rate used by Vonage (default 16000 Hz).
    /// Common values: 8000, 16000, 24000 Hz.
    pub vonage_sample_rate: u32,
    /// Pipeline sample rate for input/output audio.
    pub sample_rate: u32,
}

impl Default for VonageParams {
    fn default() -> Self {
        Self {
            vonage_sample_rate: 16000,
            sample_rate: 16000,
        }
    }
}

/// Frame serializer for the Vonage Audio Connector WebSocket protocol.
///
/// Converts between Pipecat pipeline frames and the Vonage WebSocket
/// wire format. Audio is transmitted as raw 16-bit linear PCM bytes
/// and resampled between Vonage's rate and the pipeline rate when they
/// differ.
///
/// # Usage
///
/// ```
/// use pipecat::serializers::vonage::{VonageFrameSerializer, VonageParams};
///
/// // Default: both Vonage and pipeline at 16kHz
/// let serializer = VonageFrameSerializer::new();
///
/// // Custom: Vonage at 8kHz, pipeline at 16kHz
/// let serializer = VonageFrameSerializer::with_params(VonageParams {
///     vonage_sample_rate: 8000,
///     sample_rate: 16000,
/// });
/// ```
#[derive(Debug)]
pub struct VonageFrameSerializer {
    /// Configuration parameters.
    params: VonageParams,
}

impl VonageFrameSerializer {
    /// Create a new Vonage frame serializer with default parameters.
    ///
    /// Both `vonage_sample_rate` and `sample_rate` default to 16000 Hz.
    pub fn new() -> Self {
        Self {
            params: VonageParams::default(),
        }
    }

    /// Create a new Vonage frame serializer with custom parameters.
    pub fn with_params(params: VonageParams) -> Self {
        Self { params }
    }

    /// Get the Vonage-side sample rate.
    pub fn vonage_sample_rate(&self) -> u32 {
        self.params.vonage_sample_rate
    }

    /// Get the pipeline-side sample rate.
    pub fn sample_rate(&self) -> u32 {
        self.params.sample_rate
    }
}

impl Default for VonageFrameSerializer {
    fn default() -> Self {
        Self::new()
    }
}

impl FrameSerializer for VonageFrameSerializer {
    fn serialize(&self, frame: &FrameEnum) -> Option<SerializedFrame> {
        match frame {
            FrameEnum::Interruption(_) => wire::json_text(&VonageAction::Clear),
            FrameEnum::OutputAudioRaw(audio) => {
                let pcm = resample_linear(
                    &audio.audio.audio,
                    audio.audio.sample_rate,
                    self.params.vonage_sample_rate,
                );
                (!pcm.is_empty()).then(|| SerializedFrame::Binary(pcm.into_owned()))
            }
            FrameEnum::OutputTransportMessage(message) => wire::json_text(&message.message),
            // Hang-up is done through the Vonage API.
            _ => None,
        }
    }

    fn deserialize(&mut self, data: WireData<'_>) -> Result<Deserialized, SerializerError> {
        match data {
            WireData::Binary(pcm) => Ok(wire::pcm_audio(
                pcm,
                self.params.vonage_sample_rate,
                self.params.sample_rate,
            )),
            WireData::Text(text) => match serde_json::from_str(text)? {
                VonageEvent::Dtmf(VonageDtmf::TopLevel { digit })
                | VonageEvent::Dtmf(VonageDtmf::Nested {
                    dtmf: DtmfIn { digit },
                }) => wire::dtmf_frame(&digit),
                VonageEvent::Connected
                | VonageEvent::Cleared
                | VonageEvent::Notify
                | VonageEvent::Unknown => Ok(Deserialized::default()),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::frames::*;
    use crate::serializers::testing::{decode, decode_binary, decode_text};

    // -----------------------------------------------------------------------
    // Constructor tests
    // -----------------------------------------------------------------------

    #[test]
    fn test_new_serializer_defaults() {
        let s = VonageFrameSerializer::new();
        assert_eq!(s.vonage_sample_rate(), 16000);
        assert_eq!(s.sample_rate(), 16000);
    }

    #[test]
    fn test_default_trait() {
        let s = VonageFrameSerializer::default();
        assert_eq!(s.vonage_sample_rate(), 16000);
        assert_eq!(s.sample_rate(), 16000);
    }

    #[test]
    fn test_with_params_serializer() {
        let params = VonageParams {
            vonage_sample_rate: 8000,
            sample_rate: 24000,
        };
        let s = VonageFrameSerializer::with_params(params);
        assert_eq!(s.vonage_sample_rate(), 8000);
        assert_eq!(s.sample_rate(), 24000);
    }

    // -----------------------------------------------------------------------
    // Deserialization: binary audio data
    // -----------------------------------------------------------------------

    fn make_serializer() -> VonageFrameSerializer {
        VonageFrameSerializer::new()
    }

    fn make_serializer_with_rates(vonage_rate: u32, pipeline_rate: u32) -> VonageFrameSerializer {
        VonageFrameSerializer::with_params(VonageParams {
            vonage_sample_rate: vonage_rate,
            sample_rate: pipeline_rate,
        })
    }

    #[test]
    fn test_deserialize_binary_audio_same_rate() {
        let mut serializer = make_serializer_with_rates(16000, 16000);

        // Create 160 samples of PCM at 16kHz (10ms of audio).
        let samples: Vec<i16> = (0..160).map(|i| (i * 100) as i16).collect();
        let pcm_bytes: Vec<u8> = samples.iter().flat_map(|s| s.to_le_bytes()).collect();

        let frame = decode_binary(&mut serializer, &pcm_bytes).unwrap();
        let audio = match &frame {
            FrameEnum::InputAudioRaw(inner) => inner,
            other => panic!("expected InputAudioRawFrame, got {other}"),
        };
        assert_eq!(audio.audio.sample_rate, 16000);
        assert_eq!(audio.audio.num_channels, 1);
        // Same rate: no resampling, same byte count.
        assert_eq!(audio.audio.audio.len(), pcm_bytes.len());
        assert_eq!(audio.audio.audio, pcm_bytes);
    }

    #[test]
    fn test_deserialize_binary_audio_with_resampling() {
        // Vonage at 8kHz, pipeline at 16kHz
        let mut serializer = make_serializer_with_rates(8000, 16000);

        // 80 PCM samples at 8kHz (10ms).
        let samples: Vec<i16> = (0..80).map(|i| (i * 100) as i16).collect();
        let pcm_bytes: Vec<u8> = samples.iter().flat_map(|s| s.to_le_bytes()).collect();

        let frame = decode_binary(&mut serializer, &pcm_bytes).unwrap();
        let audio = match &frame {
            FrameEnum::InputAudioRaw(inner) => inner,
            other => panic!("expected InputAudioRawFrame, got {other}"),
        };
        assert_eq!(audio.audio.sample_rate, 16000);
        assert_eq!(audio.audio.num_channels, 1);
        // 80 samples at 8kHz -> 160 samples at 16kHz -> 320 bytes.
        assert_eq!(audio.audio.audio.len(), 320);
    }

    #[test]
    fn test_deserialize_binary_audio_empty() {
        let mut serializer = make_serializer();
        let result = decode_binary(&mut serializer, &[]);
        assert!(result.is_none());
    }

    // -----------------------------------------------------------------------
    // Deserialization: JSON text events
    // -----------------------------------------------------------------------

    #[test]
    fn test_deserialize_websocket_connected() {
        let mut serializer = make_serializer();
        let json = r#"{"event":"websocket:connected","content-type":"audio/l16;rate=16000"}"#;
        let result = decode_text(&mut serializer, json);
        // Connected events return None (informational, just logged).
        assert!(result.is_none());
    }

    #[test]
    fn test_deserialize_websocket_cleared() {
        let mut serializer = make_serializer();
        let json = r#"{"event":"websocket:cleared"}"#;
        let result = decode_text(&mut serializer, json);
        assert!(result.is_none());
    }

    #[test]
    fn test_deserialize_websocket_notify() {
        let mut serializer = make_serializer();
        let json = r#"{"event":"websocket:notify","payload":{"key":"value"}}"#;
        let result = decode_text(&mut serializer, json);
        assert!(result.is_none());
    }

    #[test]
    fn test_deserialize_dtmf_top_level_digit() {
        let mut serializer = make_serializer();
        let json = r#"{"event":"websocket:dtmf","digit":"5"}"#;
        let frame = decode_text(&mut serializer, json).unwrap();
        let dtmf = match &frame {
            FrameEnum::InputDTMF(inner) => inner,
            other => panic!("expected InputDTMFFrame, got {other}"),
        };
        assert_eq!(dtmf.button, KeypadEntry::Five);
    }

    #[test]
    fn test_deserialize_dtmf_nested_digit() {
        let mut serializer = make_serializer();
        let json = r##"{"event":"websocket:dtmf","dtmf":{"digit":"#"}}"##;
        let frame = decode_text(&mut serializer, json).unwrap();
        let dtmf = match &frame {
            FrameEnum::InputDTMF(inner) => inner,
            other => panic!("expected InputDTMFFrame, got {other}"),
        };
        assert_eq!(dtmf.button, KeypadEntry::Pound);
    }

    #[test]
    fn test_deserialize_dtmf_invalid_digit() {
        let mut serializer = make_serializer();
        let json = r#"{"event":"websocket:dtmf","digit":"A"}"#;
        assert!(matches!(
            serializer.deserialize(WireData::Text(json)),
            Err(SerializerError::Dtmf(_))
        ));
    }

    #[test]
    fn test_deserialize_dtmf_no_digit() {
        let mut serializer = make_serializer();
        let json = r#"{"event":"websocket:dtmf"}"#;
        assert!(matches!(
            serializer.deserialize(WireData::Text(json)),
            Err(SerializerError::Json(_))
        ));
    }

    #[test]
    fn test_deserialize_unknown_event() {
        let mut serializer = make_serializer();
        let json = r#"{"event":"websocket:unknown"}"#;
        let result = decode_text(&mut serializer, json);
        assert!(result.is_none());
    }

    #[test]
    fn test_deserialize_invalid_json() {
        let mut serializer = make_serializer();
        // A text message is an event, never audio.
        assert!(matches!(
            serializer.deserialize(WireData::Text("not json at all")),
            Err(SerializerError::Json(_))
        ));
    }

    // -----------------------------------------------------------------------
    // Serialization tests
    // -----------------------------------------------------------------------

    #[test]
    fn test_serialize_interruption_frame() {
        let serializer = make_serializer();
        let frame = FrameEnum::from(InterruptionFrame::new());

        let result = serializer.serialize(&frame).unwrap();
        let text = match result {
            SerializedFrame::Text(t) => t,
            SerializedFrame::Binary(_) => panic!("expected text for interruption"),
        };

        let parsed: serde_json::Value = serde_json::from_str(&text).unwrap();
        assert_eq!(parsed["action"], "clear");
    }

    #[test]
    fn test_serialize_output_audio_same_rate() {
        let serializer = make_serializer_with_rates(16000, 16000);

        let samples: Vec<i16> = vec![0, 1000, -1000, 5000, -5000];
        let pcm: Vec<u8> = samples.iter().flat_map(|s| s.to_le_bytes()).collect();
        let frame = FrameEnum::from(OutputAudioRawFrame::new(pcm.clone(), 16000, 1));

        let result = serializer.serialize(&frame).unwrap();
        let binary = match result {
            SerializedFrame::Binary(b) => b,
            SerializedFrame::Text(_) => panic!("expected binary for audio"),
        };

        // Same rate: output should be identical to input PCM.
        assert_eq!(binary, pcm);
    }

    #[test]
    fn test_serialize_output_audio_with_resampling() {
        // Pipeline at 16kHz, Vonage at 8kHz
        let serializer = make_serializer_with_rates(8000, 16000);

        // Create 160 PCM samples at 16kHz (10ms of audio).
        let samples: Vec<i16> = (0..160).map(|i| (i * 100) as i16).collect();
        let pcm: Vec<u8> = samples.iter().flat_map(|s| s.to_le_bytes()).collect();
        let frame = FrameEnum::from(OutputAudioRawFrame::new(pcm, 16000, 1));

        let result = serializer.serialize(&frame).unwrap();
        let binary = match result {
            SerializedFrame::Binary(b) => b,
            SerializedFrame::Text(_) => panic!("expected binary for audio"),
        };

        // 160 samples at 16kHz -> 80 samples at 8kHz -> 160 bytes.
        assert_eq!(binary.len(), 160);
    }

    #[test]
    fn test_serialize_empty_audio_returns_none() {
        let serializer = make_serializer();
        let frame = FrameEnum::from(OutputAudioRawFrame::new(vec![], 16000, 1));

        let result = serializer.serialize(&frame);
        assert!(result.is_none());
    }

    #[test]
    fn test_serialize_output_transport_message() {
        let serializer = make_serializer();
        let msg = serde_json::json!({"action": "notify", "payload": {"key": "value"}});
        let frame = FrameEnum::from(OutputTransportMessageFrame::new(msg.clone()));

        let result = serializer.serialize(&frame).unwrap();
        let text = match result {
            SerializedFrame::Text(t) => t,
            SerializedFrame::Binary(_) => panic!("expected text for transport message"),
        };

        let parsed: serde_json::Value = serde_json::from_str(&text).unwrap();
        assert_eq!(parsed, msg);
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
    fn test_audio_roundtrip_same_rate() {
        // Serialize OutputAudioRawFrame -> binary, then deserialize back.
        // Using same rate so no resampling artifacts.
        let mut serializer = make_serializer_with_rates(16000, 16000);

        let original_samples: Vec<i16> = vec![0, 1000, -1000, 5000, -5000, 10000, -10000];
        let pcm: Vec<u8> = original_samples
            .iter()
            .flat_map(|s| s.to_le_bytes())
            .collect();
        let frame = FrameEnum::from(OutputAudioRawFrame::new(pcm.clone(), 16000, 1));

        let serialized = serializer.serialize(&frame).unwrap();
        assert!(matches!(serialized, SerializedFrame::Binary(_)));

        let deserialized = decode(&mut serializer, (&serialized).into()).unwrap();
        let audio = match &deserialized {
            FrameEnum::InputAudioRaw(inner) => inner,
            other => panic!("expected InputAudioRawFrame, got {other}"),
        };

        assert_eq!(audio.audio.sample_rate, 16000);
        assert_eq!(audio.audio.num_channels, 1);
        // PCM passthrough at same rate: exact match.
        assert_eq!(audio.audio.audio, pcm);
    }

    #[test]
    fn test_audio_roundtrip_with_resampling() {
        // Pipeline at 16kHz, Vonage at 8kHz.
        // Serialize: resample 16kHz -> 8kHz.
        // Deserialize: resample 8kHz -> 16kHz.
        let mut serializer = make_serializer_with_rates(8000, 16000);

        let original_samples: Vec<i16> = (0..160).map(|i| (i * 100) as i16).collect();
        let pcm: Vec<u8> = original_samples
            .iter()
            .flat_map(|s| s.to_le_bytes())
            .collect();
        let frame = FrameEnum::from(OutputAudioRawFrame::new(pcm, 16000, 1));

        // Serialize
        let serialized = serializer.serialize(&frame).unwrap();
        let bytes = match &serialized {
            SerializedFrame::Binary(b) => b.clone(),
            SerializedFrame::Text(_) => panic!("expected binary"),
        };

        // Verify serialized is at 8kHz (80 samples = 160 bytes).
        assert_eq!(bytes.len(), 160);

        // Deserialize
        let deserialized = decode_binary(&mut serializer, &bytes).unwrap();
        let audio = match &deserialized {
            FrameEnum::InputAudioRaw(inner) => inner,
            other => panic!("expected InputAudioRawFrame, got {other}"),
        };

        assert_eq!(audio.audio.sample_rate, 16000);
        assert_eq!(audio.audio.num_channels, 1);
        // 80 samples at 8kHz -> 160 samples at 16kHz -> 320 bytes.
        assert_eq!(audio.audio.audio.len(), 320);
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
    // Edge cases
    // -----------------------------------------------------------------------

    #[test]
    fn test_deserialize_non_utf8_binary_as_audio() {
        // Non-UTF8 binary data should be treated as audio.
        let mut serializer = make_serializer();
        // Construct valid PCM (4 bytes = 2 samples minimum for resampling).
        let pcm_data: Vec<u8> = vec![0x00, 0x01, 0xFF, 0x7F]; // two 16-bit samples
        let result = decode_binary(&mut serializer, &pcm_data);
        assert!(result.is_some());
        assert!(matches!(&result.unwrap(), FrameEnum::InputAudioRaw(_)));
    }

    #[test]
    fn test_serialize_output_audio_preserves_pcm_data() {
        // Verify that serialized binary is exactly the PCM data when same rate.
        let serializer = make_serializer_with_rates(16000, 16000);

        let original: Vec<u8> = vec![0x01, 0x00, 0xFF, 0x7F, 0x00, 0x80, 0xAB, 0xCD];
        let frame = FrameEnum::from(OutputAudioRawFrame::new(original.clone(), 16000, 1));

        let result = serializer.serialize(&frame).unwrap();
        let binary = match result {
            SerializedFrame::Binary(b) => b,
            SerializedFrame::Text(_) => panic!("expected binary"),
        };

        assert_eq!(binary, original);
    }

    #[test]
    fn binary_audio_that_reads_as_json_is_still_audio() {
        let mut serializer = make_serializer();
        // Two samples whose bytes spell the JSON number 1234.
        let frame = decode_binary(&mut serializer, b"1234").unwrap();
        let audio = match &frame {
            FrameEnum::InputAudioRaw(inner) => inner,
            other => panic!("expected InputAudioRawFrame, got {other}"),
        };
        assert_eq!(audio.audio.audio, b"1234");
    }

    #[test]
    fn degenerate_audio_is_dropped_without_panicking() {
        let pcm: Vec<u8> = [i16::MIN, i16::MAX, 0, 1]
            .iter()
            .flat_map(|s| s.to_le_bytes())
            .collect();

        // A frame that claims a zero sample rate carries no audio.
        let serializer = make_serializer();
        let frame = FrameEnum::from(OutputAudioRawFrame::new(pcm.clone(), 0, 1));
        assert!(serializer.serialize(&frame).is_none());

        // Neither side of the conversion may be zero.
        let mut zero_pipeline = make_serializer_with_rates(16000, 0);
        assert!(decode_binary(&mut zero_pipeline, &pcm).is_none());
        let mut zero_wire = make_serializer_with_rates(0, 16000);
        assert!(decode_binary(&mut zero_wire, &pcm).is_none());
        let frame = FrameEnum::from(OutputAudioRawFrame::new(pcm.clone(), 16000, 1));
        assert!(zero_wire.serialize(&frame).is_none());

        // A trailing half sample is discarded.
        let mut serializer = make_serializer();
        let frame = decode_binary(&mut serializer, &pcm[..5]).unwrap();
        let audio = match &frame {
            FrameEnum::InputAudioRaw(inner) => inner,
            other => panic!("expected InputAudioRawFrame, got {other}"),
        };
        assert_eq!(audio.audio.audio, &pcm[..4]);
        assert!(decode_binary(&mut serializer, &pcm[..1]).is_none());
    }

    #[test]
    fn interruption_clears_the_playback_buffer() {
        let serializer = make_serializer();
        assert_eq!(
            serializer.serialize(&InterruptionFrame::new().into()),
            Some(SerializedFrame::Text(r#"{"action":"clear"}"#.to_string()))
        );
    }
}
