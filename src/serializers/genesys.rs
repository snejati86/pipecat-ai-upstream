// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! Genesys Cloud AudioHook WebSocket frame serializer.
//!
//! Handles the Genesys Cloud AudioHook protocol, converting between Genesys's
//! raw 16-bit linear PCM audio and Pipecat's pipeline format.
//!
//! # Genesys Cloud AudioHook Protocol
//!
//! Genesys sends two types of WebSocket messages:
//!
//! - **Binary**: Raw 16-bit linear PCM audio (mono, typically 8kHz or 16kHz)
//! - **Text (JSON)**: Protocol lifecycle and control messages with a `"type"` field:
//!   - `open` - Session opened, contains session parameters and media format
//!   - `close` - Session closing, contains reason
//!   - `ping` - Keepalive probe
//!   - `update` - Control updates including DTMF events
//!   - `pause` - Request to pause audio streaming
//!   - `resume` - Request to resume audio streaming
//!   - `disconnect` - Immediate disconnection signal
//!
//! The serializer sends outgoing messages as:
//!
//! - **Binary**: Raw 16-bit linear PCM audio bytes
//! - **Text (JSON)**: `opened` response, `closed` response, `pong` keepalive,
//!   or custom JSON commands from `OutputTransportMessageFrame`
//!
//! `open`, `close` and `ping` are answered through
//! [`Deserialized::replies`]; the session writes those back to Genesys.
//!
//! # Audio Conversion
//!
//! Like Vonage, Genesys uses raw PCM (not mu-law), so no codec conversion is
//! needed. Only sample rate conversion is performed when the Genesys sample
//! rate differs from the pipeline sample rate.
//!
//! Ref docs: <https://developer.genesys.cloud/devapps/audiohook>

use serde::{Deserialize, Serialize};
use serde_json::json;
use tracing::debug;

use super::wire;
use crate::audio::codec::resample_linear;
use crate::frames::{FrameEnum, InputTransportMessageFrame};
use crate::serializers::{
    Deserialized, FrameSerializer, SerializedFrame, SerializerError, WireData,
};

/// Protocol version for the Genesys AudioHook protocol.
const PROTOCOL_VERSION: &str = "2";

/// A JSON message Genesys sends as a text message.
#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
enum GenesysMessage {
    Open {
        #[serde(default)]
        id: Option<String>,
        #[serde(default)]
        parameters: Option<OpenParameters>,
    },
    Close {
        #[serde(default)]
        id: Option<String>,
        #[serde(default)]
        parameters: CloseParameters,
    },
    Ping {
        #[serde(default)]
        id: Option<String>,
    },
    Update {
        #[serde(default)]
        parameters: UpdateParameters,
    },
    Pause,
    Resume,
    Disconnect,
    #[serde(other)]
    Unknown,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct OpenParameters {
    #[serde(default)]
    organization_id: Option<String>,
    #[serde(default)]
    conversation_id: Option<String>,
}

#[derive(Deserialize, Default)]
struct CloseParameters {
    #[serde(default)]
    reason: Option<String>,
}

#[derive(Deserialize, Default)]
struct UpdateParameters {
    #[serde(default)]
    dtmf: Option<GenesysDtmf>,
}

#[derive(Deserialize)]
struct GenesysDtmf {
    #[serde(default)]
    digit: Option<String>,
}

/// A protocol response sent to Genesys: `opened`, `closed` or `pong`.
#[derive(Serialize)]
struct GenesysReply<'a> {
    version: &'static str,
    id: &'a str,
    #[serde(rename = "type")]
    kind: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    parameters: Option<OpenedParameters>,
}

/// Parameters of the `opened` response.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct OpenedParameters {
    start_paused: bool,
    media: [MediaFormat; 1],
}

/// A media format accepted from Genesys.
#[derive(Serialize)]
struct MediaFormat {
    #[serde(rename = "type")]
    kind: &'static str,
    format: &'static str,
    channels: [&'static str; 1],
    rate: u32,
}

/// Configuration parameters for the Genesys serializer.
#[derive(Debug, Clone)]
pub struct GenesysParams {
    /// Sample rate used by Genesys (default 8000 Hz).
    /// Common values: 8000, 16000 Hz.
    pub genesys_sample_rate: u32,
    /// Pipeline sample rate for input/output audio.
    pub sample_rate: u32,
}

impl Default for GenesysParams {
    fn default() -> Self {
        Self {
            genesys_sample_rate: 8000,
            sample_rate: 16000,
        }
    }
}

/// Frame serializer for the Genesys Cloud AudioHook WebSocket protocol.
///
/// Converts between Pipecat pipeline frames and the Genesys AudioHook
/// wire format. Audio is transmitted as raw 16-bit linear PCM bytes
/// (binary WebSocket frames) and resampled between Genesys's rate and the
/// pipeline rate when they differ. JSON messages handle session lifecycle
/// and control events.
///
/// # Usage
///
/// ```
/// use pipecat::serializers::genesys::{GenesysFrameSerializer, GenesysParams};
///
/// // Default: Genesys at 8kHz, pipeline at 16kHz
/// let serializer = GenesysFrameSerializer::new();
///
/// // Custom rates
/// let serializer = GenesysFrameSerializer::with_params(GenesysParams {
///     genesys_sample_rate: 16000,
///     sample_rate: 24000,
/// });
/// ```
#[derive(Debug)]
pub struct GenesysFrameSerializer {
    /// Configuration parameters.
    params: GenesysParams,
    /// Session ID tracked from the open event.
    session_id: Option<String>,
}

impl GenesysFrameSerializer {
    /// Create a new Genesys frame serializer with default parameters.
    ///
    /// Defaults: `genesys_sample_rate` = 8000 Hz, `sample_rate` = 16000 Hz.
    pub fn new() -> Self {
        Self::with_params(GenesysParams::default())
    }

    /// Create a new Genesys frame serializer with custom parameters.
    pub fn with_params(params: GenesysParams) -> Self {
        Self {
            params,
            session_id: None,
        }
    }

    /// Get the Genesys-side sample rate.
    pub fn genesys_sample_rate(&self) -> u32 {
        self.params.genesys_sample_rate
    }

    /// Get the pipeline-side sample rate.
    pub fn sample_rate(&self) -> u32 {
        self.params.sample_rate
    }

    /// Get the current session ID, if set.
    pub fn session_id(&self) -> Option<&str> {
        self.session_id.as_deref()
    }

    /// Set the session ID (useful for testing or pre-configuration).
    pub fn set_session_id(&mut self, id: String) {
        self.session_id = Some(id);
    }

    /// A protocol response addressed to `session_id`.
    fn reply(
        session_id: &str,
        kind: &'static str,
        parameters: Option<OpenedParameters>,
    ) -> Option<SerializedFrame> {
        wire::json_text(&GenesysReply {
            version: PROTOCOL_VERSION,
            id: session_id,
            kind,
            parameters,
        })
    }

    /// A lifecycle event for the pipeline, tagged with the session it belongs to.
    fn lifecycle_frame(&self, kind: &'static str) -> Deserialized {
        Deserialized::frame(InputTransportMessageFrame::new(json!({
            "type": kind,
            "session_id": self.session_id,
        })))
    }

    fn deserialize_message(
        &mut self,
        message: GenesysMessage,
    ) -> Result<Deserialized, SerializerError> {
        Ok(match message {
            GenesysMessage::Open { id, parameters } => {
                if id.is_some() {
                    self.session_id = id;
                }
                let session_id = self.session_id.as_deref().unwrap_or_default();
                debug!(session_id, "Genesys: session opened");
                let opened = OpenedParameters {
                    start_paused: false,
                    media: [MediaFormat {
                        kind: "audio",
                        format: "PCML",
                        channels: ["external"],
                        rate: self.params.genesys_sample_rate,
                    }],
                };
                Deserialized::frame(InputTransportMessageFrame::new(json!({
                    "type": "genesys_open",
                    "session_id": session_id,
                    "parameters": parameters.map(|p| json!({
                        "organization_id": p.organization_id,
                        "conversation_id": p.conversation_id,
                    })),
                })))
                .with_replies(Self::reply(session_id, "opened", Some(opened)))
            }
            GenesysMessage::Close { id, parameters } => {
                let session_id = id
                    .as_deref()
                    .or(self.session_id.as_deref())
                    .unwrap_or_default();
                debug!(session_id, "Genesys: session closing");
                Deserialized::frame(InputTransportMessageFrame::new(json!({
                    "type": "genesys_close",
                    "session_id": session_id,
                    "reason": parameters.reason,
                })))
                .with_replies(Self::reply(session_id, "closed", None))
            }
            GenesysMessage::Ping { id } => {
                let session_id = id
                    .as_deref()
                    .or(self.session_id.as_deref())
                    .unwrap_or_default();
                Deserialized::default().with_replies(Self::reply(session_id, "pong", None))
            }
            GenesysMessage::Update { parameters } => {
                match parameters.dtmf.and_then(|dtmf| dtmf.digit) {
                    Some(digit) => wire::dtmf_frame(&digit)?,
                    None => self.lifecycle_frame("genesys_update"),
                }
            }
            GenesysMessage::Pause => self.lifecycle_frame("genesys_pause"),
            GenesysMessage::Resume => self.lifecycle_frame("genesys_resume"),
            GenesysMessage::Disconnect => self.lifecycle_frame("genesys_disconnect"),
            GenesysMessage::Unknown => Deserialized::default(),
        })
    }
}

impl Default for GenesysFrameSerializer {
    fn default() -> Self {
        Self::new()
    }
}

impl FrameSerializer for GenesysFrameSerializer {
    fn serialize(&self, frame: &FrameEnum) -> Option<SerializedFrame> {
        match frame {
            FrameEnum::OutputAudioRaw(audio) => {
                let pcm = resample_linear(
                    &audio.audio.audio,
                    audio.audio.sample_rate,
                    self.params.genesys_sample_rate,
                );
                (!pcm.is_empty()).then(|| SerializedFrame::Binary(pcm.into_owned()))
            }
            FrameEnum::OutputTransportMessage(message) => wire::json_text(&message.message),
            // AudioHook has no command to clear queued audio, and the session
            // lifecycle is driven by Genesys.
            _ => None,
        }
    }

    fn deserialize(&mut self, data: WireData<'_>) -> Result<Deserialized, SerializerError> {
        match data {
            WireData::Binary(pcm) => Ok(wire::pcm_audio(
                pcm,
                self.params.genesys_sample_rate,
                self.params.sample_rate,
            )),
            WireData::Text(text) => self.deserialize_message(serde_json::from_str(text)?),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::frames::*;
    use crate::serializers::testing::{decode, decode_binary, decode_text};

    /// Decode a message into its frames and protocol replies.
    fn decode_all(
        serializer: &mut GenesysFrameSerializer,
        data: WireData<'_>,
    ) -> (Vec<FrameEnum>, Vec<SerializedFrame>) {
        let decoded = serializer.deserialize(data).expect("message should decode");
        (decoded.frames, decoded.replies)
    }

    // -----------------------------------------------------------------------
    // Constructor tests
    // -----------------------------------------------------------------------

    #[test]
    fn test_new_serializer_defaults() {
        let s = GenesysFrameSerializer::new();
        assert_eq!(s.genesys_sample_rate(), 8000);
        assert_eq!(s.sample_rate(), 16000);
        assert!(s.session_id().is_none());
    }

    #[test]
    fn test_default_trait() {
        let s = GenesysFrameSerializer::default();
        assert_eq!(s.genesys_sample_rate(), 8000);
        assert_eq!(s.sample_rate(), 16000);
    }

    #[test]
    fn test_with_params_serializer() {
        let params = GenesysParams {
            genesys_sample_rate: 16000,
            sample_rate: 24000,
        };
        let s = GenesysFrameSerializer::with_params(params);
        assert_eq!(s.genesys_sample_rate(), 16000);
        assert_eq!(s.sample_rate(), 24000);
    }

    #[test]
    fn test_set_session_id() {
        let mut s = GenesysFrameSerializer::new();
        assert!(s.session_id().is_none());
        s.set_session_id("test-session-123".to_string());
        assert_eq!(s.session_id(), Some("test-session-123"));
    }

    #[test]
    fn test_genesys_params_default() {
        let params = GenesysParams::default();
        assert_eq!(params.genesys_sample_rate, 8000);
        assert_eq!(params.sample_rate, 16000);
    }

    // -----------------------------------------------------------------------
    // Helper constructors
    // -----------------------------------------------------------------------

    fn make_serializer() -> GenesysFrameSerializer {
        GenesysFrameSerializer::new()
    }

    fn make_serializer_with_rates(genesys_rate: u32, pipeline_rate: u32) -> GenesysFrameSerializer {
        GenesysFrameSerializer::with_params(GenesysParams {
            genesys_sample_rate: genesys_rate,
            sample_rate: pipeline_rate,
        })
    }

    fn make_serializer_with_session(session_id: &str) -> GenesysFrameSerializer {
        let mut s = GenesysFrameSerializer::new();
        s.set_session_id(session_id.to_string());
        s
    }

    // -----------------------------------------------------------------------
    // Deserialization: open event
    // -----------------------------------------------------------------------

    #[test]
    fn test_deserialize_open_event_trait() {
        let mut serializer = make_serializer();
        let json = r#"{"version":"2","id":"session-abc","type":"open","position":"start","parameters":{"organizationId":"org-1","conversationId":"conv-1","participant":{"id":"part-1"},"media":[{"type":"audio","format":"PCMU","channels":["external"],"rate":8000}]}}"#;
        let (frames, _) = decode_all(&mut serializer, WireData::Text(json));
        let msg = match &frames[..] {
            [FrameEnum::InputTransportMessage(inner)] => inner,
            other => panic!("expected one InputTransportMessageFrame, got {other:?}"),
        };
        assert_eq!(
            msg.message,
            serde_json::json!({
                "type": "genesys_open",
                "session_id": "session-abc",
                "parameters": {"organization_id": "org-1", "conversation_id": "conv-1"},
            })
        );
    }

    #[test]
    fn test_deserialize_open_event_with_responses() {
        let mut serializer = make_serializer();
        let json = r#"{"version":"2","id":"session-abc","type":"open","parameters":{"organizationId":"org-1","conversationId":"conv-1","media":[{"type":"audio","format":"PCMU","channels":["external"],"rate":8000}]}}"#;
        let (frames, responses) = decode_all(&mut serializer, WireData::Text(json));

        // Should produce a frame and an "opened" response.
        assert_eq!(frames.len(), 1);
        assert_eq!(responses.len(), 1);

        // Verify the frame.
        let msg = match &frames[0] {
            FrameEnum::InputTransportMessage(f) => f,
            other => panic!("expected InputTransportMessageFrame, got {other}"),
        };
        assert_eq!(msg.message["type"], "genesys_open");

        // Verify the "opened" response.
        let resp_text = match &responses[0] {
            SerializedFrame::Text(t) => t.clone(),
            SerializedFrame::Binary(_) => panic!("expected text response"),
        };
        let parsed: serde_json::Value = serde_json::from_str(&resp_text).unwrap();
        assert_eq!(parsed["type"], "opened");
        assert_eq!(parsed["version"], "2");
        assert_eq!(parsed["id"], "session-abc");
        assert_eq!(parsed["parameters"]["startPaused"], false);

        // Session ID should be tracked.
        assert_eq!(serializer.session_id(), Some("session-abc"));
    }

    #[test]
    fn test_deserialize_open_event_no_id() {
        let mut serializer = make_serializer();
        let json = r#"{"version":"2","type":"open","parameters":{}}"#;
        let (frames, responses) = decode_all(&mut serializer, WireData::Text(json));

        assert_eq!(frames.len(), 1);
        assert_eq!(responses.len(), 1);

        let msg = match &frames[0] {
            FrameEnum::InputTransportMessage(f) => f,
            other => panic!("expected InputTransportMessageFrame, got {other}"),
        };
        assert_eq!(msg.message["type"], "genesys_open");
    }

    // -----------------------------------------------------------------------
    // Deserialization: close event
    // -----------------------------------------------------------------------

    #[test]
    fn test_deserialize_close_event_trait() {
        let mut serializer = make_serializer_with_session("session-xyz");
        let json =
            r#"{"version":"2","id":"session-xyz","type":"close","parameters":{"reason":"end"}}"#;
        let (frames, _) = decode_all(&mut serializer, WireData::Text(json));
        let msg = match &frames[..] {
            [FrameEnum::InputTransportMessage(inner)] => inner,
            other => panic!("expected one InputTransportMessageFrame, got {other:?}"),
        };
        assert_eq!(msg.message["type"], "genesys_close");
        assert_eq!(msg.message["session_id"], "session-xyz");
        assert_eq!(msg.message["reason"], "end");
    }

    #[test]
    fn test_deserialize_close_event_with_responses() {
        let mut serializer = make_serializer();
        serializer.set_session_id("session-xyz".to_string());

        let json =
            r#"{"version":"2","id":"session-xyz","type":"close","parameters":{"reason":"end"}}"#;
        let (frames, responses) = decode_all(&mut serializer, WireData::Text(json));

        assert_eq!(frames.len(), 1);
        assert_eq!(responses.len(), 1);

        let msg = match &frames[0] {
            FrameEnum::InputTransportMessage(f) => f,
            other => panic!("expected InputTransportMessageFrame, got {other}"),
        };
        assert_eq!(msg.message["type"], "genesys_close");
        assert_eq!(msg.message["reason"], "end");

        // Verify the "closed" response.
        let resp_text = match &responses[0] {
            SerializedFrame::Text(t) => t.clone(),
            SerializedFrame::Binary(_) => panic!("expected text response"),
        };
        let parsed: serde_json::Value = serde_json::from_str(&resp_text).unwrap();
        assert_eq!(parsed["type"], "closed");
        assert_eq!(parsed["id"], "session-xyz");
    }

    #[test]
    fn test_deserialize_close_event_no_reason() {
        let mut serializer = make_serializer();
        let json = r#"{"version":"2","id":"s1","type":"close","parameters":{}}"#;
        let (frames, _) = decode_all(&mut serializer, WireData::Text(json));
        let msg = match &frames[..] {
            [FrameEnum::InputTransportMessage(inner)] => inner,
            other => panic!("expected one InputTransportMessageFrame, got {other:?}"),
        };
        assert_eq!(msg.message["type"], "genesys_close");
        assert!(msg.message["reason"].is_null());
    }

    // -----------------------------------------------------------------------
    // Deserialization: ping/pong keepalive
    // -----------------------------------------------------------------------

    #[test]
    fn test_deserialize_ping_with_responses() {
        let mut serializer = make_serializer();
        serializer.set_session_id("session-1".to_string());

        let json = r#"{"version":"2","id":"session-1","type":"ping"}"#;
        let (frames, responses) = decode_all(&mut serializer, WireData::Text(json));

        // Ping produces no pipeline frames, only a pong response.
        assert!(frames.is_empty());
        assert_eq!(responses.len(), 1);

        let resp_text = match &responses[0] {
            SerializedFrame::Text(t) => t.clone(),
            SerializedFrame::Binary(_) => panic!("expected text response"),
        };
        let parsed: serde_json::Value = serde_json::from_str(&resp_text).unwrap();
        assert_eq!(parsed["type"], "pong");
        assert_eq!(parsed["version"], "2");
        assert_eq!(parsed["id"], "session-1");
    }

    // -----------------------------------------------------------------------
    // Deserialization: DTMF (update event)
    // -----------------------------------------------------------------------

    #[test]
    fn test_deserialize_dtmf_update() {
        let mut serializer = make_serializer();
        let json = r#"{"version":"2","id":"s1","type":"update","parameters":{"dtmf":{"digit":"5","durationMs":250}}}"#;
        let frame = decode_text(&mut serializer, json).unwrap();
        let dtmf = match &frame {
            FrameEnum::InputDTMF(inner) => inner,
            other => panic!("expected InputDTMFFrame, got {other}"),
        };
        assert_eq!(dtmf.button, KeypadEntry::Five);
    }

    #[test]
    fn test_deserialize_dtmf_invalid_digit() {
        let mut serializer = make_serializer();
        let json =
            r#"{"version":"2","id":"s1","type":"update","parameters":{"dtmf":{"digit":"A"}}}"#;
        assert!(matches!(
            serializer.deserialize(WireData::Text(json)),
            Err(SerializerError::Dtmf(_))
        ));
    }

    #[test]
    fn test_deserialize_dtmf_no_digit_field() {
        let mut serializer = make_serializer();
        let json = r#"{"version":"2","id":"s1","type":"update","parameters":{"dtmf":{}}}"#;
        // No digit field -- falls through to non-DTMF update.
        let frame = decode_text(&mut serializer, json).unwrap();
        let msg = match &frame {
            FrameEnum::InputTransportMessage(inner) => inner,
            other => panic!("expected InputTransportMessageFrame, got {other}"),
        };
        assert_eq!(msg.message["type"], "genesys_update");
    }

    #[test]
    fn test_deserialize_dtmf_with_responses() {
        let mut serializer = make_serializer();
        let json = r#"{"version":"2","id":"s1","type":"update","parameters":{"dtmf":{"digit":"9","durationMs":200}}}"#;
        let (frames, responses) = decode_all(&mut serializer, WireData::Text(json));

        assert_eq!(frames.len(), 1);
        assert!(responses.is_empty());
        let dtmf = match &frames[0] {
            FrameEnum::InputDTMF(f) => f,
            other => panic!("expected InputDTMFFrame, got {other}"),
        };
        assert_eq!(dtmf.button, KeypadEntry::Nine);
    }

    // -----------------------------------------------------------------------
    // Deserialization: pause / resume / disconnect
    // -----------------------------------------------------------------------

    #[test]
    fn test_deserialize_pause_event() {
        let mut serializer = make_serializer_with_session("s1");
        let json = r#"{"version":"2","id":"s1","type":"pause"}"#;
        let frame = decode_text(&mut serializer, json).unwrap();
        let msg = match &frame {
            FrameEnum::InputTransportMessage(inner) => inner,
            other => panic!("expected InputTransportMessageFrame, got {other}"),
        };
        assert_eq!(msg.message["type"], "genesys_pause");
    }

    #[test]
    fn test_deserialize_resume_event() {
        let mut serializer = make_serializer_with_session("s1");
        let json = r#"{"version":"2","id":"s1","type":"resume"}"#;
        let frame = decode_text(&mut serializer, json).unwrap();
        let msg = match &frame {
            FrameEnum::InputTransportMessage(inner) => inner,
            other => panic!("expected InputTransportMessageFrame, got {other}"),
        };
        assert_eq!(msg.message["type"], "genesys_resume");
    }

    #[test]
    fn test_deserialize_disconnect_event() {
        let mut serializer = make_serializer_with_session("s1");
        let json = r#"{"version":"2","id":"s1","type":"disconnect"}"#;
        let frame = decode_text(&mut serializer, json).unwrap();
        let msg = match &frame {
            FrameEnum::InputTransportMessage(inner) => inner,
            other => panic!("expected InputTransportMessageFrame, got {other}"),
        };
        assert_eq!(msg.message["type"], "genesys_disconnect");
    }

    // -----------------------------------------------------------------------
    // Deserialization: binary audio data
    // -----------------------------------------------------------------------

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
        assert_eq!(audio.audio.audio.len(), pcm_bytes.len());
        assert_eq!(audio.audio.audio, pcm_bytes);
    }

    #[test]
    fn test_deserialize_binary_audio_with_resampling() {
        // Genesys at 8kHz, pipeline at 16kHz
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
    // Deserialization: unknown / malformed events
    // -----------------------------------------------------------------------

    #[test]
    fn test_deserialize_unknown_event() {
        let mut serializer = make_serializer();
        let json = r#"{"version":"2","id":"s1","type":"unknown_event"}"#;
        let result = decode_text(&mut serializer, json);
        assert!(result.is_none());
    }

    #[test]
    fn test_deserialize_invalid_json_treated_as_audio() {
        let mut serializer = make_serializer();
        // A text message is a protocol message, never audio.
        assert!(matches!(
            serializer.deserialize(WireData::Text("not json at all")),
            Err(SerializerError::Json(_))
        ));
    }

    #[test]
    fn test_deserialize_empty_json_object() {
        let mut serializer = make_serializer();
        assert!(matches!(
            serializer.deserialize(WireData::Text("{}")),
            Err(SerializerError::Json(_))
        ));
    }

    #[test]
    fn test_deserialize_json_missing_type() {
        let mut serializer = make_serializer();
        let json = r#"{"version":"2","id":"s1"}"#;
        assert!(matches!(
            serializer.deserialize(WireData::Text(json)),
            Err(SerializerError::Json(_))
        ));
    }

    // -----------------------------------------------------------------------
    // Serialization tests
    // -----------------------------------------------------------------------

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
        // Pipeline at 16kHz, Genesys at 8kHz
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
    fn test_serialize_interruption_frame_returns_none() {
        let serializer = make_serializer();
        let frame = FrameEnum::from(InterruptionFrame::new());

        let result = serializer.serialize(&frame);
        // Genesys does not have a clear-audio action; interruptions return None.
        assert!(result.is_none());
    }

    #[test]
    fn test_serialize_output_transport_message() {
        let serializer = make_serializer();
        let msg = serde_json::json!({"action": "custom", "payload": {"key": "value"}});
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
    // Roundtrip tests
    // -----------------------------------------------------------------------

    #[test]
    fn test_audio_roundtrip_same_rate() {
        // Serialize OutputAudioRawFrame -> binary, then deserialize back.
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
        // Pipeline at 16kHz, Genesys at 8kHz.
        let mut serializer = make_serializer_with_rates(8000, 16000);

        let original_samples: Vec<i16> = (0..160).map(|i| (i * 100) as i16).collect();
        let pcm: Vec<u8> = original_samples
            .iter()
            .flat_map(|s| s.to_le_bytes())
            .collect();
        let frame = FrameEnum::from(OutputAudioRawFrame::new(pcm, 16000, 1));

        // Serialize.
        let serialized = serializer.serialize(&frame).unwrap();
        let bytes = match &serialized {
            SerializedFrame::Binary(b) => b.clone(),
            SerializedFrame::Text(_) => panic!("expected binary"),
        };

        // Verify serialized is at 8kHz (80 samples = 160 bytes).
        assert_eq!(bytes.len(), 160);

        // Deserialize.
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
    // Session ID management
    // -----------------------------------------------------------------------

    #[test]
    fn test_session_id_tracked_from_open() {
        let mut serializer = make_serializer();
        assert!(serializer.session_id().is_none());

        let json = r#"{"version":"2","id":"new-session-id","type":"open","parameters":{}}"#;
        let (_frames, _responses) = decode_all(&mut serializer, WireData::Text(json));

        assert_eq!(serializer.session_id(), Some("new-session-id"));
    }

    #[test]
    fn test_session_id_used_in_close_response() {
        let mut serializer = make_serializer();
        // First open to set session ID.
        let open = r#"{"version":"2","id":"sess-42","type":"open","parameters":{}}"#;
        decode_all(&mut serializer, WireData::Text(open));

        // Now close using the tracked session ID.
        let close =
            r#"{"version":"2","id":"sess-42","type":"close","parameters":{"reason":"completed"}}"#;
        let (_frames, responses) = decode_all(&mut serializer, WireData::Text(close));

        assert_eq!(responses.len(), 1);
        let resp_text = match &responses[0] {
            SerializedFrame::Text(t) => t.clone(),
            SerializedFrame::Binary(_) => panic!("expected text"),
        };
        let parsed: serde_json::Value = serde_json::from_str(&resp_text).unwrap();
        assert_eq!(parsed["id"], "sess-42");
        assert_eq!(parsed["type"], "closed");
    }

    #[test]
    fn test_session_id_used_in_pong_response() {
        let mut serializer = make_serializer();
        serializer.set_session_id("sess-ping".to_string());

        let json = r#"{"version":"2","id":"sess-ping","type":"ping"}"#;
        let (_frames, responses) = decode_all(&mut serializer, WireData::Text(json));

        assert_eq!(responses.len(), 1);
        let resp_text = match &responses[0] {
            SerializedFrame::Text(t) => t.clone(),
            SerializedFrame::Binary(_) => panic!("expected text"),
        };
        let parsed: serde_json::Value = serde_json::from_str(&resp_text).unwrap();
        assert_eq!(parsed["id"], "sess-ping");
        assert_eq!(parsed["type"], "pong");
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
    fn test_deserialize_with_responses_binary_audio() {
        let mut serializer = make_serializer_with_rates(16000, 16000);

        let samples: Vec<i16> = vec![100, 200, 300, 400];
        let pcm_bytes: Vec<u8> = samples.iter().flat_map(|s| s.to_le_bytes()).collect();

        let (frames, responses) = decode_all(&mut serializer, WireData::Binary(&pcm_bytes));
        assert_eq!(frames.len(), 1);
        assert!(responses.is_empty());

        let audio = match &frames[0] {
            FrameEnum::InputAudioRaw(f) => f,
            other => panic!("expected InputAudioRawFrame, got {other}"),
        };
        assert_eq!(audio.audio.sample_rate, 16000);
        assert_eq!(audio.audio.audio, pcm_bytes);
    }

    #[test]
    fn test_deserialize_with_responses_empty_data() {
        let mut serializer = make_serializer();
        let (frames, responses) = decode_all(&mut serializer, WireData::Binary(&[]));
        assert!(frames.is_empty());
        assert!(responses.is_empty());
    }

    #[test]
    fn test_opened_response_sample_rate_matches_config() {
        // The opened response reflects the configured Genesys sample rate.
        let mut serializer = make_serializer_with_rates(16000, 24000);
        let open = r#"{"version":"2","id":"s1","type":"open","parameters":{}}"#;
        let (_frames, responses) = decode_all(&mut serializer, WireData::Text(open));
        let SerializedFrame::Text(resp) = &responses[0] else {
            panic!("expected text response");
        };
        let parsed: serde_json::Value = serde_json::from_str(resp).unwrap();
        assert_eq!(parsed["parameters"]["media"][0]["rate"], 16000);
    }

    #[test]
    fn test_update_event_without_dtmf() {
        let mut serializer = make_serializer();
        let json = r#"{"version":"2","id":"s1","type":"update","parameters":{}}"#;
        let frame = decode_text(&mut serializer, json).unwrap();
        let msg = match &frame {
            FrameEnum::InputTransportMessage(inner) => inner,
            other => panic!("expected InputTransportMessageFrame, got {other}"),
        };
        assert_eq!(msg.message["type"], "genesys_update");
    }

    #[test]
    fn test_debug_impl() {
        let serializer = GenesysFrameSerializer::new();
        let debug_str = format!("{:?}", serializer);
        assert!(debug_str.contains("GenesysFrameSerializer"));
    }

    #[test]
    fn test_genesys_params_clone() {
        let params = GenesysParams {
            genesys_sample_rate: 16000,
            sample_rate: 24000,
        };
        let cloned = params.clone();
        assert_eq!(cloned.genesys_sample_rate, 16000);
        assert_eq!(cloned.sample_rate, 24000);
    }

    #[test]
    fn protocol_replies_are_wire_exact() {
        let mut serializer = make_serializer();
        let text = |reply: &str| vec![SerializedFrame::Text(reply.to_string())];

        let open = r#"{"version":"2","id":"sess","type":"open","parameters":{}}"#;
        let (_, replies) = decode_all(&mut serializer, WireData::Text(open));
        assert_eq!(
            replies,
            text(
                r#"{"version":"2","id":"sess","type":"opened","parameters":{"startPaused":false,"media":[{"type":"audio","format":"PCML","channels":["external"],"rate":8000}]}}"#
            )
        );

        let ping = r#"{"version":"2","id":"sess","type":"ping"}"#;
        let (frames, replies) = decode_all(&mut serializer, WireData::Text(ping));
        assert!(frames.is_empty());
        assert_eq!(
            replies,
            text(r#"{"version":"2","id":"sess","type":"pong"}"#)
        );

        let close = r#"{"version":"2","id":"sess","type":"close","parameters":{"reason":"end"}}"#;
        let (_, replies) = decode_all(&mut serializer, WireData::Text(close));
        assert_eq!(
            replies,
            text(r#"{"version":"2","id":"sess","type":"closed"}"#)
        );
    }

    #[test]
    fn a_ping_without_an_id_is_answered_for_the_open_session() {
        let mut serializer = make_serializer_with_session("sess-7");
        let (_, replies) = decode_all(&mut serializer, WireData::Text(r#"{"type":"ping"}"#));
        assert_eq!(
            replies,
            vec![SerializedFrame::Text(
                r#"{"version":"2","id":"sess-7","type":"pong"}"#.to_string()
            )]
        );
    }

    #[test]
    fn binary_audio_that_reads_as_json_is_still_audio() {
        let mut serializer = make_serializer_with_rates(16000, 16000);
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
        let mut zero_pipeline = make_serializer_with_rates(8000, 0);
        assert!(decode_binary(&mut zero_pipeline, &pcm).is_none());
        let mut zero_wire = make_serializer_with_rates(0, 16000);
        assert!(decode_binary(&mut zero_wire, &pcm).is_none());
        let frame = FrameEnum::from(OutputAudioRawFrame::new(pcm.clone(), 16000, 1));
        assert!(zero_wire.serialize(&frame).is_none());

        // A trailing half sample is discarded.
        let mut serializer = make_serializer_with_rates(16000, 16000);
        let frame = decode_binary(&mut serializer, &pcm[..5]).unwrap();
        let audio = match &frame {
            FrameEnum::InputAudioRaw(inner) => inner,
            other => panic!("expected InputAudioRawFrame, got {other}"),
        };
        assert_eq!(audio.audio.audio, &pcm[..4]);
    }
}
