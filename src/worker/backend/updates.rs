// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! The JSON a backend and its frontend exchange. Either side may be another
//! Pipecat 1.18 implementation, so every field name here is part of the protocol.

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::BTreeMap;

/// One event reported by a backend over its attachment. Tool calls execute on
/// the backend; the event reports progress to the frontend.
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum BackendEvent {
    Output {
        #[serde(default)]
        text: String,
        #[serde(default)]
        is_thought: bool,
        #[serde(default = "yes")]
        prefers_spoken: bool,
    },
    ToolCall {
        phase: ToolPhase,
        function_name: String,
        tool_call_id: String,
        arguments: Option<Map<String, Value>>,
        #[serde(default)]
        result: Value,
        #[serde(default = "yes")]
        is_final: bool,
    },
    Idle,
    Error {
        error: String,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolPhase {
    Started,
    InProgress,
    Result,
    Cancelled,
}

/// What a backend says it supports when a frontend attaches.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize, Serialize)]
pub struct BackendCapabilities {
    /// The backend accepts a message while it is working on an earlier one.
    #[serde(default)]
    pub steering: bool,
    /// The backend reports output and tool calls as they happen.
    #[serde(default)]
    pub progress: bool,
    /// Capabilities this crate has no name for.
    #[serde(flatten)]
    pub other: BTreeMap<String, bool>,
}

/// Work the backend had in hand when it accepted a message.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum BackendActivity {
    #[default]
    Idle,
    Working,
}

/// The result of a `message` job.
#[derive(Default, Deserialize, Serialize)]
pub(super) struct MessageAck {
    #[serde(default)]
    backend: Option<BackendActivity>,
}

impl MessageAck {
    pub fn new(activity: BackendActivity) -> Self {
        Self {
            backend: Some(activity),
        }
    }

    /// A backend that returns no result, or names no activity, was idle.
    pub fn decode(result: Value) -> serde_json::Result<BackendActivity> {
        let acknowledgement: Option<Self> = serde_json::from_value(result)?;
        Ok(acknowledgement
            .and_then(|acknowledgement| acknowledgement.backend)
            .unwrap_or_default())
    }
}

/// The first update of an attachment.
#[derive(Deserialize, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub(super) enum Handshake {
    Attached {
        #[serde(default)]
        capabilities: Option<BackendCapabilities>,
    },
}

pub(super) enum Update {
    Attached(BackendCapabilities),
    Event(BackendEvent),
}

fn yes() -> bool {
    true
}

/// Decode one update. An update without a `type` is output, and one of a type
/// this crate does not know is skipped.
pub(super) fn decode(data: Value) -> serde_json::Result<Option<Update>> {
    let Value::Object(mut fields) = data else {
        return Ok(None);
    };
    if fields.is_empty() {
        return Ok(None);
    }
    match fields.get("type").and_then(Value::as_str) {
        Some("attached") => {
            let Handshake::Attached { capabilities } =
                serde_json::from_value(Value::Object(fields))?;
            Ok(Some(Update::Attached(capabilities.unwrap_or_default())))
        }
        Some("output" | "tool_call" | "idle" | "error") | None => {
            fields
                .entry("type")
                .or_insert_with(|| Value::from("output"));
            serde_json::from_value(Value::Object(fields)).map(|event| Some(Update::Event(event)))
        }
        Some(_) => Ok(None),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn handshake_and_acknowledgement_keep_their_json_shape() {
        let capabilities = BackendCapabilities {
            steering: false,
            progress: true,
            other: BTreeMap::new(),
        };
        let handshake = json!(Handshake::Attached {
            capabilities: Some(capabilities.clone()),
        });
        assert_eq!(
            handshake.to_string(),
            r#"{"capabilities":{"progress":true,"steering":false},"type":"attached"}"#
        );
        assert!(matches!(
            decode(handshake).unwrap(),
            Some(Update::Attached(decoded)) if decoded == capabilities
        ));
        let Some(Update::Attached(open)) = decode(json!({
            "type": "attached",
            "capabilities": {"steering": true, "vision": true},
            "extra": 1,
        }))
        .unwrap() else {
            panic!("expected a handshake");
        };
        assert!(open.steering && !open.progress);
        assert_eq!(open.other, BTreeMap::from([("vision".to_owned(), true)]));
        for absent in [
            json!({"type": "attached"}),
            json!({"type": "attached", "capabilities": null}),
        ] {
            assert!(matches!(
                decode(absent).unwrap(),
                Some(Update::Attached(none)) if none == BackendCapabilities::default()
            ));
        }
        assert!(decode(json!({"type": "attached", "capabilities": {"steering": "yes"}})).is_err());

        assert_eq!(
            json!(MessageAck::new(BackendActivity::Working)).to_string(),
            r#"{"backend":"working"}"#
        );
        assert_eq!(
            json!(MessageAck::new(BackendActivity::Idle)).to_string(),
            r#"{"backend":"idle"}"#
        );
        for (result, activity) in [
            (json!({"backend": "working"}), BackendActivity::Working),
            (
                json!({"backend": "idle", "queued": 2}),
                BackendActivity::Idle,
            ),
            (json!({"backend": null}), BackendActivity::Idle),
            (json!({}), BackendActivity::Idle),
            (Value::Null, BackendActivity::Idle),
        ] {
            assert_eq!(MessageAck::decode(result).unwrap(), activity);
        }
        assert!(MessageAck::decode(json!({"backend": "napping"})).is_err());
    }
}
