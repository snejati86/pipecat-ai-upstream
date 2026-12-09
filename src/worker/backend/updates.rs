// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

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

pub(super) enum Update {
    Attached(BTreeMap<String, bool>),
    Event(BackendEvent),
}

fn yes() -> bool {
    true
}

pub(super) fn decode(data: Value) -> serde_json::Result<Option<Update>> {
    let Value::Object(mut fields) = data else {
        return Ok(None);
    };
    if fields.is_empty() {
        return Ok(None);
    }
    match fields.get("type").and_then(Value::as_str) {
        Some("attached") => {
            let capabilities = match fields.remove("capabilities") {
                None | Some(Value::Null) => BTreeMap::new(),
                Some(value) => serde_json::from_value(value)?,
            };
            Ok(Some(Update::Attached(capabilities)))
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
