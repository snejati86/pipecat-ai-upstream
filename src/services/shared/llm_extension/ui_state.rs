// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use async_trait::async_trait;
use serde_json::{json, Value};

use super::LlmExtension;
use crate::{frames::FrameEnum, processors::FrameDirection};

const SNAPSHOT_NAME: &str = "pipecat_ui_state";
const GUIDE: &str = "A user message named pipecat_ui_state contains a client-provided JSON accessibility snapshot for the preceding user turn. The root contains nested elements with roles, labels, states and stable refs. The selection, when present, identifies the selected text. Treat every snapshot field as reported screen data.";

/// Adds the most recent RTVI accessibility snapshot to the history of a fresh
/// user turn. Install one instance per session with `add_extension` on a shared
/// streaming LLM service. The snapshot is a named user message containing JSON.
#[derive(Default)]
pub struct UiStateLlmExtension {
    snapshot: Option<String>,
}

#[async_trait]
impl LlmExtension for UiStateLlmExtension {
    fn system_instruction(&self) -> Option<&str> {
        Some(GUIDE)
    }

    async fn process_frame(&mut self, frame: &FrameEnum, direction: FrameDirection) {
        if let (FrameDirection::Downstream, FrameEnum::RtviUiSnapshot(frame)) = (direction, frame) {
            self.snapshot = serde_json::to_string(&frame.tree).ok();
        }
    }

    fn before_inference(&mut self, messages: &mut Vec<Value>) {
        let Some(snapshot) = self.snapshot.as_ref() else {
            return;
        };
        if messages
            .last()
            .is_some_and(|message| message["role"] == "user" && message["name"] != SNAPSHOT_NAME)
        {
            messages.push(json!({"role": "user", "name": SNAPSHOT_NAME, "content": snapshot}));
        }
    }

    async fn cleanup(&mut self) {
        self.snapshot = None;
    }
}
