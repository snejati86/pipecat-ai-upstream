// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! Per-service hooks for an OpenAI-compatible LLM's instructions, frames and tool calls.

mod ui_state;
pub use ui_state::UiStateLlmExtension;

use std::any::{Any, TypeId};

use async_trait::async_trait;

use crate::frames::{FrameEnum, FunctionCallFromLLM};
use crate::processors::{FrameDirection, ProcessorContext};

/// A stateful extension owned by one LLM service. Hooks run in ascending order;
/// equal-order extensions retain registration order.
#[async_trait]
pub trait LlmExtension: Any + Send + Sync {
    fn order(&self) -> i32 {
        0
    }
    fn system_instruction(&self) -> Option<&str> {
        None
    }
    /// Additional function schemas advertised together with caller-configured tools.
    fn builtin_tools(&self) -> &[serde_json::Value] {
        &[]
    }
    async fn setup(&mut self) {}
    async fn cleanup(&mut self) {}
    async fn process_frame(&mut self, _frame: &FrameEnum, _direction: FrameDirection) {}

    /// Prepare this service's persistent history immediately before a streaming
    /// inference, after it has applied the triggering frame's context changes.
    fn before_inference(&mut self, _messages: &mut Vec<serde_json::Value>) {}

    /// Return zero or more frames to pass on to the next extension.
    async fn filter_push_frame(
        &mut self,
        frame: FrameEnum,
        _direction: FrameDirection,
        _ctx: &ProcessorContext,
    ) -> Vec<FrameEnum> {
        vec![frame]
    }
    async fn filter_function_calls(
        &mut self,
        calls: Vec<FunctionCallFromLLM>,
    ) -> Vec<FunctionCallFromLLM> {
        calls
    }
}

#[derive(Default)]
pub(super) struct Extensions {
    items: Vec<Box<dyn LlmExtension>>,
    ready: bool,
}

impl Extensions {
    pub fn is_empty(&self) -> bool {
        self.items.is_empty()
    }
    pub async fn add(&mut self, mut extension: impl LlmExtension) -> bool {
        if self
            .items
            .iter()
            .any(|e| e.as_ref().type_id() == extension.type_id())
        {
            return false;
        }
        if self.ready {
            extension.setup().await;
        }
        self.items.push(Box::new(extension));
        self.items.sort_by_key(|e| e.order());
        true
    }

    pub async fn remove<E: LlmExtension>(&mut self) -> bool {
        let Some(index) = self
            .items
            .iter()
            .position(|e| e.as_ref().type_id() == TypeId::of::<E>())
        else {
            return false;
        };
        let mut removed = self.items.remove(index);
        if self.ready {
            removed.cleanup().await;
        }
        true
    }

    pub async fn setup(&mut self) {
        if !self.ready {
            for e in &mut self.items {
                e.setup().await;
            }
            self.ready = true;
        }
    }

    pub async fn cleanup(&mut self) {
        if self.ready {
            for e in &mut self.items {
                e.cleanup().await;
            }
            self.ready = false;
        }
    }

    pub fn instructions(&self) -> impl Iterator<Item = &str> {
        self.items.iter().filter_map(|e| e.system_instruction())
    }

    pub fn add_builtin_tools(&self, body: &mut serde_json::Value) {
        let Some(fields) = body.as_object_mut() else {
            return;
        };
        for schema in self.items.iter().flat_map(|e| e.builtin_tools()) {
            if let Some(name) = schema["function"]["name"].as_str() {
                let tools = fields
                    .entry("tools")
                    .or_insert_with(|| serde_json::json!([]));
                if let Some(tools) = tools.as_array_mut() {
                    if !tools.iter().any(|t| t["function"]["name"] == name) {
                        tools.push(schema.clone());
                    }
                }
            }
        }
    }

    pub fn before_inference(&mut self, messages: &mut Vec<serde_json::Value>) {
        for extension in &mut self.items {
            extension.before_inference(messages);
        }
    }

    pub async fn observe(&mut self, frame: &FrameEnum, direction: FrameDirection) {
        for e in &mut self.items {
            e.process_frame(frame, direction).await;
        }
    }

    pub async fn send(
        &mut self,
        frame: FrameEnum,
        direction: FrameDirection,
        ctx: &ProcessorContext,
    ) {
        self.send_observed(frame, direction, ctx, |_| {}).await;
    }

    pub async fn send_observed(
        &mut self,
        frame: FrameEnum,
        direction: FrameDirection,
        ctx: &ProcessorContext,
        mut on_emit: impl FnMut(&FrameEnum) + Send,
    ) {
        if self.items.is_empty() {
            on_emit(&frame);
            ctx.send(frame, direction);
            return;
        }
        let mut frames = vec![frame];
        for e in &mut self.items {
            let mut next = Vec::new();
            for frame in frames {
                next.extend(e.filter_push_frame(frame, direction, ctx).await);
            }
            frames = next;
        }
        for f in frames {
            on_emit(&f);
            ctx.send(f, direction);
        }
    }

    pub async fn filter_calls(
        &mut self,
        mut calls: Vec<FunctionCallFromLLM>,
    ) -> Vec<FunctionCallFromLLM> {
        for e in &mut self.items {
            if calls.is_empty() {
                break;
            }
            calls = e.filter_function_calls(calls).await;
        }
        calls
    }
}
