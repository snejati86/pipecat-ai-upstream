// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! Sarvam's OpenAI-compatible chat-completion service.

use reqwest::RequestBuilder;
use serde_json::Value;

use super::shared::{
    generic_llm::GenericLlmService,
    llm_protocol::{convert_developer_messages, LlmProtocol},
};

#[derive(Debug, Clone, Copy, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SarvamReasoningEffort {
    None,
    Low,
    Medium,
    High,
    Max,
}

#[derive(Debug, Clone, Default)]
pub struct SarvamProtocol {
    pub wiki_grounding: Option<bool>,
    pub reasoning_effort: Option<SarvamReasoningEffort>,
    pub use_provider_thinking_default: bool,
}

impl LlmProtocol for SarvamProtocol {
    fn service_name(&self) -> &'static str {
        "Sarvam"
    }

    fn default_base_url(&self) -> &'static str {
        "https://api.sarvam.ai"
    }

    fn default_model(&self) -> &'static str {
        "sarvam-105b"
    }

    fn streaming_url(&self, base_url: &str, model: &str) -> String {
        let base_url = base_url.trim_end_matches('/');
        if base_url == self.default_base_url() {
            let version = if model == "sarvam-105b-conversations" {
                "v1"
            } else {
                "v2"
            };
            format!("{base_url}/{version}/chat/completions")
        } else {
            format!("{base_url}/chat/completions")
        }
    }

    fn supports_developer_role(&self) -> bool {
        false
    }

    fn apply_auth(&self, builder: RequestBuilder, api_key: &str) -> RequestBuilder {
        builder
            .bearer_auth(api_key)
            .header("api-subscription-key", api_key)
            .header(
                "User-Agent",
                concat!("pipecat-rust/", env!("CARGO_PKG_VERSION")),
            )
    }

    fn adapt_request(&self, base_url: &str, body: &mut Value) {
        convert_developer_messages(body);
        let Some(fields) = body.as_object_mut() else {
            return;
        };
        fields.remove("stream_options");

        let model = fields
            .get("model")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let supported_reasoning = matches!(
            model,
            "deepseekv4.1-flash"
                | "deepseekv4.1-flash-1017"
                | "deepseekv4.1-flash-1017-interactive"
                | "gemma4"
                | "glm5.3"
                | "glm5.3-flash"
                | "sarvam-105b"
        );
        let effort = if base_url.trim_end_matches('/').ends_with("/v1")
            || self.use_provider_thinking_default
        {
            None
        } else {
            match model {
                "deepseekv4.1-flash" | "gemma4" => Some(SarvamReasoningEffort::None),
                "glm5.3" => Some(SarvamReasoningEffort::Low),
                _ => None,
            }
        };
        let wiki_grounding = self
            .wiki_grounding
            .filter(|_| matches!(model, "gemma4" | "sarvam-105b"));
        if let Some(enabled) = wiki_grounding {
            fields.insert("wiki_grounding".into(), enabled.into());
        }
        if supported_reasoning {
            if let Some(effort) = self.reasoning_effort.or(effort) {
                fields.insert("reasoning_effort".into(), serde_json::json!(effort));
            }
        }
    }
}

pub type SarvamLLMService = GenericLlmService<SarvamProtocol>;
