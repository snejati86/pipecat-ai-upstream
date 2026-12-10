// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! Deepgram-hosted LLMs on the Think endpoint.

use reqwest::RequestBuilder;
use serde_json::{Map, Value};

use super::shared::{
    generic_llm::GenericLlmService,
    llm_protocol::{convert_developer_messages, LlmProtocol},
};

#[derive(Debug, Clone, Copy, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum DeepgramReasoningEffort {
    None,
    Minimal,
    Low,
    Medium,
    High,
}

#[derive(Debug, Clone, Default)]
pub struct DeepgramLlmProtocol {
    pub reasoning_effort: Option<DeepgramReasoningEffort>,
    /// Some models, including think-fast, reject an opt-out of the Model Improvement Program.
    pub mip_opt_out: Option<bool>,
}

impl LlmProtocol for DeepgramLlmProtocol {
    fn service_name(&self) -> &'static str {
        "Deepgram"
    }

    fn default_base_url(&self) -> &'static str {
        "https://api.deepgram.com/v1"
    }

    fn default_model(&self) -> &'static str {
        "think-fast"
    }

    fn streaming_url(&self, base_url: &str, _model: &str) -> String {
        format!("{}/think", base_url.trim_end_matches('/'))
    }

    fn supports_developer_role(&self) -> bool {
        false
    }

    fn apply_auth(&self, builder: RequestBuilder, api_key: &str) -> RequestBuilder {
        builder.header("Authorization", format!("Token {api_key}"))
    }

    fn extra_body_fields(&self) -> Map<String, Value> {
        let mut body = Map::new();
        if let Some(effort) = self.reasoning_effort {
            body.insert("reasoning_effort".into(), serde_json::json!(effort));
        }
        if let Some(opt_out) = self.mip_opt_out {
            body.insert("mip_opt_out".into(), opt_out.into());
        }
        body
    }

    fn adapt_request(&self, _base_url: &str, body: &mut Value) {
        convert_developer_messages(body);
        if let Some(fields) = body.as_object_mut() {
            for field in ["max_tokens", "tool_choice"] {
                if fields.remove(field).is_some() {
                    tracing::warn!(field, "Deepgram Think does not support this request field");
                }
            }
        }
    }
}

/// Deepgram's chat-completion service. It accepts plain-text messages.
pub type DeepgramLLMService = GenericLlmService<DeepgramLlmProtocol>;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::services::shared::generic_llm::provider_tests::openai_compatible_provider_tests;

    openai_compatible_provider_tests!(DeepgramLlmProtocol {
        name: "Deepgram",
        base_url: "https://api.deepgram.com/v1",
        default_model: "think-fast",
    });
}
