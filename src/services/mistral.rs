// Copyright (c) 2024-2026, Daily
//
// SPDX-License-Identifier: BSD 2-Clause License

//! Mistral AI LLM service for the Pipecat Rust framework.
//!
//! [`MistralLLMService`] is a type alias for [`GenericLlmService`] with
//! [`MistralProtocol`], providing streaming chat completions via the
//! Mistral AI API.
//!
//! # Mistral-specific features
//!
//! - **`safe_prompt`**: when enabled, prepends a system prompt instructing the
//!   model to respond safely.

use crate::services::shared::generic_llm::GenericLlmService;
use crate::services::shared::llm_protocol::LlmProtocol;

/// Protocol configuration for the Mistral AI API.
#[derive(Debug, Clone, Default)]
pub struct MistralProtocol {
    /// When `true`, prepends a safety system prompt to the conversation.
    pub safe_prompt: Option<bool>,
}

impl LlmProtocol for MistralProtocol {
    fn service_name(&self) -> &'static str {
        "Mistral"
    }
    fn default_base_url(&self) -> &'static str {
        "https://api.mistral.ai/v1"
    }
    fn default_model(&self) -> &'static str {
        "mistral-large-latest"
    }

    fn extra_body_fields(&self) -> serde_json::Map<String, serde_json::Value> {
        let mut map = serde_json::Map::new();
        if let Some(safe_prompt) = self.safe_prompt {
            map.insert("safe_prompt".into(), serde_json::json!(safe_prompt));
        }
        map
    }
}

/// Mistral AI chat-completion LLM service with streaming SSE support.
pub type MistralLLMService = GenericLlmService<MistralProtocol>;

// Builder methods for Mistral-specific fields.
impl GenericLlmService<MistralProtocol> {
    /// Enable or disable the Mistral safety prompt.
    pub fn with_safe_prompt(mut self, safe_prompt: bool) -> Self {
        self.protocol.safe_prompt = Some(safe_prompt);
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::services::shared::generic_llm::provider_tests::openai_compatible_provider_tests;
    use crate::services::shared::llm_protocol::{CompletionParams, ResponseMode};

    openai_compatible_provider_tests!(MistralProtocol {
        name: "Mistral",
        base_url: "https://api.mistral.ai/v1",
        default_model: "mistral-large-latest",
    });

    #[test]
    fn test_safe_prompt_builder() {
        let svc = MistralLLMService::new("key", "model").with_safe_prompt(true);
        assert_eq!(svc.protocol.safe_prompt, Some(true));
    }

    #[test]
    fn test_safe_prompt_in_streaming_body() {
        let protocol = MistralProtocol {
            safe_prompt: Some(true),
        };
        let body =
            protocol.build_body(CompletionParams::new("model", &[]), ResponseMode::Streaming);
        assert_eq!(body["safe_prompt"], serde_json::json!(true));
        assert_eq!(body["stream"], serde_json::json!(true));
    }

    #[test]
    fn test_safe_prompt_absent_when_none() {
        let protocol = MistralProtocol::default();
        let body =
            protocol.build_body(CompletionParams::new("model", &[]), ResponseMode::Streaming);
        assert!(body.get("safe_prompt").is_none());
    }
}
