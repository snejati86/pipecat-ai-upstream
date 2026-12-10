// Copyright (c) 2024-2026, Daily
//
// SPDX-License-Identifier: BSD 2-Clause License

//! Alibaba Qwen (DashScope) LLM service for the Pipecat Rust framework.
//!
//! [`QwenLLMService`] is a type alias for [`GenericLlmService`] with
//! [`QwenProtocol`], providing streaming chat completions via the
//! DashScope OpenAI-compatible API.
//!
//! # Qwen-specific features
//!
//! - **`enable_search`**: enables web search augmentation for grounded responses.
//! - **`repetition_penalty`**: penalizes repeated tokens (1.0 = no penalty).
//! - **`result_format`**: response format, defaults to `"message"`.

use crate::services::shared::generic_llm::GenericLlmService;
use crate::services::shared::llm_protocol::LlmProtocol;

/// Protocol configuration for the Qwen (DashScope) API.
#[derive(Debug, Clone, Default)]
pub struct QwenProtocol {
    /// Enable web search augmentation.
    pub enable_search: Option<bool>,
    /// Penalizes repeated tokens (1.0 = no penalty).
    pub repetition_penalty: Option<f64>,
    /// Response format (e.g., `"message"`).
    pub result_format: Option<String>,
}

impl LlmProtocol for QwenProtocol {
    fn service_name(&self) -> &'static str {
        "Qwen"
    }
    fn default_base_url(&self) -> &'static str {
        "https://dashscope.aliyuncs.com/compatible-mode/v1"
    }
    fn default_model(&self) -> &'static str {
        "qwen-plus"
    }

    fn extra_body_fields(&self) -> serde_json::Map<String, serde_json::Value> {
        let mut map = serde_json::Map::new();
        if let Some(enable_search) = self.enable_search {
            map.insert("enable_search".into(), serde_json::json!(enable_search));
        }
        if let Some(repetition_penalty) = self.repetition_penalty {
            map.insert(
                "repetition_penalty".into(),
                serde_json::json!(repetition_penalty),
            );
        }
        if let Some(ref result_format) = self.result_format {
            map.insert("result_format".into(), serde_json::json!(result_format));
        }
        map
    }
}

/// Qwen (DashScope) chat-completion LLM service with streaming SSE support.
pub type QwenLLMService = GenericLlmService<QwenProtocol>;

// Builder methods for Qwen-specific fields.
impl GenericLlmService<QwenProtocol> {
    /// Enable or disable web search augmentation.
    pub fn with_enable_search(mut self, enable_search: bool) -> Self {
        self.protocol.enable_search = Some(enable_search);
        self
    }

    /// Set the repetition penalty (1.0 = no penalty).
    pub fn with_repetition_penalty(mut self, repetition_penalty: f64) -> Self {
        self.protocol.repetition_penalty = Some(repetition_penalty);
        self
    }

    /// Set the result format (e.g., `"message"`).
    pub fn with_result_format(mut self, result_format: impl Into<String>) -> Self {
        self.protocol.result_format = Some(result_format.into());
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::services::shared::generic_llm::provider_tests::openai_compatible_provider_tests;
    use crate::services::shared::llm_protocol::{CompletionParams, ResponseMode};

    openai_compatible_provider_tests!(QwenProtocol {
        name: "Qwen",
        base_url: "https://dashscope.aliyuncs.com/compatible-mode/v1",
        default_model: "qwen-plus",
    });

    #[test]
    fn test_streaming_url_appends_directly() {
        let protocol = QwenProtocol::default();
        let url = protocol.streaming_url(
            "https://dashscope.aliyuncs.com/compatible-mode/v1",
            "qwen-plus",
        );
        assert_eq!(
            url,
            "https://dashscope.aliyuncs.com/compatible-mode/v1/chat/completions"
        );
    }

    #[test]
    fn test_enable_search_builder() {
        let svc = QwenLLMService::new("key", "model").with_enable_search(true);
        assert_eq!(svc.protocol.enable_search, Some(true));
    }

    #[test]
    fn test_repetition_penalty_builder() {
        let svc = QwenLLMService::new("key", "model").with_repetition_penalty(1.1);
        assert_eq!(svc.protocol.repetition_penalty, Some(1.1));
    }

    #[test]
    fn test_result_format_builder() {
        let svc = QwenLLMService::new("key", "model").with_result_format("message");
        assert_eq!(svc.protocol.result_format, Some("message".to_string()));
    }

    #[test]
    fn test_extra_fields_in_streaming_body() {
        let protocol = QwenProtocol {
            enable_search: Some(true),
            repetition_penalty: Some(1.05),
            result_format: Some("message".to_string()),
        };
        let body =
            protocol.build_body(CompletionParams::new("model", &[]), ResponseMode::Streaming);
        assert_eq!(body["enable_search"], serde_json::json!(true));
        assert_eq!(body["repetition_penalty"], serde_json::json!(1.05));
        assert_eq!(body["result_format"], serde_json::json!("message"));
        assert_eq!(body["stream"], serde_json::json!(true));
    }

    #[test]
    fn test_extra_fields_absent_when_none() {
        let protocol = QwenProtocol::default();
        let body =
            protocol.build_body(CompletionParams::new("model", &[]), ResponseMode::Streaming);
        assert!(body.get("enable_search").is_none());
        assert!(body.get("repetition_penalty").is_none());
        assert!(body.get("result_format").is_none());
    }
}
