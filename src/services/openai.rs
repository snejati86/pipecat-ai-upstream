// Copyright (c) 2024-2026, Daily
//
// SPDX-License-Identifier: BSD 2-Clause License

//! OpenAI service implementations for the Pipecat Rust framework.
//!
//! This module provides:
//!
//! - [`OpenAILLMService`] — streaming chat-completion LLM service (via
//!   [`GenericLlmService`] with [`OpenAiProtocol`]).

use crate::services::shared::generic_llm::GenericLlmService;
use crate::services::shared::llm_protocol::LlmProtocol;

// ============================================================================
// OpenAI LLM Protocol + Service
// ============================================================================

/// Protocol configuration for OpenAI's chat completions API.
#[derive(Debug, Clone, Default)]
pub struct OpenAiProtocol;

impl LlmProtocol for OpenAiProtocol {
    fn supports_inline_pdf(&self) -> bool {
        true
    }

    fn supports_eager_streaming(&self) -> bool {
        true
    }

    fn service_name(&self) -> &'static str {
        "OpenAI"
    }
    fn default_base_url(&self) -> &'static str {
        "https://api.openai.com/v1"
    }
    fn default_model(&self) -> &'static str {
        "gpt-4o"
    }
}

/// OpenAI chat-completion LLM service with streaming SSE support.
///
/// Type alias for [`GenericLlmService`] with [`OpenAiProtocol`].
/// A downstream [`UserFileRawFrame`](crate::frames::UserFileRawFrame) with inline
/// PDF data and `append_to_context = Some(true)` adds the document to the service
/// history and to a following assistant context aggregator. Set `run_llm` to
/// `Some(false)` to defer inference. URL references pass through to application
/// processors.
pub type OpenAILLMService = GenericLlmService<OpenAiProtocol>;

// ============================================================================
// Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;
    use crate::services::shared::generic_llm::provider_tests::openai_compatible_provider_tests;
    use crate::services::shared::llm_protocol::{
        ChatCompletionChunk, CompletionParams, ResponseMode,
    };

    openai_compatible_provider_tests!(OpenAiProtocol {
        name: "OpenAI",
        base_url: "https://api.openai.com/v1",
        default_model: "gpt-4o",
    });

    #[test]
    fn test_build_request_includes_tools() {
        let tools = [serde_json::json!({
            "type": "function",
            "function": {
                "name": "get_weather",
                "description": "Get weather for a location",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "location": {"type": "string"}
                    },
                    "required": ["location"]
                }
            }
        })];
        let messages = [serde_json::json!({
            "role": "user",
            "content": "What is the weather in London?"
        })];
        let mut params = CompletionParams::new("gpt-4o", &messages);
        params.tools = Some(&tools);

        let body = OpenAiProtocol.build_body(params, ResponseMode::Streaming);
        assert_eq!(body["model"], "gpt-4o");
        assert_eq!(body["stream"], true);
        assert_eq!(body["tools"], serde_json::json!(tools));
        assert_eq!(body["messages"], serde_json::json!(messages));
    }

    #[test]
    fn test_parse_sse_tool_call_chunk() {
        let raw = r#"{"id":"chatcmpl-abc","model":"gpt-4o","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"call_123","function":{"name":"get_weather","arguments":"{\"location\":"}}]},"finish_reason":null}]}"#;
        let chunk: ChatCompletionChunk = serde_json::from_str(raw).unwrap();
        let choice = chunk.choices.first().expect("expected at least one choice");
        let delta = choice.delta.as_ref().expect("expected delta");
        let tool_calls = delta.tool_calls.as_ref().unwrap();
        assert_eq!(tool_calls.len(), 1);
        assert_eq!(
            tool_calls[0].function.as_ref().unwrap().name.as_deref(),
            Some("get_weather")
        );
    }

    #[test]
    fn test_parse_usage_chunk() {
        let raw = r#"{"id":"chatcmpl-abc","model":"gpt-4o","choices":[],"usage":{"prompt_tokens":10,"completion_tokens":20,"total_tokens":30}}"#;
        let chunk: ChatCompletionChunk = serde_json::from_str(raw).unwrap();
        assert_eq!(chunk.model.as_deref(), Some("gpt-4o"));
        let usage = chunk.usage.unwrap();
        assert_eq!(usage.prompt_tokens, 10);
        assert_eq!(usage.completion_tokens, 20);
        assert_eq!(usage.total_tokens, 30);
    }
}
