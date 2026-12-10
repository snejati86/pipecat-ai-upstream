// Copyright (c) 2024-2026, Daily
//
// SPDX-License-Identifier: BSD 2-Clause License

//! Groq LLM service for the Pipecat Rust framework.
//!
//! [`GroqLLMService`] is a type alias for [`GenericLlmService`] with
//! [`GroqProtocol`], providing streaming chat completions via the
//! Groq API.

use crate::services::shared::generic_llm::GenericLlmService;
use crate::services::shared::llm_protocol::LlmProtocol;

/// Protocol configuration for the Groq API.
#[derive(Debug, Clone, Default)]
pub struct GroqProtocol;

impl LlmProtocol for GroqProtocol {
    fn service_name(&self) -> &'static str {
        "Groq"
    }
    fn default_base_url(&self) -> &'static str {
        "https://api.groq.com/openai/v1"
    }
    fn default_model(&self) -> &'static str {
        "llama-3.3-70b-versatile"
    }
}

/// Groq chat-completion LLM service with streaming SSE support.
pub type GroqLLMService = GenericLlmService<GroqProtocol>;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::services::shared::generic_llm::provider_tests::openai_compatible_provider_tests;

    openai_compatible_provider_tests!(GroqProtocol {
        name: "Groq",
        base_url: "https://api.groq.com/openai/v1",
        default_model: "llama-3.3-70b-versatile",
    });
}
