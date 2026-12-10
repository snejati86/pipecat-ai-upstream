// Copyright (c) 2024-2026, Daily
//
// SPDX-License-Identifier: BSD 2-Clause License

//! Grok LLM service for the Pipecat Rust framework.
//!
//! [`GrokLLMService`] is a type alias for [`GenericLlmService`] with
//! [`GrokProtocol`], providing streaming chat completions via the
//! Grok API.

use crate::services::shared::generic_llm::GenericLlmService;
use crate::services::shared::llm_protocol::LlmProtocol;

/// Protocol configuration for the Grok API.
#[derive(Debug, Clone, Default)]
pub struct GrokProtocol;

impl LlmProtocol for GrokProtocol {
    fn service_name(&self) -> &'static str {
        "Grok"
    }
    fn default_base_url(&self) -> &'static str {
        "https://api.x.ai/v1"
    }
    fn default_model(&self) -> &'static str {
        "grok-2"
    }
}

/// Grok chat-completion LLM service with streaming SSE support.
pub type GrokLLMService = GenericLlmService<GrokProtocol>;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::services::shared::generic_llm::provider_tests::openai_compatible_provider_tests;

    openai_compatible_provider_tests!(GrokProtocol {
        name: "Grok",
        base_url: "https://api.x.ai/v1",
        default_model: "grok-2",
    });
}
