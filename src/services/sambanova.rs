// Copyright (c) 2024-2026, Daily
//
// SPDX-License-Identifier: BSD 2-Clause License

//! SambaNova LLM service for the Pipecat Rust framework.
//!
//! [`SambaNovaLLMService`] is a type alias for [`GenericLlmService`] with
//! [`SambaNovaProtocol`], providing streaming chat completions via the
//! SambaNova API.

use crate::services::shared::generic_llm::GenericLlmService;
use crate::services::shared::llm_protocol::LlmProtocol;

/// Protocol configuration for the SambaNova API.
#[derive(Debug, Clone, Default)]
pub struct SambaNovaProtocol;

impl LlmProtocol for SambaNovaProtocol {
    fn service_name(&self) -> &'static str {
        "SambaNova"
    }
    fn default_base_url(&self) -> &'static str {
        "https://api.sambanova.ai/v1"
    }
    fn default_model(&self) -> &'static str {
        "Meta-Llama-3.1-70B-Instruct"
    }
}

/// SambaNova chat-completion LLM service with streaming SSE support.
pub type SambaNovaLLMService = GenericLlmService<SambaNovaProtocol>;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::services::shared::generic_llm::provider_tests::openai_compatible_provider_tests;

    openai_compatible_provider_tests!(SambaNovaProtocol {
        name: "SambaNova",
        base_url: "https://api.sambanova.ai/v1",
        default_model: "Meta-Llama-3.1-70B-Instruct",
    });
}
