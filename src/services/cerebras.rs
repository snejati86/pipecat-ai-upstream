// Copyright (c) 2024-2026, Daily
//
// SPDX-License-Identifier: BSD 2-Clause License

//! Cerebras LLM service for the Pipecat Rust framework.
//!
//! [`CerebrasLLMService`] is a type alias for [`GenericLlmService`] with
//! [`CerebrasProtocol`], providing streaming chat completions via the
//! Cerebras API.

use crate::services::shared::generic_llm::GenericLlmService;
use crate::services::shared::llm_protocol::LlmProtocol;

/// Protocol configuration for the Cerebras API.
#[derive(Debug, Clone, Default)]
pub struct CerebrasProtocol;

impl LlmProtocol for CerebrasProtocol {
    fn service_name(&self) -> &'static str {
        "Cerebras"
    }
    fn default_base_url(&self) -> &'static str {
        "https://api.cerebras.ai/v1"
    }
    fn default_model(&self) -> &'static str {
        "llama-3.3-70b"
    }
}

/// Cerebras chat-completion LLM service with streaming SSE support.
pub type CerebrasLLMService = GenericLlmService<CerebrasProtocol>;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::services::shared::generic_llm::provider_tests::openai_compatible_provider_tests;

    openai_compatible_provider_tests!(CerebrasProtocol {
        name: "Cerebras",
        base_url: "https://api.cerebras.ai/v1",
        default_model: "llama-3.3-70b",
    });
}
