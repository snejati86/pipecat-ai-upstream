// Copyright (c) 2024-2026, Daily
//
// SPDX-License-Identifier: BSD 2-Clause License

//! Fireworks LLM service for the Pipecat Rust framework.
//!
//! [`FireworksLLMService`] is a type alias for [`GenericLlmService`] with
//! [`FireworksProtocol`], providing streaming chat completions via the
//! Fireworks API.

use crate::services::shared::generic_llm::GenericLlmService;
use crate::services::shared::llm_protocol::LlmProtocol;

/// Protocol configuration for the Fireworks API.
#[derive(Debug, Clone, Default)]
pub struct FireworksProtocol;

impl LlmProtocol for FireworksProtocol {
    fn service_name(&self) -> &'static str {
        "Fireworks"
    }
    fn default_base_url(&self) -> &'static str {
        "https://api.fireworks.ai/inference/v1"
    }
    fn default_model(&self) -> &'static str {
        "accounts/fireworks/models/llama-v3p1-70b-instruct"
    }
}

/// Fireworks chat-completion LLM service with streaming SSE support.
pub type FireworksLLMService = GenericLlmService<FireworksProtocol>;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::services::shared::generic_llm::provider_tests::openai_compatible_provider_tests;

    openai_compatible_provider_tests!(FireworksProtocol {
        name: "Fireworks",
        base_url: "https://api.fireworks.ai/inference/v1",
        default_model: "accounts/fireworks/models/llama-v3p1-70b-instruct",
    });
}
