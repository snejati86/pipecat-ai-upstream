// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! Novita chat completions with the defaults from Pipecat 1.18.0.

use super::shared::{generic_llm::GenericLlmService, llm_protocol::LlmProtocol};

#[derive(Debug, Clone, Default)]
pub struct NovitaProtocol;

impl LlmProtocol for NovitaProtocol {
    fn service_name(&self) -> &'static str {
        "Novita"
    }

    fn default_base_url(&self) -> &'static str {
        "https://api.novita.ai/openai"
    }

    fn default_model(&self) -> &'static str {
        "deepseek/deepseek-v4.1-flash"
    }
}

/// Novita's OpenAI-compatible chat-completion service.
pub type NovitaLLMService = GenericLlmService<NovitaProtocol>;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::services::shared::generic_llm::provider_tests::openai_compatible_provider_tests;

    openai_compatible_provider_tests!(NovitaProtocol {
        name: "Novita",
        base_url: "https://api.novita.ai/openai",
        default_model: "deepseek/deepseek-v4.1-flash",
    });
}
