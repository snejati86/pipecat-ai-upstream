// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! Baseten chat completions with the defaults from Pipecat 1.18.0.

use super::shared::{generic_llm::GenericLlmService, llm_protocol::LlmProtocol};

#[derive(Debug, Clone, Default)]
pub struct BasetenProtocol;

impl LlmProtocol for BasetenProtocol {
    fn service_name(&self) -> &'static str {
        "Baseten"
    }

    fn default_base_url(&self) -> &'static str {
        "https://inference.baseten.co/v1"
    }

    fn default_model(&self) -> &'static str {
        "zai-org/GLM-5.3"
    }

    fn supports_developer_role(&self) -> bool {
        false
    }
}

/// Baseten's OpenAI-compatible chat-completion service.
pub type BasetenLLMService = GenericLlmService<BasetenProtocol>;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::services::shared::generic_llm::provider_tests::openai_compatible_provider_tests;

    openai_compatible_provider_tests!(BasetenProtocol {
        name: "Baseten",
        base_url: "https://inference.baseten.co/v1",
        default_model: "zai-org/GLM-5.3",
    });
}
