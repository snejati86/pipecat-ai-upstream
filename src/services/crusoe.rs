// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! Crusoe chat completions with the defaults from Pipecat 1.18.0.

use super::shared::{generic_llm::GenericLlmService, llm_protocol::LlmProtocol};

#[derive(Debug, Clone, Default)]
pub struct CrusoeProtocol;

impl LlmProtocol for CrusoeProtocol {
    fn service_name(&self) -> &'static str {
        "Crusoe"
    }

    fn default_base_url(&self) -> &'static str {
        "https://api.inference.crusoecloud.com/v1"
    }

    fn default_model(&self) -> &'static str {
        "openai/gpt-oss-120b"
    }

    fn supports_developer_role(&self) -> bool {
        false
    }
}

/// Crusoe's OpenAI-compatible chat-completion service.
pub type CrusoeLLMService = GenericLlmService<CrusoeProtocol>;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::services::shared::generic_llm::provider_tests::openai_compatible_provider_tests;

    openai_compatible_provider_tests!(CrusoeProtocol {
        name: "Crusoe",
        base_url: "https://api.inference.crusoecloud.com/v1",
        default_model: "openai/gpt-oss-120b",
    });
}
