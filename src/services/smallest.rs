// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! Smallest AI's Electron LLM.

use reqwest::RequestBuilder;
use serde_json::{Map, Value};

use super::shared::{generic_llm::GenericLlmService, llm_protocol::LlmProtocol};

#[derive(Debug, Clone, Default)]
pub struct SmallestProtocol {
    /// Use a unique prompt cache key for each conversation.
    pub prompt_cache_key: Option<String>,
}

impl LlmProtocol for SmallestProtocol {
    fn service_name(&self) -> &'static str {
        "Smallest"
    }

    fn default_base_url(&self) -> &'static str {
        "https://api.smallest.ai/waves/v1"
    }

    fn default_model(&self) -> &'static str {
        "electron"
    }

    fn supports_developer_role(&self) -> bool {
        false
    }

    fn apply_auth(&self, builder: RequestBuilder, api_key: &str) -> RequestBuilder {
        builder
            .bearer_auth(api_key)
            .header("X-Source", "pipecat")
            .header("X-Pipecat-Version", env!("CARGO_PKG_VERSION"))
    }

    fn extra_body_fields(&self) -> Map<String, Value> {
        self.prompt_cache_key
            .iter()
            .map(|key| ("prompt_cache_key".into(), Value::from(key.clone())))
            .collect()
    }
}

/// Smallest AI's OpenAI-compatible chat-completion service.
pub type SmallestLLMService = GenericLlmService<SmallestProtocol>;
