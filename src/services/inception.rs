// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! Inception Mercury chat completions.

use serde_json::{Map, Value};

use super::shared::{generic_llm::GenericLlmService, llm_protocol::LlmProtocol};

#[derive(Debug, Clone)]
pub struct InceptionProtocol {
    /// Requests the lower-latency diffusion mode.
    pub realtime: bool,
    pub reasoning_effort: Option<InceptionReasoningEffort>,
}

impl Default for InceptionProtocol {
    fn default() -> Self {
        Self {
            realtime: true,
            reasoning_effort: None,
        }
    }
}

#[derive(Debug, Clone, Copy, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum InceptionReasoningEffort {
    Instant,
    Low,
    Medium,
    High,
}

impl LlmProtocol for InceptionProtocol {
    fn service_name(&self) -> &'static str {
        "Inception"
    }

    fn default_base_url(&self) -> &'static str {
        "https://api.inceptionlabs.ai/v1"
    }

    fn default_model(&self) -> &'static str {
        "mercury-3"
    }

    fn supports_developer_role(&self) -> bool {
        false
    }

    fn extra_body_fields(&self) -> Map<String, Value> {
        let mut body = Map::from_iter([("realtime".into(), self.realtime.into())]);
        if let Some(effort) = self.reasoning_effort {
            body.insert("reasoning_effort".into(), serde_json::json!(effort));
        }
        body
    }
}

/// Compatibility with Inception's Mercury API through its December 28, 2026 sunset.
#[deprecated(note = "Inception sunsets the Mercury API after December 28, 2026")]
pub type InceptionLLMService = GenericLlmService<InceptionProtocol>;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::services::shared::generic_llm::provider_tests::openai_compatible_provider_tests;

    openai_compatible_provider_tests!(InceptionProtocol {
        name: "Inception",
        base_url: "https://api.inceptionlabs.ai/v1",
        default_model: "mercury-3",
    });
}
