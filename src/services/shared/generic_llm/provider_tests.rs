// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! Checks that every OpenAI-compatible provider must pass.
//!
//! A provider module states what distinguishes it and gets the whole set:
//!
//! ```text
//! openai_compatible_provider_tests!(GroqProtocol {
//!     name: "Groq",
//!     base_url: "https://api.groq.com/openai/v1",
//!     default_model: "llama-3.3-70b-versatile",
//! });
//! ```

use crate::processors::Processor;
use crate::services::shared::generic_llm::GenericLlmService;
use crate::services::shared::llm_protocol::LlmProtocol;
use crate::services::AIService;

/// What distinguishes one OpenAI-compatible provider from another.
pub(crate) struct Provider {
    pub name: &'static str,
    pub base_url: &'static str,
    pub default_model: &'static str,
}

pub(crate) fn default_configuration<P: LlmProtocol + Default>(expected: &Provider) {
    let service = GenericLlmService::<P>::from_api_key("test-key");
    assert_eq!(service.model(), Some(expected.default_model));
    assert_eq!(service.base_url, expected.base_url);
    assert_eq!(
        service.name(),
        format!("{}LLMService({})", expected.name, expected.default_model)
    );
    assert!(service.messages.is_empty());
    assert!(service.tools.is_none());
}

pub(crate) fn explicit_model<P: LlmProtocol + Default>(expected: &Provider) {
    let service = GenericLlmService::<P>::new("test-key", "custom-model");
    assert_eq!(service.model(), Some("custom-model"));
    assert_eq!(
        service.name(),
        format!("{}LLMService(custom-model)", expected.name)
    );
    assert_eq!(service.base_url, expected.base_url);
}

pub(crate) fn builder_settings<P: LlmProtocol + Default>() {
    let service = GenericLlmService::<P>::new("test-key", "model")
        .with_base_url("https://custom.api.com")
        .with_temperature(0.7)
        .with_max_tokens(1024);
    assert_eq!(service.base_url, "https://custom.api.com");
    assert_eq!(service.temperature, Some(0.7));
    assert_eq!(service.max_tokens, Some(1024));
}

pub(crate) fn streaming_chunk<P: LlmProtocol + Default>() {
    let raw = r#"{"id":"cmpl-abc","choices":[{"index":0,"delta":{"content":"Hello"},"finish_reason":null}]}"#;
    let chunk = P::default().parse_streaming_data(raw).unwrap();
    assert_eq!(chunk.choices.len(), 1);
    let delta = chunk.choices[0].delta.as_ref().unwrap();
    assert_eq!(delta.content.as_deref(), Some("Hello"));
}

pub(crate) fn one_shot_response<P: LlmProtocol + Default>() {
    let raw = r#"{"choices":[{"message":{"content":"Hi"},"index":0,"finish_reason":"stop"}]}"#;
    let response = P::default().parse_inference_response(raw).unwrap();
    let content = response.choices[0]
        .message
        .as_ref()
        .unwrap()
        .content
        .as_deref();
    assert_eq!(content, Some("Hi"));
}

pub(crate) fn display_and_debug<P: LlmProtocol + Default>(expected: &Provider) {
    let service = GenericLlmService::<P>::new("test-key", "model");
    assert!(service.to_string().contains(expected.name));
    let debug = format!("{service:?}");
    assert!(debug.contains(expected.name));
    assert!(debug.contains("model"));
}

/// Generate the shared provider checks in the invoking test module.
macro_rules! openai_compatible_provider_tests {
    ($protocol:ty {
        name: $name:expr,
        base_url: $base_url:expr,
        default_model: $default_model:expr $(,)?
    }) => {
        const PROVIDER: $crate::services::shared::generic_llm::provider_tests::Provider =
            $crate::services::shared::generic_llm::provider_tests::Provider {
                name: $name,
                base_url: $base_url,
                default_model: $default_model,
            };

        #[test]
        fn provider_default_configuration() {
            $crate::services::shared::generic_llm::provider_tests::default_configuration::<
                $protocol,
            >(&PROVIDER);
        }

        #[test]
        fn provider_explicit_model() {
            $crate::services::shared::generic_llm::provider_tests::explicit_model::<$protocol>(
                &PROVIDER,
            );
        }

        #[test]
        fn provider_builder_settings() {
            $crate::services::shared::generic_llm::provider_tests::builder_settings::<$protocol>();
        }

        #[test]
        fn provider_parses_streaming_chunk() {
            $crate::services::shared::generic_llm::provider_tests::streaming_chunk::<$protocol>();
        }

        #[test]
        fn provider_parses_one_shot_response() {
            $crate::services::shared::generic_llm::provider_tests::one_shot_response::<$protocol>();
        }

        #[test]
        fn provider_display_and_debug() {
            $crate::services::shared::generic_llm::provider_tests::display_and_debug::<$protocol>(
                &PROVIDER,
            );
        }
    };
}

pub(crate) use openai_compatible_provider_tests;
