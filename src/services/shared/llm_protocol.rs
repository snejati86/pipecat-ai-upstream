// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! LLM protocol trait and shared types for building generic LLM services.
//!
//! The [`LlmProtocol`] trait captures the behavioral variation between LLM
//! providers (URL construction, auth headers, request/response formats).
//! Most methods have default implementations for OpenAI-compatible behavior.

use reqwest::RequestBuilder;
use serde::{Deserialize, Serialize};

// ---------------------------------------------------------------------------
// Shared OpenAI-compatible request/response types
// ---------------------------------------------------------------------------

/// Request body for `/v1/chat/completions`.
#[derive(Debug, Serialize)]
pub struct ChatCompletionRequest {
    pub model: String,
    pub messages: Vec<serde_json::Value>,
    pub stream: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stream_options: Option<StreamOptions>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub temperature: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_tokens: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tools: Option<Vec<serde_json::Value>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tool_choice: Option<serde_json::Value>,
}

#[derive(Debug, Serialize)]
pub struct StreamOptions {
    pub include_usage: bool,
}

/// A single SSE chunk from a streaming completions endpoint.
#[derive(Debug, Deserialize)]
pub struct ChatCompletionChunk {
    #[serde(default)]
    pub id: String,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub choices: Vec<ChunkChoice>,
    #[serde(default)]
    pub usage: Option<UsageInfo>,
}

#[derive(Debug, Deserialize)]
pub struct ChunkChoice {
    #[serde(default)]
    pub index: usize,
    #[serde(default)]
    pub delta: Option<ChunkDelta>,
    #[serde(default)]
    pub finish_reason: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct ChunkDelta {
    #[serde(default)]
    pub role: Option<String>,
    #[serde(default)]
    pub content: Option<String>,
    #[serde(default)]
    pub tool_calls: Option<Vec<ChunkToolCall>>,
}

#[derive(Debug, Deserialize)]
pub struct ChunkToolCall {
    #[serde(default)]
    pub index: usize,
    #[serde(default)]
    pub id: Option<String>,
    #[serde(default)]
    pub function: Option<ChunkFunction>,
    #[serde(default)]
    pub r#type: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct ChunkFunction {
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub arguments: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct UsageInfo {
    #[serde(default)]
    pub prompt_tokens: u64,
    #[serde(default)]
    pub completion_tokens: u64,
    #[serde(default)]
    pub total_tokens: u64,
    #[serde(default)]
    pub prompt_tokens_details: Option<PromptTokensDetails>,
    #[serde(default)]
    pub completion_tokens_details: Option<CompletionTokensDetails>,
}

#[derive(Debug, Deserialize)]
pub struct PromptTokensDetails {
    #[serde(default)]
    pub cached_tokens: Option<u64>,
    #[serde(default)]
    pub cache_write_tokens: Option<u64>,
}

#[derive(Debug, Deserialize)]
pub struct CompletionTokensDetails {
    #[serde(default)]
    pub reasoning_tokens: Option<u64>,
}

/// Non-streaming completions response (used by `run_inference`).
#[derive(Debug, Deserialize)]
pub struct ChatCompletionResponse {
    #[serde(default)]
    pub choices: Vec<CompletionChoice>,
    #[serde(default)]
    pub usage: Option<UsageInfo>,
}

#[derive(Debug, Deserialize)]
pub struct CompletionChoice {
    #[serde(default)]
    pub message: Option<CompletionMessage>,
}

#[derive(Debug, Deserialize)]
pub struct CompletionMessage {
    #[serde(default)]
    pub content: Option<String>,
}

// ---------------------------------------------------------------------------
// LlmProtocol trait
// ---------------------------------------------------------------------------

/// Validate a direct canonical PDF attachment without retaining its decoded bytes.
pub(crate) fn validate_inline_pdf_data_url(url: &str) -> Result<(), &'static str> {
    let encoded = crate::utils::helpers::data_url_base64(url, "application/pdf")?;
    let mut reader = base64::read::DecoderReader::new(
        encoded.as_bytes(),
        &base64::engine::general_purpose::STANDARD,
    );
    std::io::copy(&mut reader, &mut std::io::sink())
        .map(|_| ())
        .map_err(|_| "Invalid base64 PDF data")
}

/// Convert canonical Pipecat attachment parts in the private provider request.
fn adapt_file_parts(body: &mut serde_json::Value, inline_pdf: bool) -> Result<(), &'static str> {
    let Some(messages) = body
        .get_mut("messages")
        .and_then(serde_json::Value::as_array_mut)
    else {
        return Ok(());
    };
    for message in messages {
        let Some(parts) = message
            .get_mut("content")
            .and_then(serde_json::Value::as_array_mut)
        else {
            continue;
        };
        for part in parts {
            match part.get("type").and_then(serde_json::Value::as_str) {
                Some("file_url") => {
                    return Err("URL-backed file attachments require a file resolver")
                }
                Some("file_base64") if !inline_pdf => {
                    return Err("This LLM protocol does not support inline files")
                }
                Some("file_base64") => {}
                _ => continue,
            }
            let file = part
                .get_mut("file")
                .and_then(serde_json::Value::as_object_mut)
                .ok_or("Missing inline file descriptor")?;
            if !file
                .get("mime_type")
                .and_then(serde_json::Value::as_str)
                .is_some_and(|mime| mime.eq_ignore_ascii_case("application/pdf"))
            {
                return Err("The inline file adapter supports application/pdf");
            }
            let data_url = file
                .get("file_data")
                .and_then(serde_json::Value::as_str)
                .ok_or("Inline PDF file_data must be a PDF base64 data URL")?;
            validate_inline_pdf_data_url(data_url)?;
            if !file
                .entry("filename")
                .or_insert_with(|| "".into())
                .is_string()
            {
                return Err("Inline PDF filename must be a string");
            }
            // Retain the already-owned data URL without copying its base64 payload.
            file.retain(|k, _| k == "filename" || k == "file_data");
            let object = part.as_object_mut().expect("validated file part");
            object.retain(|k, _| k == "type" || k == "file");
            object.insert("type".into(), "file".into());
        }
    }
    Ok(())
}

pub(super) fn finalize_request<P: LlmProtocol>(
    protocol: &P,
    base_url: &str,
    body: &mut serde_json::Value,
) -> Result<(), &'static str> {
    adapt_file_parts(body, protocol.supports_inline_pdf())?;
    protocol.adapt_request(base_url, body);
    Ok(())
}

/// Trait capturing behavioral variation between LLM providers.
///
/// All methods have default implementations for OpenAI-compatible behavior.
/// Override specific methods for providers with different APIs (e.g., Azure).
pub trait LlmProtocol: Send + Sync + 'static {
    /// Opt in when provisional requests are side-effect-free and the stream
    /// uses canonical OpenAI chat-completion text and function-call deltas.
    fn supports_eager_streaming(&self) -> bool {
        false
    }

    /// Accept inline PDF attachments encoded as OpenAI Chat Completions file parts.
    /// Other OpenAI-compatible endpoints must opt in explicitly.
    fn supports_inline_pdf(&self) -> bool {
        false
    }

    /// Human-readable provider name (e.g., "OpenAI", "Groq").
    fn service_name(&self) -> &'static str;

    /// Default base URL for the provider's API.
    fn default_base_url(&self) -> &'static str;

    /// Default model identifier (e.g., "gpt-4o").
    fn default_model(&self) -> &'static str;

    /// Build the streaming endpoint URL.
    ///
    /// Default appends `/chat/completions` to the base URL. Providers should
    /// include any path prefix (e.g., `/v1`) in their [`default_base_url`].
    fn streaming_url(&self, base_url: &str, _model: &str) -> String {
        format!("{}/chat/completions", base_url.trim_end_matches('/'))
    }

    /// Build the non-streaming endpoint URL (for `run_inference`).
    fn inference_url(&self, base_url: &str, model: &str) -> String {
        self.streaming_url(base_url, model)
    }

    /// Apply authentication headers to the request.
    fn apply_auth(&self, builder: RequestBuilder, api_key: &str) -> RequestBuilder {
        builder.header("Authorization", format!("Bearer {}", api_key))
    }

    /// Provider-specific fields to merge into the request body.
    ///
    /// Override this to inject extra fields (e.g., `safe_prompt` for Mistral,
    /// `top_k` for Together) without duplicating the entire body builder.
    /// The default returns an empty map.
    fn extra_body_fields(&self) -> serde_json::Map<String, serde_json::Value> {
        serde_json::Map::new()
    }

    /// Whether requests can include messages with the OpenAI developer role.
    fn supports_developer_role(&self) -> bool {
        true
    }

    /// Finalize a streaming or one-shot request before the client sends it.
    fn adapt_request(&self, _base_url: &str, body: &mut serde_json::Value) {
        if !self.supports_developer_role() {
            convert_developer_messages(body);
        }
    }

    /// Build the streaming request body.
    fn build_streaming_body(
        &self,
        model: &str,
        messages: &[serde_json::Value],
        tools: &Option<Vec<serde_json::Value>>,
        tool_choice: &Option<serde_json::Value>,
        temperature: Option<f64>,
        max_tokens: Option<u64>,
    ) -> serde_json::Value {
        let mut body = serde_json::to_value(ChatCompletionRequest {
            model: model.to_string(),
            messages: messages.to_vec(),
            stream: true,
            stream_options: Some(StreamOptions {
                include_usage: true,
            }),
            temperature,
            max_tokens,
            tools: tools.clone(),
            tool_choice: tool_choice.clone(),
        })
        .expect("ChatCompletionRequest serialization should never fail");

        let extras = self.extra_body_fields();
        if !extras.is_empty() {
            if let serde_json::Value::Object(ref mut map) = body {
                map.extend(extras);
            }
        }

        body
    }

    /// Build the non-streaming request body (for `run_inference`).
    fn build_inference_body(
        &self,
        model: &str,
        messages: &[serde_json::Value],
        tools: &Option<Vec<serde_json::Value>>,
        tool_choice: &Option<serde_json::Value>,
        temperature: Option<f64>,
        max_tokens: Option<u64>,
    ) -> serde_json::Value {
        let mut body = serde_json::to_value(ChatCompletionRequest {
            model: model.to_string(),
            messages: messages.to_vec(),
            stream: false,
            stream_options: None,
            temperature,
            max_tokens,
            tools: tools.clone(),
            tool_choice: tool_choice.clone(),
        })
        .expect("ChatCompletionRequest serialization should never fail");

        let extras = self.extra_body_fields();
        if !extras.is_empty() {
            if let serde_json::Value::Object(ref mut map) = body {
                map.extend(extras);
            }
        }

        body
    }

    /// Parse a streaming SSE data payload into a chunk.
    fn parse_streaming_data(&self, data: &str) -> Result<ChatCompletionChunk, serde_json::Error> {
        serde_json::from_str(data)
    }

    /// Parse a non-streaming inference response body.
    fn parse_inference_response(
        &self,
        body: &str,
    ) -> Result<ChatCompletionResponse, serde_json::Error> {
        serde_json::from_str(body)
    }

    /// Format the assistant message for a tool call result.
    fn format_tool_call_message(
        &self,
        tool_call_id: &str,
        function_name: &str,
        arguments: &str,
    ) -> serde_json::Value {
        serde_json::json!({
            "role": "assistant",
            "tool_calls": [{
                "id": tool_call_id,
                "type": "function",
                "function": {
                    "name": function_name,
                    "arguments": arguments,
                }
            }]
        })
    }

    /// Format the tool result message.
    fn format_tool_result_message(&self, tool_call_id: &str, result: &str) -> serde_json::Value {
        serde_json::json!({
            "role": "tool",
            "tool_call_id": tool_call_id,
            "content": result,
        })
    }
}

/// Providers that predate the developer role receive these messages as user messages.
pub(crate) fn convert_developer_messages(body: &mut serde_json::Value) {
    if let Some(messages) = body
        .get_mut("messages")
        .and_then(serde_json::Value::as_array_mut)
    {
        for message in messages {
            if message["role"] == "developer" {
                message["role"] = "user".into();
            }
        }
    }
}

#[cfg(test)]
mod file_tests {
    use super::*;
    use crate::services::{deepgram_llm::DeepgramLlmProtocol, openai::OpenAiProtocol};
    use serde_json::json;

    #[test]
    fn validates_inline_pdf_headers_and_base64_without_fetching() {
        assert!(
            validate_inline_pdf_data_url("data:Application/PDF;charset=utf-8;BASE64,JVBERg==")
                .is_ok()
        );
        for malformed in [
            "https://example.invalid/report.pdf",
            "data:image/png;base64,JVBERg==",
            "data:application/pdf;charset=;base64,JVBERg==",
            "data:application/pdf,JVBERg==",
            "data:application/pdf;base64,!invalid",
            "data:application/pdf;base64,JVBERg==c3VyYQ==",
        ] {
            assert!(
                validate_inline_pdf_data_url(malformed).is_err(),
                "{malformed}"
            );
        }
    }

    #[test]
    fn canonical_pdf_is_adapted_only_by_an_opted_in_protocol() {
        let data = "data:application/pdf;base64,JVBERg==";
        let image = json!({"type":"image_url","image_url":{"url":"data:image/png;base64,eA=="}});
        let source = json!([{"role":"user","content":[image,{"type":"text","text":"Read this"},
            {"type":"file_base64","file":{"mime_type":"application/pdf","file_data":data,"filename":"report.pdf"}}]}]);
        let messages = source.as_array().unwrap();
        let openai = OpenAiProtocol;
        let mut body = openai.build_streaming_body("model", messages, &None, &None, None, None);
        finalize_request(&openai, "", &mut body).unwrap();
        assert_eq!(
            body["messages"][0]["content"],
            json!([image,{"type":"text","text":"Read this"},
            {"type":"file","file":{"filename":"report.pdf","file_data":data}}])
        );
        assert_eq!(source[0]["content"][2]["type"], "file_base64");

        let other = DeepgramLlmProtocol::default();
        let mut unsupported =
            other.build_inference_body("model", messages, &None, &None, None, None);
        assert!(finalize_request(&other, "", &mut unsupported).is_err());
        let mut remote = json!({"messages":[{"role":"user","content":[{"type":"file_url","file":{"mime_type":"application/pdf","url":"https://example.invalid/report"}}]}]});
        assert!(finalize_request(&openai, "", &mut remote).is_err());
    }
}
