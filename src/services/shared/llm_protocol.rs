// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! LLM protocol trait and shared types for building generic LLM services.
//!
//! The [`LlmProtocol`] trait captures the behavioral variation between LLM
//! providers (URL construction, auth headers, request/response formats).
//! Most methods have default implementations for OpenAI-compatible behavior.

use reqwest::{RequestBuilder, Response, StatusCode};
use serde::{Deserialize, Serialize};

use super::sse::SseError;
use crate::utils::errors::ErrorCategory;

// ---------------------------------------------------------------------------
// Errors
// ---------------------------------------------------------------------------

/// A conversation attachment that cannot be carried by a provider request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum AttachmentError {
    #[error("URL-backed file attachments require a file resolver")]
    UnresolvedUrl,
    #[error("This LLM protocol does not support inline files")]
    InlineFilesUnsupported,
    #[error("Missing inline file descriptor")]
    MissingDescriptor,
    #[error("The inline file adapter supports application/pdf")]
    UnsupportedMimeType,
    #[error("Inline PDF file_data must be a PDF base64 data URL")]
    MissingData,
    /// The data URL header is malformed or names another media type.
    #[error("{0}")]
    DataUrl(&'static str),
    #[error("Invalid base64 PDF data")]
    InvalidBase64,
    #[error("Inline PDF filename must be a string")]
    InvalidFilename,
}

/// A failed chat-completion exchange.
#[derive(Debug, thiserror::Error)]
pub enum LlmError {
    /// The conversation holds an attachment the request cannot carry.
    #[error(transparent)]
    Attachment(#[from] AttachmentError),
    /// The request was not delivered, or a one-shot response was not received.
    #[error("HTTP request failed: {0}")]
    Transport(#[source] reqwest::Error),
    /// The provider answered with a non-success status.
    #[error("{service} API error (HTTP {status}): {body}")]
    Status {
        service: &'static str,
        status: StatusCode,
        body: String,
    },
    /// The connection failed while the event stream was being read.
    #[error("SSE stream read error: {0}")]
    Stream(#[source] reqwest::Error),
    /// The event stream is not well-formed.
    #[error("SSE stream read error: {0}")]
    Sse(#[from] SseError),
    /// The provider reported a failure in an event of a successful response.
    /// `code` is the HTTP-style status some providers attach to it.
    #[error("{service} stream error: {message}")]
    Provider {
        service: &'static str,
        message: String,
        code: Option<u16>,
    },
    /// A one-shot response body is not a chat completion.
    #[error("Failed to decode {service} response: {source}")]
    Decode {
        service: &'static str,
        source: serde_json::Error,
    },
    /// A one-shot response carried no text.
    #[error("LLM response contained no text")]
    EmptyResponse,
    /// The model produced tool-call arguments that are not valid JSON.
    #[error("Tool call {function_name} has malformed arguments: {source}")]
    ToolArguments {
        function_name: String,
        tool_call_id: String,
        source: serde_json::Error,
    },
}

impl LlmError {
    /// Provider-independent classification for the pipeline's error frame.
    pub fn category(&self) -> ErrorCategory {
        match self {
            Self::Attachment(_) => ErrorCategory::InvalidRequest,
            Self::Transport(error) | Self::Stream(error) => {
                ErrorCategory::from_request_error(error)
            }
            Self::Status { status, .. } => ErrorCategory::from_http_status(status.as_u16()),
            Self::Provider { code, .. } => {
                code.map_or(ErrorCategory::Unknown, ErrorCategory::from_http_status)
            }
            Self::Sse(_)
            | Self::Decode { .. }
            | Self::EmptyResponse
            | Self::ToolArguments { .. } => ErrorCategory::Unknown,
        }
    }
}

/// Pass a successful response through; read the body of any other as the error.
pub(super) async fn ensure_success(
    service: &'static str,
    response: Response,
) -> Result<Response, LlmError> {
    let status = response.status();
    if status.is_success() {
        return Ok(response);
    }
    let body = response.text().await.unwrap_or_default();
    Err(LlmError::Status {
        service,
        status,
        body,
    })
}

// ---------------------------------------------------------------------------
// Shared OpenAI-compatible request/response types
// ---------------------------------------------------------------------------

/// Whether the provider streams a completion or returns it whole.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResponseMode {
    /// Server-sent events, with token usage reported in the final event.
    Streaming,
    /// A single JSON response.
    Complete,
}

/// Provider-independent inputs of one chat-completion request.
#[derive(Debug, Clone, Copy)]
pub struct CompletionParams<'a> {
    pub model: &'a str,
    pub messages: &'a [serde_json::Value],
    pub tools: Option<&'a [serde_json::Value]>,
    pub tool_choice: Option<&'a serde_json::Value>,
    pub temperature: Option<f64>,
    pub max_tokens: Option<u64>,
}

impl<'a> CompletionParams<'a> {
    /// A request for `messages` with no tools and the provider's sampling defaults.
    pub fn new(model: &'a str, messages: &'a [serde_json::Value]) -> Self {
        Self {
            model,
            messages,
            tools: None,
            tool_choice: None,
            temperature: None,
            max_tokens: None,
        }
    }
}

/// Request body for `/v1/chat/completions`.
///
/// `extra` holds the provider's open-ended fields. They are written at the top
/// level of the body and replace a typed field of the same name.
#[derive(Debug, Serialize)]
pub struct ChatCompletionRequest<'a> {
    pub model: &'a str,
    pub messages: &'a [serde_json::Value],
    pub stream: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stream_options: Option<StreamOptions>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub temperature: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_tokens: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tools: Option<&'a [serde_json::Value]>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tool_choice: Option<&'a serde_json::Value>,
    #[serde(flatten)]
    pub extra: serde_json::Map<String, serde_json::Value>,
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
    /// A failure reported inside an already successful response. Its shape
    /// differs between providers.
    #[serde(default)]
    pub error: Option<serde_json::Value>,
}

impl ChatCompletionChunk {
    /// The failure this chunk reports, if it carries a non-empty `error`.
    pub fn stream_error(&self, service: &'static str) -> Option<LlmError> {
        let (message, code) = match self.error.as_ref()? {
            serde_json::Value::String(message) if !message.is_empty() => (message.clone(), None),
            serde_json::Value::Object(error) if !error.is_empty() => {
                let message = match error.get("message").and_then(serde_json::Value::as_str) {
                    Some(message) => message.to_owned(),
                    None => serde_json::Value::Object(error.clone()).to_string(),
                };
                let code = error
                    .get("code")
                    .and_then(serde_json::Value::as_u64)
                    .and_then(|code| u16::try_from(code).ok());
                (message, code)
            }
            _ => return None,
        };
        Some(LlmError::Provider {
            service,
            message,
            code,
        })
    }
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
pub(crate) fn validate_inline_pdf_data_url(url: &str) -> Result<(), AttachmentError> {
    let encoded = crate::utils::helpers::data_url_base64(url, "application/pdf")
        .map_err(AttachmentError::DataUrl)?;
    let mut reader = base64::read::DecoderReader::new(
        encoded.as_bytes(),
        &base64::engine::general_purpose::STANDARD,
    );
    std::io::copy(&mut reader, &mut std::io::sink())
        .map(|_| ())
        .map_err(|_| AttachmentError::InvalidBase64)
}

/// Convert canonical Pipecat attachment parts in the private provider request.
fn adapt_file_parts(body: &mut serde_json::Value, inline_pdf: bool) -> Result<(), AttachmentError> {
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
                Some("file_url") => return Err(AttachmentError::UnresolvedUrl),
                Some("file_base64") if !inline_pdf => {
                    return Err(AttachmentError::InlineFilesUnsupported)
                }
                Some("file_base64") => {}
                _ => continue,
            }
            let file = part
                .get_mut("file")
                .and_then(serde_json::Value::as_object_mut)
                .ok_or(AttachmentError::MissingDescriptor)?;
            if !file
                .get("mime_type")
                .and_then(serde_json::Value::as_str)
                .is_some_and(|mime| mime.eq_ignore_ascii_case("application/pdf"))
            {
                return Err(AttachmentError::UnsupportedMimeType);
            }
            let data_url = file
                .get("file_data")
                .and_then(serde_json::Value::as_str)
                .ok_or(AttachmentError::MissingData)?;
            validate_inline_pdf_data_url(data_url)?;
            if !file
                .entry("filename")
                .or_insert_with(|| "".into())
                .is_string()
            {
                return Err(AttachmentError::InvalidFilename);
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
) -> Result<(), AttachmentError> {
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

    /// Build the request body for a streaming or one-shot completion,
    /// including the provider's [`extra_body_fields`](Self::extra_body_fields).
    fn build_body(&self, params: CompletionParams<'_>, mode: ResponseMode) -> serde_json::Value {
        let streaming = mode == ResponseMode::Streaming;
        serde_json::to_value(ChatCompletionRequest {
            model: params.model,
            messages: params.messages,
            stream: streaming,
            stream_options: streaming.then_some(StreamOptions {
                include_usage: true,
            }),
            temperature: params.temperature,
            max_tokens: params.max_tokens,
            tools: params.tools,
            tool_choice: params.tool_choice,
            extra: self.extra_body_fields(),
        })
        .expect("a request made of JSON values, strings and numbers always serializes")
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
        let params = CompletionParams::new("model", messages);
        let openai = OpenAiProtocol;
        let mut body = openai.build_body(params, ResponseMode::Streaming);
        finalize_request(&openai, "", &mut body).unwrap();
        assert_eq!(
            body["messages"][0]["content"],
            json!([image,{"type":"text","text":"Read this"},
            {"type":"file","file":{"filename":"report.pdf","file_data":data}}])
        );
        assert_eq!(source[0]["content"][2]["type"], "file_base64");

        let other = DeepgramLlmProtocol::default();
        let mut unsupported = other.build_body(params, ResponseMode::Complete);
        assert_eq!(
            finalize_request(&other, "", &mut unsupported),
            Err(AttachmentError::InlineFilesUnsupported)
        );
        let mut remote = json!({"messages":[{"role":"user","content":[{"type":"file_url","file":{"mime_type":"application/pdf","url":"https://example.invalid/report"}}]}]});
        assert_eq!(
            finalize_request(&openai, "", &mut remote),
            Err(AttachmentError::UnresolvedUrl)
        );
    }
}

#[cfg(test)]
mod request_tests {
    use super::*;
    use crate::services::openai::OpenAiProtocol;
    use serde_json::{json, Map, Value};

    struct Overriding;

    impl LlmProtocol for Overriding {
        fn service_name(&self) -> &'static str {
            "Overriding"
        }
        fn default_base_url(&self) -> &'static str {
            "http://localhost"
        }
        fn default_model(&self) -> &'static str {
            "model"
        }
        fn extra_body_fields(&self) -> Map<String, Value> {
            Map::from_iter([
                ("temperature".to_owned(), json!(0.25)),
                ("top_k".to_owned(), json!(40)),
            ])
        }
    }

    #[test]
    fn one_builder_produces_streaming_and_one_shot_bodies() {
        let messages = [json!({"role":"user","content":"hi"})];
        let tools = [json!({"type":"function","function":{"name":"lookup"}})];
        let tool_choice = json!("auto");
        let params = CompletionParams {
            model: "gpt-test",
            messages: &messages,
            tools: Some(&tools),
            tool_choice: Some(&tool_choice),
            temperature: Some(0.5),
            max_tokens: Some(64),
        };
        let shared = json!({
            "model": "gpt-test",
            "messages": [{"role":"user","content":"hi"}],
            "temperature": 0.5,
            "max_tokens": 64,
            "tools": [{"type":"function","function":{"name":"lookup"}}],
            "tool_choice": "auto",
        });

        let mut streaming = shared.clone();
        streaming["stream"] = json!(true);
        streaming["stream_options"] = json!({"include_usage": true});
        assert_eq!(
            OpenAiProtocol.build_body(params, ResponseMode::Streaming),
            streaming
        );

        let mut complete = shared;
        complete["stream"] = json!(false);
        assert_eq!(
            OpenAiProtocol.build_body(params, ResponseMode::Complete),
            complete
        );
    }

    #[test]
    fn unset_options_are_absent_from_the_body() {
        assert_eq!(
            OpenAiProtocol.build_body(CompletionParams::new("m", &[]), ResponseMode::Complete),
            json!({"model":"m","messages":[],"stream":false})
        );
    }

    #[test]
    fn provider_fields_join_the_top_level_and_replace_typed_fields() {
        let mut params = CompletionParams::new("m", &[]);
        params.temperature = Some(0.9);
        assert_eq!(
            Overriding.build_body(params, ResponseMode::Complete),
            json!({"model":"m","messages":[],"stream":false,"temperature":0.25,"top_k":40})
        );
    }

    #[test]
    fn errors_keep_their_classification_and_message() {
        let status = |code: u16| LlmError::Status {
            service: "OpenAI",
            status: StatusCode::from_u16(code).unwrap(),
            body: "{\"error\":\"denied\"}".into(),
        };
        assert_eq!(status(401).category(), ErrorCategory::Authentication);
        assert_eq!(status(429).category(), ErrorCategory::RateLimit);
        assert_eq!(status(503).category(), ErrorCategory::Server);
        assert_eq!(
            status(401).to_string(),
            "OpenAI API error (HTTP 401 Unauthorized): {\"error\":\"denied\"}"
        );

        let attachment = LlmError::from(AttachmentError::UnresolvedUrl);
        assert_eq!(attachment.category(), ErrorCategory::InvalidRequest);
        assert_eq!(
            attachment.to_string(),
            "URL-backed file attachments require a file resolver"
        );

        let malformed = LlmError::ToolArguments {
            function_name: "lookup".into(),
            tool_call_id: "call-1".into(),
            source: serde_json::from_str::<Value>("{\"q\":").unwrap_err(),
        };
        assert_eq!(malformed.category(), ErrorCategory::Unknown);
        assert!(malformed
            .to_string()
            .starts_with("Tool call lookup has malformed arguments: "));
    }

    #[test]
    fn a_chunk_reports_the_provider_failure_it_carries() {
        let failure = |chunk: Value| {
            serde_json::from_value::<ChatCompletionChunk>(chunk)
                .unwrap()
                .stream_error("Groq")
                .map(|error| (error.to_string(), error.category()))
        };
        assert_eq!(
            failure(json!({"error":{"message":"Rate limit reached","code":429}})),
            Some((
                "Groq stream error: Rate limit reached".to_owned(),
                ErrorCategory::RateLimit
            ))
        );
        assert_eq!(
            failure(json!({"error":{"message":"Bad output","code":"model_error"}})),
            Some((
                "Groq stream error: Bad output".to_owned(),
                ErrorCategory::Unknown
            ))
        );
        assert_eq!(
            failure(json!({"error":{"type":"overloaded"}})),
            Some((
                "Groq stream error: {\"type\":\"overloaded\"}".to_owned(),
                ErrorCategory::Unknown
            ))
        );
        assert_eq!(
            failure(json!({"error":"connection lost"})),
            Some((
                "Groq stream error: connection lost".to_owned(),
                ErrorCategory::Unknown
            ))
        );
        for healthy in [
            json!({"choices":[]}),
            json!({"error":null}),
            json!({"error":{}}),
            json!({"error":""}),
        ] {
            assert_eq!(failure(healthy.clone()), None, "{healthy}");
        }
    }
}
