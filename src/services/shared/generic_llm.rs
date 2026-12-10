// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! Generic LLM service powered by an [`LlmProtocol`] implementation.
//!
//! [`GenericLlmService`] handles the shared pipeline integration (frame
//! processing, SSE streaming, tool call accumulation, metrics emission) while
//! delegating provider-specific behavior to the protocol.

mod eager;
#[cfg(test)]
pub(crate) mod provider_tests;
#[cfg(test)]
mod stream_tests;

use std::time::{Duration, Instant};
use std::{collections::BTreeMap, fmt};

use async_trait::async_trait;
use futures_util::StreamExt;
use tracing::{debug, error, warn};

use super::llm_extension::{Extensions, LlmExtension};
use super::tool_context::{ToolContext, ASYNC_INSTRUCTIONS};
use crate::frames::frame_enum::FrameEnum;
use crate::frames::{
    ErrorFrame, FunctionCallFromLLM, FunctionCallsStartedFrame, LLMFullResponseEndFrame,
    LLMFullResponseStartFrame, LLMTextFrame, MetricsFrame,
};
use crate::metrics::{LLMTokenUsage, LLMUsageMetricsData, MetricRecord, TTFBMetricsData};
use crate::processors::aggregators::llm_response::collect_assistant_text;
use crate::processors::processor::{Processor, ProcessorContext, ProcessorWeight};
use crate::processors::FrameDirection;
use crate::services::shared::llm_protocol::{
    ensure_success, finalize_request, validate_inline_pdf_data_url, AttachmentError,
    ChatCompletionResponse, CompletionParams, LlmError, LlmProtocol, ResponseMode, UsageInfo,
};
use crate::services::shared::sse::{SseEvent, SseParser};
use crate::services::{AIService, LLMService};

#[derive(Default)]
struct ToolCallDelta {
    id: String,
    name: String,
    arguments: String,
}

/// What one streamed response has produced so far.
struct StreamedResponse {
    text: String,
    calls: BTreeMap<usize, ToolCallDelta>,
    usage: Option<UsageInfo>,
    /// The model reported by the provider, or the requested one until it does.
    model: String,
    /// When the request was sent, until the first choice has been timed.
    ttfb_start: Option<Instant>,
    /// A first-byte time measured while the response was prefetched.
    prefetched_ttfb: Option<Duration>,
}

/// The text of the first choice in a one-shot completion.
fn first_choice_text(response: ChatCompletionResponse) -> Option<String> {
    response
        .choices
        .into_iter()
        .next()
        .and_then(|choice| choice.message)
        .and_then(|message| message.content)
}

/// Send a one-shot request and return the body of a successful response.
async fn fetch_body(
    service: &'static str,
    request: reqwest::RequestBuilder,
) -> Result<String, LlmError> {
    let transport = |error: reqwest::Error| LlmError::Transport(error.without_url());
    let response = request.send().await.map_err(transport)?;
    let response = ensure_success(service, response).await?;
    response.text().await.map_err(transport)
}

/// Decode streamed tool-call arguments; a call without any takes no arguments.
fn parse_tool_arguments(raw: &str) -> Result<serde_json::Value, serde_json::Error> {
    if raw.trim().is_empty() {
        Ok(serde_json::json!({}))
    } else {
        serde_json::from_str(raw)
    }
}

/// A generic LLM service parameterized by an [`LlmProtocol`].
///
/// One implementation serves every OpenAI-compatible provider; whatever
/// differs between providers is delegated to `P`.
pub struct GenericLlmService<P: LlmProtocol> {
    pub(crate) protocol: P,
    eager: Option<eager::Pending>,
    pub(crate) id: u64,
    /// Derived from the provider and model; written only by `set_model`.
    name: String,
    pub(crate) api_key: String,
    model: String,
    pub(crate) base_url: String,
    pub(crate) client: reqwest::Client,
    pub(crate) messages: Vec<serde_json::Value>,
    pub(crate) tools: Option<Vec<serde_json::Value>>,
    pub(crate) tool_choice: Option<serde_json::Value>,
    pub(crate) temperature: Option<f64>,
    pub(crate) max_tokens: Option<u64>,
    skip_tts: Option<bool>,
    group_parallel_tools: bool,
    tool_context: ToolContext,
    async_tool_instructions: bool,
    user_speaking: bool,
    bot_speaking: bool,
    tool_inference_owed: bool,
    enable_ttfb: bool,
    enable_usage: bool,
    initial_ttfb_only: bool,
    system_instruction: Option<String>,
    appended_instructions: Vec<String>,
    extensions: Extensions,
}

impl<P: LlmProtocol + Default> GenericLlmService<P> {
    /// Create a service for `model` with the default protocol configuration.
    ///
    /// The model identifier is sent to the provider as given. Use
    /// [`from_api_key`](Self::from_api_key) for the provider's default model.
    pub fn new(api_key: impl Into<String>, model: impl Into<String>) -> Self {
        Self::with_protocol(P::default(), api_key).with_model(model)
    }

    /// Create a service for the provider's default model.
    pub fn from_api_key(api_key: impl Into<String>) -> Self {
        Self::with_protocol(P::default(), api_key)
    }
}

impl<P: LlmProtocol> GenericLlmService<P> {
    /// Create a service for the default model of a specific protocol instance.
    pub fn with_protocol(protocol: P, api_key: impl Into<String>) -> Self {
        let model = protocol.default_model().to_owned();
        Self {
            id: crate::utils::id::obj_id(),
            name: Self::display_name(&protocol, &model),
            base_url: protocol.default_base_url().to_string(),
            model,
            protocol,
            eager: None,
            api_key: api_key.into(),
            client: reqwest::Client::builder()
                .timeout(std::time::Duration::from_secs(90))
                .connect_timeout(std::time::Duration::from_secs(10))
                .build()
                .expect("failed to build HTTP client"),
            messages: Vec::new(),
            tools: None,
            tool_choice: None,
            temperature: None,
            max_tokens: None,
            skip_tts: None,
            group_parallel_tools: true,
            tool_context: ToolContext::default(),
            async_tool_instructions: false,
            user_speaking: false,
            bot_speaking: false,
            tool_inference_owed: false,
            enable_ttfb: false,
            enable_usage: false,
            initial_ttfb_only: false,
            system_instruction: None,
            appended_instructions: Vec::new(),
            extensions: Extensions::default(),
        }
    }

    fn display_name(protocol: &P, model: &str) -> String {
        format!("{}LLMService({})", protocol.service_name(), model)
    }

    /// Select `model` and rename the processor after it.
    fn set_model(&mut self, model: String) {
        self.name = Self::display_name(&self.protocol, &model);
        self.model = model;
    }

    /// Builder: set the model identifier.
    pub fn with_model(mut self, model: impl Into<String>) -> Self {
        self.set_model(model.into());
        self
    }

    /// Builder: set a custom base URL.
    pub fn with_base_url(mut self, base_url: impl Into<String>) -> Self {
        self.base_url = base_url.into();
        self
    }

    /// Builder: set the sampling temperature.
    pub fn with_temperature(mut self, temperature: f64) -> Self {
        self.temperature = Some(temperature);
        self
    }

    /// Builder: set the maximum number of tokens in the response.
    pub fn with_max_tokens(mut self, max_tokens: u64) -> Self {
        self.max_tokens = Some(max_tokens);
        self
    }

    /// Group tool calls from each response by default, as in Pipecat 1.18.0.
    /// Pass false to allow each result to independently resume inference.
    pub fn with_group_parallel_tools(mut self, enabled: bool) -> Self {
        self.group_parallel_tools = enabled;
        self
    }

    /// Include upstream guidance from the first request when registering tools
    /// that keep running across turns. Receiving an asynchronous call also enables it.
    pub fn with_async_tool_instructions(mut self, enabled: bool) -> Self {
        self.async_tool_instructions = enabled;
        self
    }

    pub fn with_system_instruction(mut self, instruction: impl Into<String>) -> Self {
        self.system_instruction = Some(instruction.into());
        self
    }

    pub fn append_system_instruction(&mut self, instruction: impl Into<String>) {
        self.appended_instructions.push(instruction.into());
    }

    /// Attach one extension of this type. A running service sets it up immediately.
    pub async fn add_extension(&mut self, extension: impl LlmExtension) -> bool {
        self.extensions.add(extension).await
    }

    pub async fn remove_extension<E: LlmExtension>(&mut self) -> bool {
        self.extensions.remove::<E>().await
    }

    fn apply_instructions(&self, body: &mut serde_json::Value) {
        let parts: Vec<_> = self
            .system_instruction
            .as_deref()
            .into_iter()
            .chain(self.appended_instructions.iter().map(String::as_str))
            .chain(self.extensions.instructions())
            .chain(
                (self.async_tool_instructions
                    && !self
                        .extensions
                        .instructions()
                        .any(|p| p.contains(ASYNC_INSTRUCTIONS)))
                .then_some(ASYNC_INSTRUCTIONS),
            )
            .filter(|part| !part.is_empty())
            .collect();
        if !parts.is_empty() {
            if let Some(messages) = body
                .get_mut("messages")
                .and_then(serde_json::Value::as_array_mut)
            {
                messages.insert(
                    0,
                    serde_json::json!({"role":"system", "content":parts.join("\n\n")}),
                );
            }
        }
    }

    async fn resume_tool_inference(&mut self, ctx: &ProcessorContext) {
        if self.tool_inference_owed && !self.user_speaking && !self.bot_speaking {
            self.process_streaming_response(ctx).await;
        }
    }

    /// Summarize off the pipeline's audio-processing path with a separate
    /// non-streaming OpenAI-compatible request. Conversation tools, history
    /// and assistant instructions do not participate in this inference.
    fn start_summary(
        &self,
        request: crate::frames::LLMContextSummaryRequestFrame,
        ctx: &ProcessorContext,
    ) {
        let inference = crate::processors::aggregators::summary::generate(self, request);
        let sender = ctx.downstream_sender();
        let cancelled = ctx.cancel_token().clone();
        tokio::spawn(async move {
            tokio::select! {
                _ = cancelled.cancelled() => {},
                result = inference => { let _ = sender.send(result.into()); }
            }
        });
    }

    /// The body of a conversational request: `messages` with this service's
    /// tools, sampling settings and instructions.
    fn conversation_body(
        &self,
        messages: &[serde_json::Value],
        mode: ResponseMode,
    ) -> Result<serde_json::Value, AttachmentError> {
        let params = CompletionParams {
            model: &self.model,
            messages,
            tools: self.tools.as_deref(),
            tool_choice: self.tool_choice.as_ref(),
            temperature: self.temperature,
            max_tokens: self.max_tokens,
        };
        let mut body = self.protocol.build_body(params, mode);
        self.extensions.add_builtin_tools(&mut body);
        self.apply_instructions(&mut body);
        finalize_request(&self.protocol, &self.base_url, &mut body)?;
        Ok(body)
    }

    fn streaming_request(
        &self,
        messages: &[serde_json::Value],
    ) -> Result<(String, serde_json::Value), AttachmentError> {
        let url = self.protocol.streaming_url(&self.base_url, &self.model);
        let body = self.conversation_body(messages, ResponseMode::Streaming)?;
        Ok((url, body))
    }

    fn request_builder(&self, url: &str, body: &serde_json::Value) -> reqwest::RequestBuilder {
        let builder = self
            .client
            .post(url)
            .header("Content-Type", "application/json");
        self.protocol.apply_auth(builder, &self.api_key).json(body)
    }

    /// Run one non-streaming inference over `messages` with this service's
    /// tools, sampling settings and instructions.
    ///
    /// Returns `None` when the provider's first choice carries no text.
    pub async fn complete(
        &self,
        messages: &[serde_json::Value],
    ) -> Result<Option<String>, LlmError> {
        let service = self.protocol.service_name();
        let url = self.protocol.inference_url(&self.base_url, &self.model);
        let body = self.conversation_body(messages, ResponseMode::Complete)?;
        let text = fetch_body(service, self.request_builder(&url, &body)).await?;
        let response = self
            .protocol
            .parse_inference_response(&text)
            .map_err(|source| LlmError::Decode { service, source })?;
        Ok(first_choice_text(response))
    }

    /// Report a failed exchange to the pipeline as a non-fatal error.
    async fn report(&mut self, error: &LlmError, ctx: &ProcessorContext) {
        let frame = ErrorFrame::non_fatal(error.to_string()).with_category(error.category());
        self.extensions
            .send(frame.into(), FrameDirection::Upstream, ctx)
            .await;
    }

    fn prediction_request(
        &self,
        text: &str,
    ) -> Result<(String, serde_json::Value), AttachmentError> {
        let mut messages = self.messages.clone();
        messages.push(serde_json::json!({"role":"user","content":text}));
        self.streaming_request(&messages)
    }

    fn start_eager(&mut self, p: &crate::turns::eager::Prediction, ctx: &ProcessorContext) {
        self.eager.take();
        // Extension hooks may rewrite context or perform external work. Only
        // the ordinary committed inference may invoke unclassified hooks.
        // Hosted provider tools can execute remotely before a local verdict.
        let local_tools = self.tools.as_ref().is_none_or(|tools| {
            tools.iter().all(|tool| {
                tool.get("type").and_then(serde_json::Value::as_str) == Some("function")
            })
        });
        if !p.open()
            || !self.protocol.supports_eager_streaming()
            || !self.extensions.is_empty()
            || !local_tools
        {
            return;
        }
        let Ok((url, body)) = self.prediction_request(&p.text) else {
            return;
        };
        let builder = self.request_builder(&url, &body);
        self.eager = Some(eager::Pending::start(p.clone(), url, body, builder, ctx));
    }

    fn claim_eager(
        &mut self,
        append: &crate::frames::LLMMessagesAppendFrame,
    ) -> Option<eager::Pending> {
        let pending = self.eager.take()?;
        let id = append
            .fields
            .metadata
            .as_ref()?
            .get(crate::turns::eager::META)?
            .as_u64()?;
        if pending.prediction.id != id
            || !pending.prediction.confirmed()
            || !self.extensions.is_empty()
        {
            return None;
        }
        let [message] = append.messages.as_slice() else {
            return None;
        };
        if message.get("role")?.as_str()? != "user"
            || !pending
                .prediction
                .config
                .match_policy
                .matches(&pending.prediction.text, message.get("content")?.as_str()?)
        {
            return None;
        }
        // Compare the complete provider request apart from accepted spelling
        // differences in the committed transcript. Settings/history changes
        // can invalidate a prediction while its HTTP request is outstanding.
        let mut prediction_message = message.clone();
        prediction_message["content"] =
            serde_json::Value::String(pending.prediction.text.to_string());
        let mut messages = self.messages.clone();
        messages.push(prediction_message);
        let (url, body) = self.streaming_request(&messages).ok()?;
        (pending.url == url && pending.body == body).then_some(pending)
    }

    /// Execute a streaming chat-completion call and send resulting frames via context.
    async fn process_streaming_response(&mut self, ctx: &ProcessorContext) {
        self.eager.take();
        self.process_stream(ctx, None).await
    }

    /// Obtain a successful streaming response, reusing a confirmed prefetch.
    async fn open_stream(
        &self,
        url: &str,
        body: &serde_json::Value,
        pending: Option<eager::Pending>,
    ) -> Result<eager::BufferedResponse, LlmError> {
        if let Some(pending) = pending {
            if let Some(held) = pending.finish().await {
                return Ok(held);
            }
        }
        let sent_at = Instant::now();
        let response = self
            .request_builder(url, body)
            .send()
            .await
            .map_err(LlmError::Transport)?;
        let response = ensure_success(self.protocol.service_name(), response).await?;
        Ok(eager::BufferedResponse {
            response,
            prefix: Vec::new(),
            sent_at,
            ttfb: None,
        })
    }

    async fn process_stream(&mut self, ctx: &ProcessorContext, pending: Option<eager::Pending>) {
        let _request_span = ctx
            .tracing_context
            .as_ref()
            .and_then(|context| context.llm_request(self.protocol.service_name(), &self.model));
        self.tool_inference_owed = false;
        self.extensions.before_inference(&mut self.messages);
        let (url, body) = match self.streaming_request(&self.messages) {
            Ok(request) => request,
            Err(reason) => {
                self.report(&reason.into(), ctx).await;
                return;
            }
        };
        debug!(
            model = %self.model,
            messages = self.messages.len(),
            "Starting streaming chat completion"
        );

        let opened = tokio::select! {
            biased;
            _ = ctx.interruption_token().cancelled() => return,
            _ = ctx.cancel_token().cancelled() => return,
            opened = self.open_stream(&url, &body, pending) => opened,
        };
        let opened = match opened {
            Ok(opened) => opened,
            Err(error) => {
                error!(%error, "Chat completion request failed");
                self.report(&error, ctx).await;
                return;
            }
        };

        // If the event loop below is interrupted, no matching
        // LLMFullResponseEndFrame is emitted. Downstream aggregators rely on
        // the InterruptionFrame, dispatched by the pipeline after this method
        // returns, to reset their state.
        let mut start = LLMFullResponseStartFrame::new();
        start.skip_tts = self.skip_tts;
        self.extensions
            .send(start.into(), FrameDirection::Downstream, ctx)
            .await;

        let mut streamed = StreamedResponse {
            text: String::new(),
            calls: BTreeMap::new(),
            usage: None,
            model: self.model.clone(),
            ttfb_start: self.enable_ttfb.then_some(opened.sent_at),
            prefetched_ttfb: opened.ttfb,
        };
        let mut prefix = (!opened.prefix.is_empty()).then_some(opened.prefix);
        let mut sse_parser = SseParser::new();
        let mut byte_stream = opened.response.bytes_stream();

        let failure = 'stream: loop {
            // Race the next chunk against the interruption token so an
            // interruption does not wait for the provider's next write.
            let chunk = if let Some(held) = prefix.take() {
                Some(held.into())
            } else {
                tokio::select! {
                    biased;
                    _ = ctx.interruption_token().cancelled() => {
                        debug!("LLM: SSE streaming interrupted");
                        break 'stream None;
                    }
                    chunk = byte_stream.next() => match chunk {
                        Some(Ok(bytes)) => Some(bytes),
                        Some(Err(error)) => break 'stream Some(LlmError::Stream(error)),
                        None => None,
                    },
                }
            };

            // A clean end of the body completes a final line that has no terminator.
            let events = match &chunk {
                Some(bytes) => match sse_parser.feed_bytes(bytes) {
                    Ok(events) => events,
                    Err(error) => break 'stream Some(error.into()),
                },
                None => sse_parser.finish().into_iter().collect(),
            };
            for event in events {
                let SseEvent::Data { data, .. } = event else {
                    break 'stream None;
                };
                if let Err(error) = self.handle_stream_data(&data, &mut streamed, ctx).await {
                    break 'stream Some(error);
                }
                if ctx.is_interrupted() {
                    debug!("LLM: interrupted between SSE events");
                    break 'stream None;
                }
            }
            if chunk.is_none() {
                break 'stream None;
            }
        };
        drop(byte_stream);

        if let Some(error) = &failure {
            error!(%error, "Chat completion stream failed");
            self.report(error, ctx).await;
        }

        if let Some(usage) = streamed.usage.filter(|_| self.enable_usage) {
            let value = LLMTokenUsage {
                prompt_tokens: usage.prompt_tokens,
                completion_tokens: usage.completion_tokens,
                total_tokens: usage.total_tokens,
                cache_read_input_tokens: usage
                    .prompt_tokens_details
                    .as_ref()
                    .and_then(|d| d.cached_tokens)
                    .unwrap_or(0),
                cache_creation_input_tokens: usage
                    .prompt_tokens_details
                    .as_ref()
                    .and_then(|d| d.cache_write_tokens)
                    .unwrap_or(0),
                reasoning_tokens: usage
                    .completion_tokens_details
                    .and_then(|d| d.reasoning_tokens),
            };
            let record = MetricRecord::LlmUsage(LLMUsageMetricsData {
                processor: self.name.clone(),
                model: Some(streamed.model),
                value,
            });
            self.extensions
                .send(
                    MetricsFrame::from_records(vec![record]).into(),
                    FrameDirection::Downstream,
                    ctx,
                )
                .await;
        }

        // An interrupted response is neither finalized nor ended: its tool
        // calls may be incomplete, and the InterruptionFrame that the pipeline
        // dispatches after this returns resets downstream state.
        if ctx.is_interrupted() {
            debug!("LLM: skipping finalization due to interruption");
            return;
        }

        // A failed stream may have cut a tool call short, so none are started.
        // The response still ends, and keeps the text that was already pushed.
        let assistant_index = self.messages.len();
        if failure.is_none() {
            self.start_tool_calls(streamed.calls, ctx).await;
        }
        let mut response_text = streamed.text;
        let mut end = LLMFullResponseEndFrame::new();
        end.skip_tts = self.skip_tts;
        self.extensions
            .send_observed(end.into(), FrameDirection::Downstream, ctx, |filtered| {
                if let Some(marker) = collect_assistant_text(&mut response_text, filtered) {
                    self.messages.insert(
                        assistant_index,
                        serde_json::json!({"role":"assistant","content":marker}),
                    );
                }
            })
            .await;
        let response = response_text.trim();
        if !response.is_empty() {
            self.messages.insert(
                assistant_index,
                serde_json::json!({"role":"assistant","content":response}),
            );
        }
    }

    /// Apply one streamed completion chunk: metrics, tool-call deltas and text.
    ///
    /// A chunk that is not valid JSON is skipped; one in which the provider
    /// reports a failure ends the stream.
    async fn handle_stream_data(
        &mut self,
        data: &str,
        streamed: &mut StreamedResponse,
        ctx: &ProcessorContext,
    ) -> Result<(), LlmError> {
        let chunk = match self.protocol.parse_streaming_data(data) {
            Ok(chunk) => chunk,
            Err(error) => {
                warn!(%error, %data, "Failed to parse SSE chunk JSON");
                return Ok(());
            }
        };
        if let Some(error) = chunk.stream_error(self.protocol.service_name()) {
            return Err(error);
        }

        if let Some(model) = chunk.model {
            streamed.model = model;
        }
        if let Some(usage) = chunk.usage {
            streamed.usage = Some(usage);
        }
        let Some(choice) = chunk.choices.into_iter().next() else {
            return Ok(());
        };
        if let Some(start) = streamed.ttfb_start.take() {
            let record = MetricRecord::Ttfb(TTFBMetricsData {
                processor: self.name.clone(),
                model: Some(streamed.model.clone()),
                value: streamed
                    .prefetched_ttfb
                    .take()
                    .unwrap_or_else(|| start.elapsed())
                    .as_secs_f64(),
            });
            self.extensions
                .send(
                    MetricsFrame::from_records(vec![record]).into(),
                    FrameDirection::Downstream,
                    ctx,
                )
                .await;
            if self.initial_ttfb_only {
                self.enable_ttfb = false;
            }
        }
        let Some(delta) = choice.delta else {
            return Ok(());
        };

        for tool_call in delta.tool_calls.into_iter().flatten() {
            let call = streamed.calls.entry(tool_call.index).or_default();
            if let Some(function) = tool_call.function {
                if let Some(name) = function.name {
                    call.name.push_str(&name);
                }
                if let Some(arguments) = function.arguments {
                    call.arguments.push_str(&arguments);
                }
            }
            if let Some(id) = tool_call.id {
                call.id = id;
            }
        }
        if let Some(content) = delta.content.filter(|content| !content.is_empty()) {
            let mut text = LLMTextFrame::new(content);
            text.skip_tts = self.skip_tts;
            let response_text = &mut streamed.text;
            self.extensions
                .send_observed(text.into(), FrameDirection::Downstream, ctx, |filtered| {
                    if let Some(marker) = collect_assistant_text(response_text, filtered) {
                        self.messages
                            .push(serde_json::json!({"role":"assistant","content":marker}));
                    }
                })
                .await;
        }
        Ok(())
    }

    /// Announce and push the tool calls of a completely received response.
    ///
    /// A call whose arguments are not valid JSON is reported and left out: it
    /// is neither started nor recorded in the conversation.
    async fn start_tool_calls(
        &mut self,
        calls: BTreeMap<usize, ToolCallDelta>,
        ctx: &ProcessorContext,
    ) {
        let mut function_calls = Vec::new();
        for call in calls.into_values().filter(|call| !call.name.is_empty()) {
            match parse_tool_arguments(&call.arguments) {
                Ok(arguments) => function_calls.push(FunctionCallFromLLM {
                    function_name: call.name,
                    tool_call_id: call.id,
                    arguments,
                    context: serde_json::Value::Array(self.messages.clone()),
                }),
                Err(source) => {
                    let error = LlmError::ToolArguments {
                        function_name: call.name,
                        tool_call_id: call.id,
                        source,
                    };
                    warn!(%error, "Skipping tool call");
                    self.report(&error, ctx).await;
                }
            }
        }

        let function_calls = self.extensions.filter_calls(function_calls).await;
        if function_calls.is_empty() {
            return;
        }
        let mut started = FunctionCallsStartedFrame::new(function_calls);
        if self.group_parallel_tools {
            started.group_id = Some(crate::utils::helpers::generate_unique_id("tool-group"));
        }
        for call in &mut started.function_calls {
            if call.tool_call_id.is_empty() {
                call.tool_call_id = crate::utils::helpers::generate_unique_id("tool");
            }
        }
        self.tool_context.announce(
            &mut self.messages,
            &started.function_calls,
            started.group_id.clone(),
        );
        self.extensions
            .send(started.into(), FrameDirection::Downstream, ctx)
            .await;
    }
}

// ---------------------------------------------------------------------------
// Summary inference
// ---------------------------------------------------------------------------

impl<P: LlmProtocol> crate::processors::aggregators::summary::SummaryModel
    for GenericLlmService<P>
{
    fn summarize(
        &self,
        messages: &[serde_json::Value],
        max_tokens: usize,
    ) -> futures_util::future::BoxFuture<'static, Result<String, String>> {
        let service = self.protocol.service_name();
        let mut params = CompletionParams::new(&self.model, messages);
        params.max_tokens = Some(max_tokens as u64);
        let mut body = self.protocol.build_body(params, ResponseMode::Complete);
        if let Err(reason) = finalize_request(&self.protocol, &self.base_url, &mut body) {
            return Box::pin(async move { Err(reason.to_string()) });
        }
        let url = self.protocol.inference_url(&self.base_url, &self.model);
        let request = self
            .protocol
            .apply_auth(self.client.post(url), &self.api_key)
            .json(&body);
        Box::pin(async move {
            let summarize = async {
                let text = fetch_body(service, request).await?;
                let response = serde_json::from_str(&text)
                    .map_err(|source| LlmError::Decode { service, source })?;
                Ok::<_, LlmError>(first_choice_text(response).unwrap_or_default())
            };
            // The summary trait carries failures as text.
            summarize.await.map_err(|error| error.to_string())
        })
    }
}

// ---------------------------------------------------------------------------
// Debug / Display
// ---------------------------------------------------------------------------

impl<P: LlmProtocol> fmt::Debug for GenericLlmService<P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GenericLlmService")
            .field("provider", &self.protocol.service_name())
            .field("id", &self.id)
            .field("name", &self.name)
            .field("model", &self.model)
            .field("base_url", &self.base_url)
            .field("messages", &self.messages.len())
            .finish()
    }
}

impl<P: LlmProtocol> fmt::Display for GenericLlmService<P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.name)
    }
}

// ---------------------------------------------------------------------------
// Processor
// ---------------------------------------------------------------------------

#[async_trait]
impl<P: LlmProtocol> Processor for GenericLlmService<P> {
    fn name(&self) -> &str {
        &self.name
    }

    fn id(&self) -> u64 {
        self.id
    }

    fn weight(&self) -> ProcessorWeight {
        ProcessorWeight::Heavy
    }

    async fn setup(&mut self) {
        self.extensions.setup().await;
    }

    async fn cleanup(&mut self) {
        self.eager.take();
        self.extensions.cleanup().await;
    }

    async fn process(
        &mut self,
        frame: FrameEnum,
        direction: FrameDirection,
        ctx: &ProcessorContext,
    ) {
        if direction == FrameDirection::Downstream {
            if let Some(p) = crate::turns::eager::Prediction::from_frame(&frame) {
                self.start_eager(p, ctx);
                return;
            }
            if matches!(
                &frame,
                FrameEnum::Interruption(_)
                    | FrameEnum::Cancel(_)
                    | FrameEnum::End(_)
                    | FrameEnum::Start(_)
            ) || matches!(&frame, FrameEnum::UserTurnResponseCancel(f) if self.eager.as_ref().is_some_and(|p|f.prediction_id.is_none_or(|id|id==p.prediction.id)))
            {
                self.eager.take();
            }
        }
        self.extensions.observe(&frame, direction).await;
        match frame {
            FrameEnum::UserFileRaw(file)
                if self.protocol.supports_inline_pdf()
                    && direction == FrameDirection::Downstream =>
            {
                let Some(data) = file.context_pdf() else {
                    self.extensions.send(file.into(), direction, ctx).await;
                    return;
                };
                if let Err(reason) = validate_inline_pdf_data_url(data) {
                    self.report(&reason.into(), ctx).await;
                    return;
                }
                let mut content = Vec::new();
                if !file.text.is_empty() {
                    content.push(serde_json::json!({"type":"text","text":file.text}));
                }
                content.push(serde_json::json!({"type":"file_base64","file":{
                    "file_data":data, "filename":file.filename.as_deref().unwrap_or(""), "mime_type":"application/pdf"
                }}));
                let message = serde_json::json!({"role":"user","content":content});
                self.messages.push(message.clone());
                // Commit the same canonical message at the assistant aggregator before
                // the first token of this reply. The service drives inference in place.
                let mut append = crate::frames::LLMMessagesAppendFrame::new(vec![message]);
                append.run_llm = Some(false);
                ctx.send_downstream(append.into());
                if file.run_llm != Some(false) {
                    self.process_streaming_response(ctx).await;
                }
            }
            FrameEnum::LLMContextSummaryRequest(request) => self.start_summary(request, ctx),
            FrameEnum::Start(ref start) => {
                self.enable_ttfb = start.enable_metrics;
                self.enable_usage = start.enable_usage_metrics;
                self.initial_ttfb_only = start.report_only_initial_ttfb;
                self.extensions.send(frame, direction, ctx).await;
            }

            // LLMMessagesAppendFrame: accumulate messages and trigger inference.
            FrameEnum::LLMMessagesAppend(m) => {
                let pending = self.claim_eager(&m);
                self.messages.extend(m.messages);
                if m.run_llm != Some(false) {
                    self.process_stream(ctx, pending).await;
                }
            }

            // LLMMessagesUpdateFrame: replace messages and trigger inference.
            FrameEnum::LLMMessagesUpdate(m) => {
                self.messages = m.messages;
                if m.run_llm != Some(false) {
                    self.process_streaming_response(ctx).await;
                }
            }

            FrameEnum::LLMMessagesTransform(m) => {
                let update = m.apply(std::mem::take(&mut self.messages));
                self.messages = update.messages;
                if update.run_llm == Some(true) {
                    self.process_streaming_response(ctx).await;
                }
            }

            // LLMRunFrame: trigger inference with current context.
            FrameEnum::LLMRun(_) => {
                debug!("LLMRun received, starting inference");
                self.process_streaming_response(ctx).await;
            }

            FrameEnum::LLMUpdateSettings(ref update) => {
                if let Some(value) = update.settings.get("system_instruction") {
                    if value.is_null() || value.is_string() {
                        self.system_instruction = value.as_str().map(str::to_owned);
                    }
                }
                self.extensions.send(frame, direction, ctx).await;
            }
            FrameEnum::LLMConfigureOutput(configuration) => {
                self.skip_tts = Some(configuration.skip_tts);
            }

            FrameEnum::LLMSetToolChoice(choice) => {
                self.tool_choice = (!choice.tool_choice.is_null()).then_some(choice.tool_choice);
            }

            // LLMSetToolsFrame: store tool definitions.
            FrameEnum::LLMSetTools(t) => {
                debug!(tools = t.tools.len(), "Tools configured");
                self.tools = (!t.tools.is_empty()).then_some(t.tools);
            }

            FrameEnum::FunctionCallInProgress(ref progress) if !progress.cancel_on_interruption => {
                self.async_tool_instructions = true;
                self.tool_context
                    .mark_async(&mut self.messages, &progress.tool_call_id);
                self.extensions.send(frame, direction, ctx).await;
            }
            FrameEnum::FunctionCallResult(result) => {
                self.tool_inference_owed |=
                    self.tool_context
                        .result(&self.protocol, &mut self.messages, result);
                self.resume_tool_inference(ctx).await;
            }

            FrameEnum::FunctionCallCancel(ref cancelled) => {
                self.tool_inference_owed |= self.tool_context.cancel(
                    &mut self.messages,
                    &cancelled.tool_call_id,
                    cancelled.run_llm,
                );
                self.resume_tool_inference(ctx).await;
                self.extensions.send(frame, direction, ctx).await;
            }

            FrameEnum::UserStartedSpeaking(_)
            | FrameEnum::UserStoppedSpeaking(_)
            | FrameEnum::BotStartedSpeaking(_)
            | FrameEnum::BotStoppedSpeaking(_) => {
                match &frame {
                    FrameEnum::UserStartedSpeaking(_) => self.user_speaking = true,
                    FrameEnum::UserStoppedSpeaking(_) => self.user_speaking = false,
                    FrameEnum::BotStartedSpeaking(_) => self.bot_speaking = true,
                    FrameEnum::BotStoppedSpeaking(_) => self.bot_speaking = false,
                    _ => unreachable!(),
                }
                self.extensions.send(frame, direction, ctx).await;
                self.resume_tool_inference(ctx).await;
            }

            // InterruptionFrame: pass through for further processors.
            FrameEnum::Interruption(_) => {
                debug!("LLM: received InterruptionFrame, forwarding");
                self.extensions.send(frame, direction, ctx).await;
            }

            // Default: pass through in the original direction.
            other => self.extensions.send(other, direction, ctx).await,
        }
    }
}

// ---------------------------------------------------------------------------
// AIService
// ---------------------------------------------------------------------------

#[async_trait]
impl<P: LlmProtocol> AIService for GenericLlmService<P> {
    fn model(&self) -> Option<&str> {
        Some(&self.model)
    }

    async fn start(&mut self) {
        debug!(
            model = %self.model,
            "{}LLMService started",
            self.protocol.service_name()
        );
    }

    async fn stop(&mut self) {
        debug!("{}LLMService stopped", self.protocol.service_name());
        self.messages.clear();
        self.tool_context = ToolContext::default();
    }

    async fn cancel(&mut self) {
        debug!("{}LLMService cancelled", self.protocol.service_name());
    }
}

// ---------------------------------------------------------------------------
// LLMService
// ---------------------------------------------------------------------------

#[async_trait]
impl<P: LlmProtocol> LLMService for GenericLlmService<P> {
    async fn run_inference(&mut self, messages: &[serde_json::Value]) -> Option<String> {
        match self.complete(messages).await {
            Ok(text) => text,
            Err(error) => {
                error!(%error, "run_inference failed");
                None
            }
        }
    }
}

#[cfg(test)]
mod extension_tests {
    use super::*;
    use crate::frames::{LLMUpdateSettingsFrame, TextFrame};
    use crate::services::openai::OpenAILLMService;
    use crate::utils::errors::ErrorCategory;
    use serde_json::json;
    use std::sync::{Arc, Mutex};
    use tokio::sync::mpsc;
    use tokio_util::sync::CancellationToken;

    struct Emphasis(Arc<Mutex<Vec<&'static str>>>);

    #[tokio::test]
    async fn typed_pdf_respects_append_flag_and_provider_capability() {
        use crate::frames::{FileSource, UserFileRawFrame};
        use crate::services::deepgram_llm::DeepgramLLMService;

        let (down, mut downstream) = mpsc::unbounded_channel();
        let (up, mut upstream) = mpsc::unbounded_channel();
        let ctx = ProcessorContext::new(down, up, CancellationToken::new(), 1);
        let mut file = UserFileRawFrame::new(
            "application/pdf".into(),
            FileSource::Bytes("data:application/pdf;base64,JVBERg==".into()),
        );
        file.run_llm = Some(false);
        file.append_to_context = Some(true);
        let mut other = DeepgramLLMService::new("unused", "unused");
        other
            .process(file.clone().into(), FrameDirection::Downstream, &ctx)
            .await;
        assert!(matches!(
            downstream.try_recv(),
            Ok(FrameEnum::UserFileRaw(_))
        ));
        assert!(other.messages.is_empty());

        let mut openai = OpenAILLMService::new("unused", "unused");
        file.append_to_context = Some(false);
        openai
            .process(file.clone().into(), FrameDirection::Downstream, &ctx)
            .await;
        assert!(matches!(
            downstream.try_recv(),
            Ok(FrameEnum::UserFileRaw(_))
        ));
        assert!(openai.messages.is_empty());

        file.append_to_context = Some(true);
        file.source = FileSource::Bytes("http://127.0.0.1/private.pdf".into());
        openai
            .process(file.into(), FrameDirection::Downstream, &ctx)
            .await;
        assert!(
            matches!(upstream.try_recv(), Ok(FrameEnum::Error(ref error)) if error.category == ErrorCategory::InvalidRequest)
        );
        assert!(openai.messages.is_empty());
    }

    #[async_trait]
    impl LlmExtension for Emphasis {
        fn system_instruction(&self) -> Option<&str> {
            Some("emphasize")
        }

        async fn setup(&mut self) {
            self.0.lock().unwrap().push("setup");
        }

        async fn cleanup(&mut self) {
            self.0.lock().unwrap().push("cleanup");
        }

        async fn process_frame(&mut self, _: &FrameEnum, _: FrameDirection) {
            self.0.lock().unwrap().push("observe");
        }

        async fn filter_push_frame(
            &mut self,
            frame: FrameEnum,
            _: FrameDirection,
            _: &ProcessorContext,
        ) -> Vec<FrameEnum> {
            self.0.lock().unwrap().push("filter");
            match frame {
                FrameEnum::Text(mut f) => {
                    f.text.push('!');
                    vec![f.into()]
                }
                _ => vec![frame],
            }
        }
    }

    #[tokio::test]
    async fn extensions_receive_lifecycle_filter_frames_and_recompose_runtime_settings() {
        let events = Arc::new(Mutex::new(Vec::new()));
        let mut llm = OpenAILLMService::new("test", "model").with_system_instruction("base");
        llm.append_system_instruction("addon");
        llm.setup().await;
        assert!(llm.add_extension(Emphasis(events.clone())).await);
        assert!(!llm.add_extension(Emphasis(events.clone())).await);
        let (down, mut output) = mpsc::unbounded_channel();
        let (up, _) = mpsc::unbounded_channel();
        let ctx = ProcessorContext::new(down, up, CancellationToken::new(), 1);
        llm.process(
            TextFrame::new("test").into(),
            FrameDirection::Downstream,
            &ctx,
        )
        .await;
        assert!(matches!(output.try_recv(), Ok(FrameEnum::Text(t)) if t.text == "test!"));
        let update =
            LLMUpdateSettingsFrame::new([("system_instruction".to_owned(), json!("new"))].into());
        llm.process(update.into(), FrameDirection::Downstream, &ctx)
            .await;
        let mut request = json!({"messages":[{"role":"system", "content":"context prompt"}]});
        llm.apply_instructions(&mut request);
        assert_eq!(
            request["messages"][0]["content"],
            "new\n\naddon\n\nemphasize"
        );
        assert_eq!(request["messages"][1]["content"], "context prompt");
        assert!(llm.remove_extension::<Emphasis>().await);
        llm.cleanup().await;
        assert_eq!(
            *events.lock().unwrap(),
            ["setup", "observe", "filter", "observe", "filter", "cleanup"]
        );
    }
}
