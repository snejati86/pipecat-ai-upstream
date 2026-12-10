// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! Generic LLM service powered by an [`LlmProtocol`] implementation.
//!
//! [`GenericLlmService`] handles the shared pipeline integration (frame
//! processing, SSE streaming, tool call accumulation, metrics emission) while
//! delegating provider-specific behavior to the protocol.

mod eager;

use std::{collections::BTreeMap, fmt};

use async_trait::async_trait;
use futures_util::StreamExt;
use tracing::{debug, error, warn};

use super::llm_extension::{Extensions, LlmExtension};
use super::tool_context::{ToolContext, ASYNC_INSTRUCTIONS};
use crate::frames::frame_enum::FrameEnum;
use crate::frames::{
    ErrorCategory, ErrorFrame, FunctionCallFromLLM, FunctionCallsStartedFrame,
    LLMFullResponseEndFrame, LLMFullResponseStartFrame, LLMTextFrame, MetricsFrame,
};
use crate::metrics::{LLMTokenUsage, LLMUsageMetricsData, MetricRecord, TTFBMetricsData};
use crate::processors::aggregators::llm_response::collect_assistant_text;
use crate::processors::processor::{Processor, ProcessorContext, ProcessorWeight};
use crate::processors::FrameDirection;
use crate::services::shared::llm_protocol::LlmProtocol;
use crate::services::shared::sse::{SseEvent, SseParser};
use crate::services::{AIService, LLMService, LlmError, ServiceError};

#[derive(Default)]
struct ToolCallDelta {
    id: String,
    name: String,
    arguments: String,
}

/// A generic LLM service parameterized by an [`LlmProtocol`].
///
/// This replaces the 13+ copy-pasted OpenAI-compatible service implementations
/// with a single struct that delegates provider-specific behavior to `P`.
pub struct GenericLlmService<P: LlmProtocol> {
    pub(crate) protocol: P,
    eager: Option<eager::Pending>,
    pub(crate) id: u64,
    pub(crate) name: String,
    pub(crate) api_key: String,
    pub(crate) model: String,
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
    /// Create a new service with the default protocol configuration.
    pub fn new(api_key: impl Into<String>, model: impl Into<String>) -> Self {
        Self::with_protocol(P::default(), api_key, model)
    }
}

impl<P: LlmProtocol> GenericLlmService<P> {
    /// Create a new service with a specific protocol instance.
    pub fn with_protocol(
        protocol: P,
        api_key: impl Into<String>,
        model: impl Into<String>,
    ) -> Self {
        let api_key = api_key.into();
        let model = model.into();
        let model = if model.is_empty() {
            protocol.default_model().to_string()
        } else {
            model
        };
        let name = format!("{}LLMService({})", protocol.service_name(), model);

        Self {
            id: crate::utils::id::obj_id(),
            name,
            base_url: protocol.default_base_url().to_string(),
            protocol,
            eager: None,
            api_key,
            model,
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

    /// Builder: set the model identifier.
    pub fn with_model(mut self, model: impl Into<String>) -> Self {
        self.model = model.into();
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

    fn streaming_request(
        &self,
        messages: &[serde_json::Value],
    ) -> Result<(String, serde_json::Value), &'static str> {
        let url = self.protocol.streaming_url(&self.base_url, &self.model);
        let mut body = self.protocol.build_streaming_body(
            &self.model,
            messages,
            &self.tools,
            &self.tool_choice,
            self.temperature,
            self.max_tokens,
        );
        self.extensions.add_builtin_tools(&mut body);
        self.apply_instructions(&mut body);
        super::llm_protocol::finalize_request(&self.protocol, &self.base_url, &mut body)?;

        Ok((url, body))
    }

    fn request_builder(&self, url: &str, body: &serde_json::Value) -> reqwest::RequestBuilder {
        let builder = self
            .client
            .post(url)
            .header("Content-Type", "application/json");
        self.protocol.apply_auth(builder, &self.api_key).json(body)
    }

    fn prediction_request(&self, text: &str) -> Result<(String, serde_json::Value), &'static str> {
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
                self.extensions
                    .send(
                        ErrorFrame::non_fatal(reason)
                            .with_category(ErrorCategory::InvalidRequest)
                            .into(),
                        FrameDirection::Upstream,
                        ctx,
                    )
                    .await;
                return;
            }
        };
        debug!(
            model = %self.model,
            messages = self.messages.len(),
            "Starting streaming chat completion"
        );

        let mut ttfb_start;
        let mut latest_usage = None;
        let mut metric_model = self.model.clone();
        // --- Send HTTP request ---
        let mut prefix = None;
        let mut prefetch_ttfb = None;
        let prefetched = match pending {
            Some(p) => tokio::select! {
                biased;
                _ = ctx.interruption_token().cancelled() => return,
                _ = ctx.cancel_token().cancelled() => return,
                result = p.finish() => result,
            },
            None => None,
        };
        let response = if let Some(held) = prefetched {
            if !held.prefix.is_empty() {
                prefix = Some(held.prefix);
            }
            ttfb_start = self.enable_ttfb.then_some(held.sent_at);
            prefetch_ttfb = held.ttfb;
            Ok(held.response)
        } else {
            ttfb_start = self.enable_ttfb.then(std::time::Instant::now);
            let request = self.request_builder(&url, &body);
            tokio::select! {
                biased;
                _ = ctx.interruption_token().cancelled() => return,
                _ = ctx.cancel_token().cancelled() => return,
                response = request.send() => response,
            }
        };
        let response = match response {
            Ok(resp) => resp,
            Err(e) => {
                error!(error = %e, "Failed to send chat completion request");
                self.extensions
                    .send(
                        ErrorFrame::non_fatal(format!("HTTP request failed: {e}"))
                            .with_category(ErrorCategory::from_request_error(&e))
                            .into(),
                        FrameDirection::Upstream,
                        ctx,
                    )
                    .await;

                return;
            }
        };

        if !response.status().is_success() {
            let status = response.status();
            let error_body = response.text().await.unwrap_or_default();
            error!(
                status = %status,
                body = %error_body,
                "{} API returned an error",
                self.protocol.service_name()
            );
            self.extensions
                .send(
                    ErrorFrame::non_fatal(format!(
                        "{} API error (HTTP {}): {}",
                        self.protocol.service_name(),
                        status,
                        error_body
                    ))
                    .with_category(ErrorCategory::from_http_status(status.as_u16()))
                    .into(),
                    FrameDirection::Upstream,
                    ctx,
                )
                .await;

            return;
        }

        // --- Emit response-start frame ---
        // NOTE: If the SSE loop below is interrupted, no matching
        // LLMFullResponseEndFrame will be emitted. Downstream aggregators
        // (LLMResponseAggregator, LLMAssistantContextAggregator) rely on the
        // InterruptionFrame -- dispatched by the pipeline after this method
        // returns -- to reset their state.
        let mut start = LLMFullResponseStartFrame::new();
        start.skip_tts = self.skip_tts;
        self.extensions
            .send(start.into(), FrameDirection::Downstream, ctx)
            .await;

        // --- Parse SSE stream ---
        let mut response_text = String::new();
        let mut calls = BTreeMap::<usize, ToolCallDelta>::new();

        let mut sse_parser = SseParser::new();
        let mut byte_stream = response.bytes_stream();

        'stream: loop {
            // Race the next SSE chunk against the interruption token.
            // If interrupted, break immediately — don't wait for the next chunk.
            let chunk_result = if let Some(held) = prefix.take() {
                Ok(held.into())
            } else {
                tokio::select! {
                    biased;
                    _ = ctx.interruption_token().cancelled() => {
                        debug!("LLM: SSE streaming interrupted");
                        break 'stream;
                    }
                    chunk = byte_stream.next() => match chunk {
                        Some(c) => c,
                        None => break 'stream,
                    },
                }
            };

            let chunk = match chunk_result {
                Ok(c) => c,
                Err(e) => {
                    error!(error = %e, "Error reading SSE stream");
                    self.extensions
                        .send(
                            FrameEnum::Error(ErrorFrame::new(
                                format!("SSE stream read error: {e}"),
                                false,
                            )),
                            FrameDirection::Upstream,
                            ctx,
                        )
                        .await;

                    break;
                }
            };

            for sse_event in sse_parser.feed_bytes(&chunk) {
                let data = match sse_event {
                    SseEvent::Done => break 'stream,
                    SseEvent::Data { data, .. } => data,
                };

                let chunk = match self.protocol.parse_streaming_data(&data) {
                    Ok(c) => c,
                    Err(e) => {
                        warn!(error = %e, data = %data, "Failed to parse SSE chunk JSON");
                        continue;
                    }
                };

                if let Some(model) = chunk.model {
                    metric_model = model;
                }
                if let Some(usage) = chunk.usage {
                    latest_usage = Some(usage);
                }
                let Some(choice) = chunk.choices.first() else {
                    continue;
                };
                if let Some(start) = ttfb_start.take() {
                    let record = MetricRecord::Ttfb(TTFBMetricsData {
                        processor: self.name.clone(),
                        model: Some(metric_model.clone()),
                        value: prefetch_ttfb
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
                let Some(delta) = choice.delta.as_ref() else {
                    continue;
                };

                if let Some(ref tool_calls) = delta.tool_calls {
                    for tool_call in tool_calls {
                        let call = calls.entry(tool_call.index).or_default();
                        if let Some(function) = &tool_call.function {
                            if let Some(name) = &function.name {
                                call.name.push_str(name);
                            }
                            if let Some(arguments) = &function.arguments {
                                call.arguments.push_str(arguments);
                            }
                        }
                        if let Some(id) = &tool_call.id {
                            call.id.clone_from(id);
                        }
                    }
                }
                if let Some(content) = &delta.content {
                    if !content.is_empty() {
                        let mut text = LLMTextFrame::new(content.clone());
                        text.skip_tts = self.skip_tts;
                        self.extensions
                            .send_observed(text.into(), FrameDirection::Downstream, ctx, |filtered| {
                                if let Some(marker) = collect_assistant_text(&mut response_text, filtered) {
                                    self.messages.push(serde_json::json!({"role":"assistant","content":marker}));
                                }
                            })
                            .await;
                    }
                }

                // Belt-and-suspenders: check interruption between SSE events
                if ctx.is_interrupted() {
                    debug!("LLM: interrupted between SSE events");
                    break 'stream;
                }
            }
        }

        if let Some(usage) = latest_usage.filter(|_| self.enable_usage) {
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
                model: Some(metric_model),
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

        // If interrupted, skip tool call finalization and response-end emission.
        // Partial tool calls would be corrupt, and downstream will be reset by
        // the InterruptionFrame that the pipeline dispatches after this returns.
        if ctx.is_interrupted() {
            debug!("LLM: skipping finalization due to interruption");
            drop(byte_stream); // Explicitly close the HTTP response body
            return;
        }

        let assistant_index = self.messages.len();
        let function_calls: Vec<_> = calls
            .into_values()
            .filter(|call| !call.name.is_empty())
            .map(|call| FunctionCallFromLLM {
                function_name: call.name,
                tool_call_id: call.id,
                arguments: serde_json::from_str(&call.arguments).unwrap_or_else(|err| {
                    warn!(error = %err, "Failed to parse tool call arguments");
                    serde_json::json!({})
                }),
                context: serde_json::Value::Array(self.messages.clone()),
            })
            .collect();

        let function_calls = self.extensions.filter_calls(function_calls).await;
        if !function_calls.is_empty() {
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
}

// ---------------------------------------------------------------------------
// Debug / Display
// ---------------------------------------------------------------------------

impl<P: LlmProtocol> crate::processors::aggregators::summary::SummaryModel
    for GenericLlmService<P>
{
    fn summarize(
        &self,
        messages: &[serde_json::Value],
        max_tokens: usize,
    ) -> futures_util::future::BoxFuture<'static, Result<String, String>> {
        let mut body = self.protocol.build_inference_body(
            &self.model,
            messages,
            &None,
            &None,
            None,
            Some(max_tokens as u64),
        );
        if let Err(reason) =
            super::llm_protocol::finalize_request(&self.protocol, &self.base_url, &mut body)
        {
            return Box::pin(async move { Err(reason.to_owned()) });
        }
        let url = self.protocol.inference_url(&self.base_url, &self.model);
        let builder = self
            .protocol
            .apply_auth(self.client.post(url), &self.api_key)
            .json(&body);
        Box::pin(async move {
            let call = async {
                builder
                    .send()
                    .await?
                    .error_for_status()?
                    .json::<super::llm_protocol::ChatCompletionResponse>()
                    .await
            };
            let completion = call
                .await
                .map_err(|error| error.without_url().to_string())?;
            Ok(completion
                .choices
                .into_iter()
                .next()
                .and_then(|c| c.message)
                .and_then(|m| m.content)
                .unwrap_or_default())
        })
    }
}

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
                if let Err(reason) = super::llm_protocol::validate_inline_pdf_data_url(data) {
                    self.extensions
                        .send(
                            ErrorFrame::non_fatal(reason)
                                .with_category(ErrorCategory::InvalidRequest)
                                .into(),
                            FrameDirection::Upstream,
                            ctx,
                        )
                        .await;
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
}

// ---------------------------------------------------------------------------
// LLMService
// ---------------------------------------------------------------------------

#[async_trait]
impl<P: LlmProtocol> LLMService for GenericLlmService<P> {
    async fn run_inference(&mut self, messages: &[serde_json::Value]) -> Result<String, LlmError> {
        let url = self.protocol.inference_url(&self.base_url, &self.model);
        let mut body = self.protocol.build_inference_body(
            &self.model,
            messages,
            &self.tools,
            &self.tool_choice,
            self.temperature,
            self.max_tokens,
        );
        self.extensions.add_builtin_tools(&mut body);
        self.apply_instructions(&mut body);
        if let Err(reason) =
            super::llm_protocol::finalize_request(&self.protocol, &self.base_url, &mut body)
        {
            error!(reason, "Cannot build LLM inference request");
            return Err(LlmError::InvalidRequest(reason.to_owned()));
        }

        let builder = self
            .client
            .post(&url)
            .header("Content-Type", "application/json");
        let builder = self.protocol.apply_auth(builder, &self.api_key);

        let response = match builder.json(&body).send().await {
            Ok(resp) => resp,
            Err(e) => {
                error!(error = %e, "run_inference HTTP request failed");
                return Err(ServiceError::Request(e).into());
            }
        };

        if !response.status().is_success() {
            let status = response.status();
            let body_text = response.text().await.unwrap_or_default();
            error!(status = %status, body = %body_text, "run_inference API error");
            return Err(ServiceError::http(status.as_u16(), body_text).into());
        }

        let text = match response.text().await {
            Ok(t) => t,
            Err(e) => {
                error!(error = %e, "Failed to read run_inference response");
                return Err(ServiceError::Request(e).into());
            }
        };

        let parsed = match self.protocol.parse_inference_response(&text) {
            Ok(p) => p,
            Err(e) => {
                error!(error = %e, "Failed to parse run_inference response");
                return Err(ServiceError::Protocol(e.to_string()).into());
            }
        };

        parsed
            .choices
            .into_iter()
            .next()
            .and_then(|c| c.message)
            .and_then(|m| m.content)
            .ok_or(LlmError::EmptyResponse)
    }
}

#[cfg(test)]
mod extension_tests {
    use super::*;
    use crate::frames::{LLMUpdateSettingsFrame, TextFrame};
    use crate::services::openai::OpenAILLMService;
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
