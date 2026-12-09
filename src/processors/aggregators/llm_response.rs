// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! LLM response aggregators for handling conversation context and message aggregation.
//!
//! This module provides aggregators that process and accumulate LLM responses,
//! user inputs, and conversation context. They handle the flow between
//! speech-to-text, LLM processing, and text-to-speech components in
//! conversational AI pipelines.
//!
//! # Aggregators
//!
//! - [`LLMResponseAggregator`]: Accumulates `TextFrame` content between
//!   `LLMFullResponseStartFrame` and `LLMFullResponseEndFrame`, then pushes an
//!   `LLMMessagesAppendFrame` with the complete assistant response.
//!
//! - [`LLMUserContextAggregator`]: Accumulates user transcription text and on
//!   `UserStoppedSpeakingFrame` pushes an `LLMMessagesAppendFrame` with the
//!   user message.
//!
//! - [`LLMAssistantContextAggregator`]: Tracks assistant responses between
//!   start/end markers and adds them to the shared context.

use std::fmt;
use std::sync::Arc;

use async_trait::async_trait;
use serde_json::json;
use tokio::sync::Mutex;
use tracing;

use crate::frames::frame_enum::FrameEnum;
use crate::frames::{LLMMessagesAppendFrame, LLMMessagesTransformFrame, LLMMessagesUpdateFrame};
use crate::processors::processor::{Processor, ProcessorContext, ProcessorWeight};
use crate::processors::FrameDirection;
use crate::utils::base_object::obj_id;

use super::llm_context::LLMContext;
use super::summary::{LLMAutoContextSummarizationConfig, Summarizer, Trigger};

/// Accumulate the assistant text that reaches the pipeline after extension
/// filtering. An immediate marker is an independent context message.
pub(crate) fn collect_assistant_text(
    aggregation: &mut String,
    frame: &FrameEnum,
) -> Option<String> {
    let (text, include_spaces) = match frame {
        FrameEnum::Text(f) if f.append_to_context => {
            (f.text.as_str(), f.includes_inter_frame_spaces)
        }
        FrameEnum::LLMText(f) if f.append_to_context => {
            (f.text.as_str(), f.includes_inter_frame_spaces)
        }
        FrameEnum::LLMMarker(f) if f.append_to_context_immediately => {
            return Some(f.marker.clone())
        }
        FrameEnum::LLMMarker(f) => {
            if !aggregation.is_empty() && !aggregation.ends_with(char::is_whitespace) {
                aggregation.push(' ');
            }
            aggregation.push_str(&f.marker);
            aggregation.push(' ');
            return None;
        }
        FrameEnum::LLMMarkerResponse(f) if f.kind.as_deref() == Some("silent") => {
            aggregation.clear();
            return None;
        }
        _ => return None,
    };
    if !include_spaces && !aggregation.is_empty() && !aggregation.ends_with(char::is_whitespace) {
        aggregation.push(' ');
    }
    aggregation.push_str(text);
    None
}

async fn transform_context(
    context: &Mutex<LLMContext>,
    transform: LLMMessagesTransformFrame,
) -> LLMMessagesUpdateFrame {
    let mut context = context.lock().await;
    let update = transform.apply(context.get_messages().to_vec());
    context.set_messages(update.messages.clone());
    update
}

// ---------------------------------------------------------------------------
// LLMResponseAggregator
// ---------------------------------------------------------------------------

/// Accumulates `TextFrame` content between LLM response start/end markers.
///
/// When an `LLMFullResponseEndFrame` is received, the aggregator pushes an
/// `LLMMessagesAppendFrame` containing the complete assistant response as a
/// single message. All other frames are passed through unchanged.
///
/// This is the low-level aggregator. For a higher-level aggregator that also
/// manages shared context, see [`LLMAssistantContextAggregator`].
pub struct LLMResponseAggregator {
    id: u64,
    name: String,
    /// Accumulated text from TextFrames received during the current response.
    aggregation: String,
    /// Whether we are currently inside a response (between start/end frames).
    in_response: bool,
}

impl LLMResponseAggregator {
    /// Create a new LLM response aggregator.
    pub fn new() -> Self {
        Self {
            id: obj_id(),
            name: "LLMResponseAggregator".to_string(),
            aggregation: String::new(),
            in_response: false,
        }
    }

    /// Get the current accumulated text.
    pub fn aggregation(&self) -> &str {
        &self.aggregation
    }

    /// Check if currently inside a response.
    pub fn in_response(&self) -> bool {
        self.in_response
    }
}

impl Default for LLMResponseAggregator {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Debug for LLMResponseAggregator {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LLMResponseAggregator")
            .field("id", &self.id)
            .field("name", &self.name)
            .field("in_response", &self.in_response)
            .field("aggregation_len", &self.aggregation.len())
            .finish()
    }
}

impl fmt::Display for LLMResponseAggregator {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.name)
    }
}

#[async_trait]
impl Processor for LLMResponseAggregator {
    fn name(&self) -> &str {
        &self.name
    }

    fn id(&self) -> u64 {
        self.id
    }

    fn weight(&self) -> ProcessorWeight {
        ProcessorWeight::Light
    }

    async fn process(
        &mut self,
        frame: FrameEnum,
        direction: FrameDirection,
        ctx: &ProcessorContext,
    ) {
        match frame {
            // InterruptionFrame -- reset aggregation state and pass through
            FrameEnum::Interruption(_) => {
                self.aggregation.clear();
                self.in_response = false;
                ctx.send(frame, direction);
            }

            // LLMFullResponseStartFrame -- begin accumulating
            FrameEnum::LLMFullResponseStart(_) => {
                self.aggregation.clear();
                self.in_response = true;
                ctx.send_downstream(frame);
            }

            // LLMFullResponseEndFrame -- flush accumulated text as append frame
            FrameEnum::LLMFullResponseEnd(_) => {
                if !self.aggregation.is_empty() {
                    let text = std::mem::take(&mut self.aggregation);
                    let messages = vec![json!({
                        "role": "assistant",
                        "content": text,
                    })];
                    ctx.send_downstream(FrameEnum::LLMMessagesAppend(LLMMessagesAppendFrame::new(
                        messages,
                    )));
                }
                self.in_response = false;
                ctx.send_downstream(frame);
            }

            // TextFrame / LLMTextFrame -- accumulate text when inside a response
            FrameEnum::Text(ref text_frame) => {
                if self.in_response {
                    if !self.aggregation.is_empty() && !text_frame.includes_inter_frame_spaces {
                        self.aggregation.push(' ');
                    }
                    self.aggregation.push_str(&text_frame.text);
                }
                ctx.send(frame, direction);
            }
            FrameEnum::LLMText(ref llm_text) => {
                if self.in_response {
                    if !self.aggregation.is_empty() && !llm_text.includes_inter_frame_spaces {
                        self.aggregation.push(' ');
                    }
                    self.aggregation.push_str(&llm_text.text);
                }
                ctx.send(frame, direction);
            }

            // All other frames pass through
            other => match direction {
                FrameDirection::Downstream => ctx.send_downstream(other),
                FrameDirection::Upstream => ctx.send_upstream(other),
            },
        }
    }
}

// ---------------------------------------------------------------------------
// LLMUserContextAggregator
// ---------------------------------------------------------------------------

/// Accumulates user transcription text and pushes context updates.
///
/// This aggregator collects [`TranscriptionFrame`](crate::frames::TranscriptionFrame) text while the user is
/// speaking. When a [`UserStoppedSpeakingFrame`](crate::frames::UserStoppedSpeakingFrame) is received, it pushes an
/// [`LLMMessagesAppendFrame`] containing the aggregated user message.
///
/// It also handles:
/// - [`LLMMessagesAppendFrame`]: appends messages to the shared context.
/// - [`LLMMessagesUpdateFrame`](crate::frames::LLMMessagesUpdateFrame): replaces all messages in the shared context.
/// - [`LLMSetToolsFrame`](crate::frames::LLMSetToolsFrame): updates tool definitions on the shared context.
pub struct LLMUserContextAggregator {
    eager: Option<crate::turns::EagerTurnConfig>,
    eager_finalized: bool,
    // Connection and last withdrawn frame ID for this native input turn.
    native_turn: Option<(u64, u64)>,
    prediction: Option<crate::turns::eager::Prediction>,
    id: u64,
    name: String,
    /// Shared LLM context.
    context: Arc<Mutex<LLMContext>>,
    /// Accumulated transcription text for the current user turn.
    aggregation: String,
    /// Whether the user is currently speaking.
    user_speaking: bool,
    wait_for_finalized_transcription: bool,
}

impl LLMUserContextAggregator {
    /// Create a new user context aggregator with a shared context.
    ///
    /// # Arguments
    ///
    /// * `context` - Shared LLM context (typically also used by the assistant aggregator).
    pub fn new(context: Arc<Mutex<LLMContext>>) -> Self {
        Self {
            eager: None,
            eager_finalized: false,
            native_turn: None,
            prediction: None,
            id: obj_id(),
            name: "LLMUserContextAggregator".to_string(),
            context,
            aggregation: String::new(),
            user_speaking: false,
            wait_for_finalized_transcription: false,
        }
    }

    /// Enable early inference on eager STT transcripts inside a user turn.
    /// The user-stop signal and a matching committed transcript release the
    /// response. OpenAI-compatible services opt in through their LLM protocol.
    /// Hosted tools and active LLM extensions use ordinary committed inference.
    pub fn with_eager_turns(mut self, config: crate::turns::EagerTurnConfig) -> Self {
        self.eager = Some(config);
        self
    }

    fn withdraw(&mut self, ctx: &ProcessorContext) {
        if let Some(p) = self.prediction.take() {
            p.cancel_and_notify(ctx);
        }
    }

    /// Use the STT provider's transcription-finalization signal as the turn
    /// boundary. This lets the final transcript arrive after the VAD stop event.
    pub fn with_external_turn_completion(mut self, enabled: bool) -> Self {
        self.wait_for_finalized_transcription = enabled;
        self
    }

    /// Get a reference to the shared context.
    pub fn context(&self) -> &Arc<Mutex<LLMContext>> {
        &self.context
    }

    /// Process the current aggregation: add user message to context and push
    /// an `LLMMessagesAppendFrame` downstream.
    async fn push_aggregation(&mut self, ctx: &ProcessorContext) {
        if self.aggregation.is_empty() {
            return;
        }

        let text = std::mem::take(&mut self.aggregation);
        self.eager_finalized = false;
        let mut ticket = None;
        if let Some(p) = self.prediction.take() {
            if p.config.match_policy.matches(&p.text, &text)
                && tokio::time::Instant::now() < p.deadline
                && p.confirm()
            {
                ticket = Some(p.id);
            } else {
                p.cancel_and_notify(ctx);
            }
        }
        let message = json!({
            "role": "user",
            "content": text,
        });

        // Add to shared context
        {
            let mut c = self.context.lock().await;
            c.add_message_value(message.clone());
        }

        // Push append frame downstream
        let mut append = LLMMessagesAppendFrame::new(vec![message]);
        if let Some(id) = ticket {
            append
                .fields
                .metadata
                .get_or_insert_with(Default::default)
                .insert(crate::turns::eager::META.into(), id.into());
        }
        ctx.send_downstream(append.into());
    }
}

impl fmt::Debug for LLMUserContextAggregator {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LLMUserContextAggregator")
            .field("id", &self.id)
            .field("name", &self.name)
            .field("user_speaking", &self.user_speaking)
            .field("aggregation_len", &self.aggregation.len())
            .finish()
    }
}

impl fmt::Display for LLMUserContextAggregator {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.name)
    }
}

#[async_trait]
impl Processor for LLMUserContextAggregator {
    fn name(&self) -> &str {
        &self.name
    }

    fn id(&self) -> u64 {
        self.id
    }

    fn weight(&self) -> ProcessorWeight {
        ProcessorWeight::Light
    }

    async fn process(
        &mut self,
        frame: FrameEnum,
        direction: FrameDirection,
        ctx: &ProcessorContext,
    ) {
        if direction == FrameDirection::Upstream
            && self.prediction.is_some()
            && matches!(
                &frame,
                FrameEnum::UserStartedSpeaking(_)
                    | FrameEnum::UserStoppedSpeaking(_)
                    | FrameEnum::Transcription(_)
                    | FrameEnum::TranscriptionFinalized(_)
                    | FrameEnum::Interruption(_)
            )
        {
            // Upstream copies do not settle the downstream input turn.
            ctx.send_upstream(frame);
            return;
        }
        if let Some(config) = self
            .eager
            .filter(|_| direction == FrameDirection::Downstream)
        {
            match &frame {
                FrameEnum::EagerTranscription(e)
                    if self.user_speaking && !e.text.trim().is_empty() =>
                {
                    let stale = self.native_turn.is_some_and(|(stream, withdrawn)| {
                        crate::turns::eager::stt_stream(&e.fields) == Some(stream)
                            && e.fields.id <= withdrawn
                    });
                    if stale && self.prediction.is_some() {
                        // A delayed data frame cannot replace a newer open prediction.
                        ctx.send(frame, direction);
                        return;
                    }
                    self.withdraw(ctx);
                    self.eager_finalized = false;
                    let text = if self.aggregation.is_empty() {
                        e.text.trim().to_owned()
                    } else {
                        format!("{} {}", self.aggregation, e.text.trim())
                    };
                    let p = crate::turns::eager::Prediction::new(e.fields.id, text, config);
                    if stale {
                        // Retain the turn barrier, without starting withdrawn inference.
                        p.withdraw();
                    } else {
                        ctx.send_downstream(
                            crate::frames::ExtensionFrame::new(
                                Box::new(p.clone()),
                                "EagerUserTurn",
                            )
                            .into(),
                        );
                    }
                    self.prediction = Some(p);
                }
                FrameEnum::Interruption(_) | FrameEnum::Cancel(_) | FrameEnum::End(_) => {
                    self.native_turn = None;
                    self.withdraw(ctx)
                }
                FrameEnum::UserStartedSpeaking(_) | FrameEnum::VADUserStartedSpeaking(_) => {
                    if let FrameEnum::UserStartedSpeaking(start) = &frame {
                        self.native_turn = crate::turns::eager::stt_stream(&start.fields)
                            .map(|stream| (stream, start.fields.id));
                    }
                    if let Some(p) = &self.prediction {
                        p.cancel_and_notify(ctx);
                    }
                }
                FrameEnum::UserTurnResponseCancel(f) => {
                    if let (Some((stream, withdrawn)), Some(id)) =
                        (&mut self.native_turn, f.prediction_id)
                    {
                        if crate::turns::eager::stt_stream(&f.fields) == Some(*stream)
                            && id < f.fields.id
                        {
                            *withdrawn = (*withdrawn).max(id);
                        }
                    }
                    // A system-priority cancellation may precede its eager
                    // data frame. Existing observed predictions still match
                    // by exact ID, including provider-neutral cancellations.
                    if let Some(p) = self
                        .prediction
                        .as_ref()
                        .filter(|p| f.prediction_id.is_none_or(|id| id == p.id))
                    {
                        p.withdraw();
                    }
                }
                FrameEnum::UserStoppedSpeaking(_) if self.prediction.is_some() => {
                    self.user_speaking = false;
                    let ready = !self.aggregation.is_empty()
                        && (!self.wait_for_finalized_transcription || self.eager_finalized);
                    if ready
                        && self.prediction.as_ref().is_some_and(|p| {
                            !p.config.match_policy.matches(&p.text, &self.aggregation)
                        })
                    {
                        self.withdraw(ctx);
                    }
                    ctx.send(frame, direction);
                    if ready {
                        self.push_aggregation(ctx).await;
                    }
                    return;
                }
                _ => {}
            }
        }
        match frame {
            FrameEnum::Start(_) if direction == FrameDirection::Downstream => {
                ctx.send_downstream(frame);
                let context = self.context.lock().await;
                if let Some(tools) = context.tools() {
                    ctx.send_downstream(
                        crate::frames::LLMSetToolsFrame::new(tools.to_vec()).into(),
                    );
                }
                if let Some(choice) = context.tool_choice() {
                    ctx.send_downstream(
                        crate::frames::LLMSetToolChoiceFrame::new(choice.clone()).into(),
                    );
                }
                let messages = context.get_messages_for_api();
                if !messages.is_empty() {
                    let mut seed = LLMMessagesUpdateFrame::new(messages);
                    seed.run_llm = Some(false);
                    ctx.send_downstream(seed.into());
                }
            }

            // InterruptionFrame -- clear aggregation state and pass through
            FrameEnum::Interruption(_) => {
                self.aggregation.clear();
                self.user_speaking = false;
                ctx.send(frame, direction);
            }

            // UserStartedSpeakingFrame
            FrameEnum::UserStartedSpeaking(_) => {
                self.user_speaking = true;
                ctx.send(frame, direction);
            }

            // UserStoppedSpeakingFrame -- push aggregation
            FrameEnum::UserStoppedSpeaking(_) => {
                self.user_speaking = false;
                if !self.wait_for_finalized_transcription && !self.aggregation.is_empty() {
                    tracing::debug!(text = %self.aggregation, "UserContext: pushing user message");
                    self.push_aggregation(ctx).await;
                }
                ctx.send(frame, direction);
            }

            // TranscriptionFrame -- accumulate text (consumed, not forwarded)
            FrameEnum::Transcription(ref transcription) => {
                let text = transcription.text.trim();
                if !text.is_empty() {
                    if !self.aggregation.is_empty() {
                        self.aggregation.push(' ');
                    }
                    self.aggregation.push_str(text);
                    tracing::debug!(text = %text, total = %self.aggregation, "UserContext: transcription received");
                }
                if transcription.finalized {
                    if self.user_speaking && self.prediction.is_some() {
                        self.eager_finalized = true;
                    } else {
                        self.user_speaking = false;
                        self.push_aggregation(ctx).await;
                    }
                }
            }

            FrameEnum::TranscriptionFinalized(_) => {
                if self.user_speaking && self.prediction.is_some() {
                    self.eager_finalized = true;
                } else {
                    self.user_speaking = false;
                    self.push_aggregation(ctx).await;
                }
            }

            // Encoded image attachments already have a MIME type. Camera
            // frames in raw pixel formats retain their capture/request path.
            FrameEnum::UserImageRaw(ref image)
                if image.append_to_context == Some(true)
                    && image.request.is_none()
                    && image
                        .image
                        .format
                        .as_deref()
                        .is_some_and(|mime| mime.starts_with("image/")) =>
            {
                let mut content = Vec::new();
                if let Some(text) = image.text.as_ref().filter(|text| !text.is_empty()) {
                    content.push(json!({"type":"text","text":text}));
                }
                let mime = image.image.format.as_deref().expect("encoded image MIME");
                let data = crate::utils::helpers::encode_base64(&image.image.image);
                content.push(json!({"type":"image_url","image_url":{"url":format!("data:{mime};base64,{data}")}}));
                let message = json!({"role":"user","content":content});
                self.context.lock().await.add_message_value(message.clone());
                let mut append = LLMMessagesAppendFrame::new(vec![message]);
                append.run_llm = image.run_llm;
                ctx.send_downstream(append.into());
            }

            // LLMMessagesAppendFrame -- append messages to shared context
            FrameEnum::LLMMessagesAppend(ref append) => {
                {
                    let mut c = self.context.lock().await;
                    c.add_messages(append.messages.clone());
                }
                // Pass through so the assistant aggregator also sees it
                match direction {
                    FrameDirection::Downstream => ctx.send_downstream(frame),
                    FrameDirection::Upstream => ctx.send_upstream(frame),
                }
            }

            FrameEnum::LLMMessagesTransform(transform) => {
                let update = transform_context(&self.context, transform).await;
                ctx.send_downstream(update.into());
            }

            // LLMMessagesUpdateFrame -- replace all messages in shared context
            FrameEnum::LLMMessagesUpdate(ref update) => {
                {
                    let mut c = self.context.lock().await;
                    c.set_messages(update.messages.clone());
                }
                match direction {
                    FrameDirection::Downstream => ctx.send_downstream(frame),
                    FrameDirection::Upstream => ctx.send_upstream(frame),
                }
            }

            FrameEnum::LLMSetToolChoice(ref choice) => {
                self.context
                    .lock()
                    .await
                    .set_tool_choice(Some(choice.tool_choice.clone()));
                ctx.send(frame, direction);
            }

            // LLMSetToolsFrame -- update tools on shared context
            FrameEnum::LLMSetTools(ref tools_frame) => {
                {
                    let mut c = self.context.lock().await;
                    if tools_frame.tools.is_empty() {
                        c.set_tools(None);
                    } else {
                        c.set_tools(Some(tools_frame.tools.clone()));
                    }
                }
                match direction {
                    FrameDirection::Downstream => ctx.send_downstream(frame),
                    FrameDirection::Upstream => ctx.send_upstream(frame),
                }
            }

            // All other frames pass through
            other => match direction {
                FrameDirection::Downstream => ctx.send_downstream(other),
                FrameDirection::Upstream => ctx.send_upstream(other),
            },
        }
    }
}

// ---------------------------------------------------------------------------
// LLMAssistantContextAggregator
// ---------------------------------------------------------------------------

/// Tracks assistant LLM responses and adds them to the shared context.
///
/// This aggregator accumulates [`TextFrame`] content between
/// [`LLMFullResponseStartFrame`] and [`LLMFullResponseEndFrame`]. When the
/// response ends, the accumulated text is added to the shared [`LLMContext`]
/// as an assistant message and an [`LLMMessagesAppendFrame`] is pushed
/// downstream.
///
/// It also handles context management frames:
/// - [`LLMMessagesAppendFrame`]: appends messages to the shared context.
/// - [`LLMMessagesUpdateFrame`](crate::frames::LLMMessagesUpdateFrame): replaces all messages in the shared context.
/// - [`LLMSetToolsFrame`](crate::frames::LLMSetToolsFrame): updates tool definitions on the shared context.
pub struct LLMAssistantContextAggregator {
    id: u64,
    tool_context: crate::services::shared::tool_context::ToolContext,
    name: String,
    /// Shared LLM context.
    context: Arc<Mutex<LLMContext>>,
    /// Accumulated text from the current assistant response.
    aggregation: String,
    /// Nesting depth counter for LLM response start/end frames.
    /// Incremented on start, decremented on end. We only push aggregation
    /// when this returns to zero.
    response_depth: u32,
    summarizer: Summarizer,
}

impl LLMAssistantContextAggregator {
    /// Create a new assistant context aggregator with a shared context.
    ///
    /// # Arguments
    ///
    /// * `context` - Shared LLM context (typically also used by the user aggregator).
    pub fn new(context: Arc<Mutex<LLMContext>>) -> Self {
        Self {
            id: obj_id(),
            tool_context: Default::default(),
            name: "LLMAssistantContextAggregator".to_string(),
            context,
            aggregation: String::new(),
            response_depth: 0,
            summarizer: Summarizer::default(),
        }
    }

    /// Automatically request summaries on response start when either configured
    /// threshold is reached. Manual summary requests work with either mode.
    pub fn with_auto_summarization(
        mut self,
        mut config: LLMAutoContextSummarizationConfig,
    ) -> Self {
        if let Some(limit) = config.max_context_tokens {
            if config.summary_config.target_context_tokens > limit {
                config.summary_config.target_context_tokens = (limit.saturating_mul(4) / 5).max(1);
            }
        }
        self.summarizer.auto = Some(config);
        self
    }

    /// Observe each committed summary after the shared conversation has been updated.
    pub fn on_summary_applied(
        mut self,
        callback: impl Fn(super::summary::SummaryAppliedEvent) + Send + Sync + 'static,
    ) -> Self {
        self.summarizer.on_applied = Some(Arc::new(callback));
        self
    }

    async fn request_summary(&mut self, trigger: Trigger, ctx: &ProcessorContext) {
        let job = self
            .summarizer
            .request(&*self.context.lock().await, trigger);
        if let Some((request, model)) = job {
            if let Some(model) = model {
                let inference = super::summary::generate(model.as_ref(), request);
                let context = self.context.clone();
                let summarizer = self.summarizer.clone();
                let upstream = ctx.upstream_sender();
                let cancel = ctx.cancel_token().clone();
                tokio::spawn(async move {
                    tokio::select! {
                        _ = cancel.cancelled() => {},
                        result = inference => summarizer.finish(&context, result, &upstream).await,
                    }
                });
            } else {
                ctx.send_upstream(request.into());
            }
        }
    }

    /// Get a reference to the shared context.
    pub fn context(&self) -> &Arc<Mutex<LLMContext>> {
        &self.context
    }

    /// Reset the aggregation state.
    fn reset(&mut self) {
        self.aggregation.clear();
    }

    /// Process the current aggregation: add assistant message to context and
    /// push an `LLMMessagesAppendFrame` downstream.
    async fn push_aggregation(&mut self, ctx: &ProcessorContext) {
        if self.aggregation.is_empty() {
            return;
        }

        let text = std::mem::take(&mut self.aggregation).trim().to_string();
        if text.is_empty() {
            return;
        }
        tracing::debug!(text = %text, "AssistantContext: completing assistant message");

        let message = json!({
            "role": "assistant",
            "content": text,
        });

        // Add to shared context
        {
            let mut c = self.context.lock().await;
            c.add_message_value(message.clone());
        }

        // Push append frame downstream
        ctx.send_downstream(FrameEnum::LLMMessagesAppend(LLMMessagesAppendFrame::new(
            vec![message],
        )));

        tracing::debug!("AssistantContext: pushed assistant message");
    }
}

impl fmt::Debug for LLMAssistantContextAggregator {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LLMAssistantContextAggregator")
            .field("id", &self.id)
            .field("name", &self.name)
            .field("response_depth", &self.response_depth)
            .field("aggregation_len", &self.aggregation.len())
            .finish()
    }
}

impl fmt::Display for LLMAssistantContextAggregator {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.name)
    }
}

#[async_trait]
impl Processor for LLMAssistantContextAggregator {
    fn name(&self) -> &str {
        &self.name
    }

    fn id(&self) -> u64 {
        self.id
    }

    fn weight(&self) -> ProcessorWeight {
        ProcessorWeight::Light
    }

    async fn cleanup(&mut self) {
        self.summarizer.clear_pending();
    }

    async fn process(
        &mut self,
        frame: FrameEnum,
        direction: FrameDirection,
        ctx: &ProcessorContext,
    ) {
        match frame {
            FrameEnum::FunctionCallsStarted(ref batch) => {
                self.tool_context.announce(
                    self.context.lock().await.messages_mut(),
                    &batch.function_calls,
                    batch.group_id.clone(),
                );
                ctx.send(frame, direction);
            }
            FrameEnum::FunctionCallInProgress(ref progress) if !progress.cancel_on_interruption => {
                self.tool_context.mark_async(
                    self.context.lock().await.messages_mut(),
                    &progress.tool_call_id,
                );
                ctx.send(frame, direction);
            }
            FrameEnum::FunctionCallResult(ref result) => {
                self.tool_context.result(
                    &crate::services::openai::OpenAiProtocol,
                    self.context.lock().await.messages_mut(),
                    result.clone(),
                );
                ctx.send(frame, direction);
            }
            FrameEnum::FunctionCallCancel(ref cancel) => {
                self.tool_context.cancel(
                    self.context.lock().await.messages_mut(),
                    &cancel.tool_call_id,
                    cancel.run_llm,
                );
                ctx.send(frame, direction);
            }
            // LLMFullResponseStartFrame -- increment depth, forward downstream.
            FrameEnum::LLMFullResponseStart(_) => {
                if self.summarizer.auto.is_some() {
                    self.request_summary(Trigger::Automatic, ctx).await;
                }
                self.response_depth += 1;
                ctx.send(frame, direction);
            }

            FrameEnum::LLMSummarizeContext(manual) => {
                self.request_summary(Trigger::Manual(manual.config), ctx)
                    .await;
            }
            FrameEnum::LLMContextSummaryResult(result) => {
                self.summarizer
                    .finish(&self.context, result, &ctx.upstream_sender())
                    .await;
            }

            // LLMFullResponseEndFrame -- decrement depth; if 0 → push aggregation; forward downstream.
            FrameEnum::LLMFullResponseEnd(_) => {
                if self.response_depth > 0 {
                    self.response_depth -= 1;
                }
                if self.response_depth == 0 {
                    self.push_aggregation(ctx).await;
                }
                ctx.send(frame, direction);
            }

            FrameEnum::AggregatedText(ref segment)
                if segment.text_type == "backchannel"
                    && segment.will_be_spoken
                    && segment.append_to_context =>
            {
                self.context
                    .lock()
                    .await
                    .add_assistant_message(&segment.text);
                let mut update = LLMMessagesAppendFrame::new(vec![
                    json!({"role":"assistant","content":segment.text}),
                ]);
                update.run_llm = Some(false);
                ctx.send_upstream(update.into());
                ctx.send(frame, direction);
            }
            FrameEnum::Text(_)
            | FrameEnum::LLMText(_)
            | FrameEnum::LLMMarker(_)
            | FrameEnum::LLMMarkerResponse(_) => {
                if self.response_depth > 0
                    || matches!(
                        &frame,
                        FrameEnum::LLMMarker(_) | FrameEnum::LLMMarkerResponse(_)
                    )
                {
                    if let Some(marker) = collect_assistant_text(&mut self.aggregation, &frame) {
                        self.context.lock().await.add_assistant_message(&marker);
                        let mut appended = LLMMessagesAppendFrame::new(vec![
                            json!({"role":"assistant","content":marker}),
                        ]);
                        appended.run_llm = Some(false);
                        ctx.send_downstream(appended.into());
                    }
                }
                ctx.send(frame, direction);
            }

            // InterruptionFrame -- flush aggregation, reset state, pass through
            FrameEnum::Interruption(_) => {
                self.summarizer.interrupt();
                self.push_aggregation(ctx).await;
                self.response_depth = 0;
                self.reset();
                ctx.send(frame, direction);
            }

            // LLMMessagesAppendFrame -- append messages to shared context
            FrameEnum::LLMMessagesAppend(ref append) => {
                // An attachment arriving during a reply closes the current text
                // fragment. The remainder of the reply still belongs to this turn.
                if !self.aggregation.is_empty()
                    && append.messages.iter().any(|message| {
                        message["role"] == "user"
                            && message["content"].as_array().is_some_and(|parts| {
                                parts.iter().any(|part| part["type"] == "file_base64")
                            })
                    })
                {
                    self.push_aggregation(ctx).await;
                }
                {
                    let mut c = self.context.lock().await;
                    c.add_messages(append.messages.clone());
                }
                match direction {
                    FrameDirection::Downstream => ctx.send_downstream(frame),
                    FrameDirection::Upstream => ctx.send_upstream(frame),
                }
            }

            FrameEnum::LLMMessagesTransform(transform) => {
                let update = transform_context(&self.context, transform).await;
                ctx.send_upstream(update.into());
            }

            // LLMMessagesUpdateFrame -- replace all messages in shared context
            FrameEnum::LLMMessagesUpdate(ref update) => {
                {
                    let mut c = self.context.lock().await;
                    c.set_messages(update.messages.clone());
                }
                match direction {
                    FrameDirection::Downstream => ctx.send_downstream(frame),
                    FrameDirection::Upstream => ctx.send_upstream(frame),
                }
            }

            FrameEnum::LLMSetToolChoice(ref choice) => {
                self.context
                    .lock()
                    .await
                    .set_tool_choice(Some(choice.tool_choice.clone()));
                ctx.send(frame, direction);
            }

            // LLMSetToolsFrame -- update tools on shared context
            FrameEnum::LLMSetTools(ref tools_frame) => {
                {
                    let mut c = self.context.lock().await;
                    if tools_frame.tools.is_empty() {
                        c.set_tools(None);
                    } else {
                        c.set_tools(Some(tools_frame.tools.clone()));
                    }
                }
                match direction {
                    FrameDirection::Downstream => ctx.send_downstream(frame),
                    FrameDirection::Upstream => ctx.send_upstream(frame),
                }
            }

            // All other frames pass through
            other => match direction {
                FrameDirection::Downstream => ctx.send_downstream(other),
                FrameDirection::Upstream => ctx.send_upstream(other),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::frames::{
        LLMFullResponseEndFrame, LLMFullResponseStartFrame, TextFrame, TranscriptionFrame,
        UserStartedSpeakingFrame, UserStoppedSpeakingFrame,
    };
    use tokio::sync::mpsc;

    fn make_ctx() -> (
        ProcessorContext,
        mpsc::UnboundedReceiver<FrameEnum>,
        mpsc::UnboundedReceiver<FrameEnum>,
    ) {
        let (dtx, drx) = mpsc::unbounded_channel();
        let (utx, urx) = mpsc::unbounded_channel();
        let ctx = ProcessorContext::new(dtx, utx, tokio_util::sync::CancellationToken::new(), 1);
        (ctx, drx, urx)
    }

    // -- LLMResponseAggregator tests ------------------------------------------

    #[tokio::test]
    async fn response_aggregator_accumulates_text() {
        let mut agg = LLMResponseAggregator::new();
        let (ctx, mut drx, _urx) = make_ctx();
        assert!(!agg.in_response());

        // Start response
        agg.process(
            FrameEnum::LLMFullResponseStart(LLMFullResponseStartFrame::new()),
            FrameDirection::Downstream,
            &ctx,
        )
        .await;
        assert!(agg.in_response());
        // Start frame should be passed through
        let _ = drx.try_recv().unwrap();

        // Accumulate text
        agg.process(
            FrameEnum::Text(TextFrame::new("Hello")),
            FrameDirection::Downstream,
            &ctx,
        )
        .await;
        // Text frame passes through
        let _ = drx.try_recv().unwrap();

        agg.process(
            FrameEnum::Text(TextFrame::new("world")),
            FrameDirection::Downstream,
            &ctx,
        )
        .await;
        let _ = drx.try_recv().unwrap();

        assert_eq!(agg.aggregation(), "Hello world");
    }

    #[tokio::test]
    async fn response_aggregator_resets_on_end() {
        let mut agg = LLMResponseAggregator::new();
        let (ctx, mut drx, _urx) = make_ctx();

        agg.process(
            FrameEnum::LLMFullResponseStart(LLMFullResponseStartFrame::new()),
            FrameDirection::Downstream,
            &ctx,
        )
        .await;
        let _ = drx.try_recv().unwrap(); // start frame

        agg.process(
            FrameEnum::Text(TextFrame::new("Hello")),
            FrameDirection::Downstream,
            &ctx,
        )
        .await;
        let _ = drx.try_recv().unwrap(); // text frame

        agg.process(
            FrameEnum::LLMFullResponseEnd(LLMFullResponseEndFrame::new()),
            FrameDirection::Downstream,
            &ctx,
        )
        .await;

        assert!(!agg.in_response());
        // After end, aggregation should be empty (it was consumed)
        assert!(agg.aggregation().is_empty());

        // Should have pushed an LLMMessagesAppend frame + the end frame
        let append = drx.try_recv().unwrap();
        assert!(matches!(append, FrameEnum::LLMMessagesAppend(_)));
        let end = drx.try_recv().unwrap();
        assert!(matches!(end, FrameEnum::LLMFullResponseEnd(_)));
    }

    #[tokio::test]
    async fn markers_record_immediate_spoken_and_silent_turns() {
        use crate::frames::{LLMMarkerFrame, LLMMarkerResponseFrame, LLMTextFrame};

        let context = Arc::new(Mutex::new(LLMContext::new()));
        let mut agg = LLMAssistantContextAggregator::new(context.clone());
        let (ctx, _down, _up) = make_ctx();
        let dir = FrameDirection::Downstream;
        for f in [
            FrameEnum::from(LLMFullResponseStartFrame::new()),
            LLMMarkerFrame::new("wait".into(), true).into(),
            LLMFullResponseEndFrame::new().into(),
            LLMFullResponseStartFrame::new().into(),
            LLMMarkerFrame::new("complete".into(), false).into(),
            LLMTextFrame::new("answer".into()).into(),
            LLMFullResponseEndFrame::new().into(),
            LLMFullResponseStartFrame::new().into(),
            LLMMarkerFrame::new("complete".into(), false).into(),
            LLMMarkerResponseFrame::new(String::new(), None, Some("silent".into()), vec![]).into(),
            LLMFullResponseEndFrame::new().into(),
        ] {
            agg.process(f, dir, &ctx).await;
        }
        assert_eq!(
            context.lock().await.get_messages(),
            &[
                json!({"role":"assistant","content":"wait"}),
                json!({"role":"assistant","content":"complete answer"})
            ]
        );
    }

    #[tokio::test]
    async fn user_context_seeds_messages_tools_and_choice_without_running() {
        let mut initial = LLMContext::with_all(
            vec![json!({"role":"user","content":"earlier"})],
            Some(vec![json!({"type":"function"})]),
            Some("persona".into()),
        );
        initial.set_tool_choice(Some(json!("required")));
        let mut agg = LLMUserContextAggregator::new(Arc::new(Mutex::new(initial)));
        let (ctx, mut down, _) = make_ctx();
        agg.process(
            crate::frames::StartFrame::default().into(),
            FrameDirection::Downstream,
            &ctx,
        )
        .await;
        assert!(matches!(down.try_recv(), Ok(FrameEnum::Start(_))));
        assert!(matches!(down.try_recv(),Ok(FrameEnum::LLMSetTools(f)) if f.tools.len()==1));
        assert!(
            matches!(down.try_recv(),Ok(FrameEnum::LLMSetToolChoice(f)) if f.tool_choice=="required")
        );
        let FrameEnum::LLMMessagesUpdate(update) = down.try_recv().unwrap() else {
            panic!("missing seed history");
        };
        assert_eq!(
            update.messages,
            vec![
                json!({"role":"system","content":"persona"}),
                json!({"role":"user","content":"earlier"})
            ]
        );
        assert_eq!(update.run_llm, Some(false));
    }

    // -- LLMUserContextAggregator tests ---------------------------------------

    #[tokio::test]
    async fn user_aggregator_accumulates_transcriptions() {
        let context = Arc::new(Mutex::new(LLMContext::new()));
        let mut agg = LLMUserContextAggregator::new(context.clone());
        let (ctx, mut drx, _urx) = make_ctx();

        // Start speaking
        agg.process(
            FrameEnum::UserStartedSpeaking(UserStartedSpeakingFrame::new()),
            FrameDirection::Downstream,
            &ctx,
        )
        .await;
        let _ = drx.try_recv().unwrap(); // pass-through

        // Transcription (consumed, not forwarded)
        agg.process(
            FrameEnum::Transcription(TranscriptionFrame::new(
                "Hello world".to_string(),
                "user1".to_string(),
                "2024-01-01".to_string(),
            )),
            FrameDirection::Downstream,
            &ctx,
        )
        .await;
        // No frame should have been sent for the transcription
        assert!(drx.try_recv().is_err());

        // Stop speaking -- should push aggregation
        agg.process(
            FrameEnum::UserStoppedSpeaking(UserStoppedSpeakingFrame::new()),
            FrameDirection::Downstream,
            &ctx,
        )
        .await;

        // Should have: LLMMessagesAppend + UserStoppedSpeaking
        let append = drx.try_recv().unwrap();
        match append {
            FrameEnum::LLMMessagesAppend(a) => {
                assert_eq!(a.messages[0]["role"], "user");
                assert_eq!(a.messages[0]["content"], "Hello world");
            }
            _ => panic!("Expected LLMMessagesAppend"),
        }
        let stopped = drx.try_recv().unwrap();
        assert!(matches!(stopped, FrameEnum::UserStoppedSpeaking(_)));

        // Context should now have the user message
        let c = context.lock().await;
        assert_eq!(c.message_count(), 1);
        assert_eq!(c.get_messages()[0]["role"], "user");
        assert_eq!(c.get_messages()[0]["content"], "Hello world");
    }

    #[tokio::test]
    async fn finalization_with_or_without_text_completes_only_one_turn() {
        let context = Arc::new(Mutex::new(LLMContext::new()));
        let mut agg = LLMUserContextAggregator::new(context.clone());
        let (ctx, mut drx, _) = make_ctx();
        let direction = FrameDirection::Downstream;
        for (text, inline) in [("first", false), ("second", true)] {
            let mut transcript = crate::frames::TranscriptionFrame::new(text, "user", "");
            transcript.finalized = inline;
            agg.process(transcript.into(), direction, &ctx).await;
            if !inline {
                assert!(drx.try_recv().is_err());
                agg.process(
                    crate::frames::TranscriptionFinalizedFrame::new("user", "").into(),
                    direction,
                    &ctx,
                )
                .await;
            }
            let FrameEnum::LLMMessagesAppend(message) = drx.try_recv().unwrap() else {
                panic!("expected a committed user turn");
            };
            assert_eq!(message.messages[0]["content"], text);
            agg.process(
                crate::frames::UserStoppedSpeakingFrame::new().into(),
                direction,
                &ctx,
            )
            .await;
            assert!(matches!(
                drx.try_recv().unwrap(),
                FrameEnum::UserStoppedSpeaking(_)
            ));
            assert!(drx.try_recv().is_err());
        }
        assert_eq!(context.lock().await.message_count(), 2);
    }

    #[tokio::test]
    async fn external_turn_completion_waits_for_text_after_vad_stop() {
        let context = Arc::new(Mutex::new(LLMContext::new()));
        let mut agg = LLMUserContextAggregator::new(context).with_external_turn_completion(true);
        let (ctx, mut drx, _) = make_ctx();
        let direction = FrameDirection::Downstream;
        agg.process(
            crate::frames::TranscriptionFrame::new("first", "user", "").into(),
            direction,
            &ctx,
        )
        .await;
        agg.process(
            crate::frames::UserStoppedSpeakingFrame::new().into(),
            direction,
            &ctx,
        )
        .await;
        assert!(matches!(
            drx.try_recv().unwrap(),
            FrameEnum::UserStoppedSpeaking(_)
        ));
        assert!(drx.try_recv().is_err());

        let mut final_text = crate::frames::TranscriptionFrame::new("part", "user", "");
        final_text.finalized = true;
        agg.process(final_text.into(), direction, &ctx).await;
        let FrameEnum::LLMMessagesAppend(message) = drx.try_recv().unwrap() else {
            panic!("expected the complete user turn");
        };
        assert_eq!(message.messages[0]["content"], "first part");
    }

    // -- LLMAssistantContextAggregator tests ----------------------------------

    #[tokio::test]
    async fn inline_pdf_separates_text_fragments_without_ending_the_assistant_turn() {
        let context = Arc::new(Mutex::new(LLMContext::new()));
        let mut agg = LLMAssistantContextAggregator::new(context.clone());
        let (ctx, _drx, _urx) = make_ctx();
        let attachment = json!({"role":"user","content":[{"type":"file_base64","file":{
            "file_data":"data:application/pdf;base64,JVBERg==","filename":"","mime_type":"application/pdf"
        }}]});
        let mut append = LLMMessagesAppendFrame::new(vec![attachment.clone()]);
        append.run_llm = Some(false);
        for frame in [
            LLMFullResponseStartFrame::new().into(),
            TextFrame::new("Before").into(),
            append.into(),
            TextFrame::new("After").into(),
            LLMFullResponseEndFrame::new().into(),
        ] {
            agg.process(frame, FrameDirection::Downstream, &ctx).await;
        }
        assert_eq!(
            context.lock().await.get_messages(),
            [
                json!({"role":"assistant","content":"Before"}),
                attachment,
                json!({"role":"assistant","content":"After"})
            ]
        );
    }

    #[tokio::test]
    async fn assistant_aggregator_tracks_response() {
        let context = Arc::new(Mutex::new(LLMContext::new()));
        let mut agg = LLMAssistantContextAggregator::new(context.clone());
        let (ctx, mut drx, _urx) = make_ctx();

        // Start response (forwarded downstream)
        agg.process(
            FrameEnum::LLMFullResponseStart(LLMFullResponseStartFrame::new()),
            FrameDirection::Downstream,
            &ctx,
        )
        .await;
        let start = drx.try_recv().unwrap();
        assert!(matches!(start, FrameEnum::LLMFullResponseStart(_)));

        // Text frames (passed through)
        agg.process(
            FrameEnum::Text(TextFrame::new("I")),
            FrameDirection::Downstream,
            &ctx,
        )
        .await;
        let _ = drx.try_recv().unwrap();

        agg.process(
            FrameEnum::Text(TextFrame::new("am")),
            FrameDirection::Downstream,
            &ctx,
        )
        .await;
        let _ = drx.try_recv().unwrap();

        agg.process(
            FrameEnum::Text(TextFrame::new("helpful.")),
            FrameDirection::Downstream,
            &ctx,
        )
        .await;
        let _ = drx.try_recv().unwrap();

        // End response (triggers push_aggregation, then forwarded)
        agg.process(
            FrameEnum::LLMFullResponseEnd(LLMFullResponseEndFrame::new()),
            FrameDirection::Downstream,
            &ctx,
        )
        .await;

        // Should have pushed an LLMMessagesAppend frame, then the EndFrame
        let append = drx.try_recv().unwrap();
        match append {
            FrameEnum::LLMMessagesAppend(a) => {
                assert_eq!(a.messages[0]["role"], "assistant");
                assert_eq!(a.messages[0]["content"], "I am helpful.");
            }
            _ => panic!("Expected LLMMessagesAppend"),
        }

        // EndFrame forwarded after the append
        let end = drx.try_recv().unwrap();
        assert!(matches!(end, FrameEnum::LLMFullResponseEnd(_)));

        // Context should have the assistant message
        let c = context.lock().await;
        assert_eq!(c.message_count(), 1);
        assert_eq!(c.get_messages()[0]["role"], "assistant");
        assert_eq!(c.get_messages()[0]["content"], "I am helpful.");
    }

    #[tokio::test]
    async fn assistant_aggregator_handles_interruption() {
        let context = Arc::new(Mutex::new(LLMContext::new()));
        let mut agg = LLMAssistantContextAggregator::new(context.clone());
        let (ctx, mut drx, _urx) = make_ctx();

        // Start response (forwarded)
        agg.process(
            FrameEnum::LLMFullResponseStart(LLMFullResponseStartFrame::new()),
            FrameDirection::Downstream,
            &ctx,
        )
        .await;
        let _ = drx.try_recv().unwrap(); // consume forwarded start

        // Accumulate some text
        agg.process(
            FrameEnum::Text(TextFrame::new("Hello")),
            FrameDirection::Downstream,
            &ctx,
        )
        .await;
        let _ = drx.try_recv().unwrap(); // text pass-through

        // Interruption should flush aggregation and reset
        agg.process(
            FrameEnum::Interruption(crate::frames::InterruptionFrame::new()),
            FrameDirection::Downstream,
            &ctx,
        )
        .await;

        // Should have: LLMMessagesAppend (from flush) + Interruption (pass-through)
        let append = drx.try_recv().unwrap();
        assert!(matches!(append, FrameEnum::LLMMessagesAppend(_)));
        let interruption = drx.try_recv().unwrap();
        assert!(matches!(interruption, FrameEnum::Interruption(_)));

        // Context should have the partial assistant message
        let c = context.lock().await;
        assert_eq!(c.message_count(), 1);
        assert_eq!(c.get_messages()[0]["role"], "assistant");
        assert_eq!(c.get_messages()[0]["content"], "Hello");
    }

    #[tokio::test]
    async fn assistant_aggregator_nested_depth() {
        let context = Arc::new(Mutex::new(LLMContext::new()));
        let mut agg = LLMAssistantContextAggregator::new(context.clone());
        let (ctx, mut drx, _urx) = make_ctx();

        // Nested start (both forwarded)
        agg.process(
            FrameEnum::LLMFullResponseStart(LLMFullResponseStartFrame::new()),
            FrameDirection::Downstream,
            &ctx,
        )
        .await;
        let _ = drx.try_recv().unwrap(); // forwarded start 1
        agg.process(
            FrameEnum::LLMFullResponseStart(LLMFullResponseStartFrame::new()),
            FrameDirection::Downstream,
            &ctx,
        )
        .await;
        let _ = drx.try_recv().unwrap(); // forwarded start 2

        agg.process(
            FrameEnum::Text(TextFrame::new("Nested")),
            FrameDirection::Downstream,
            &ctx,
        )
        .await;
        let _ = drx.try_recv().unwrap(); // text pass-through

        // First end -- depth goes from 2 to 1, no flush but forwarded
        agg.process(
            FrameEnum::LLMFullResponseEnd(LLMFullResponseEndFrame::new()),
            FrameDirection::Downstream,
            &ctx,
        )
        .await;
        let end1 = drx.try_recv().unwrap();
        assert!(matches!(end1, FrameEnum::LLMFullResponseEnd(_))); // forwarded, no flush
        assert!(drx.try_recv().is_err()); // no append yet

        // Second end -- depth goes from 1 to 0, flush then forwarded
        agg.process(
            FrameEnum::LLMFullResponseEnd(LLMFullResponseEndFrame::new()),
            FrameDirection::Downstream,
            &ctx,
        )
        .await;

        let append = drx.try_recv().unwrap();
        match append {
            FrameEnum::LLMMessagesAppend(a) => {
                assert_eq!(a.messages[0]["content"], "Nested");
            }
            _ => panic!("Expected LLMMessagesAppend"),
        }
    }
}
