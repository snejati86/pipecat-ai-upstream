// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! Conversation compression for the assistant context aggregator.
//!
//! Send a [`LLMSummarizeContextFrame`](crate::frames::LLMSummarizeContextFrame) to
//! request a summary explicitly. To also check thresholds on response start, configure
//! [`LLMAssistantContextAggregator::with_auto_summarization`](super::llm_response::LLMAssistantContextAggregator::with_auto_summarization).
//! Set [`LLMContextSummaryConfig::llm`] to an independent model to keep summary
//! traffic off the primary provider. Results preserve the leading system prompt,
//! recent messages and unresolved tool calls.

use crate::frames::{FrameEnum, LLMMessagesTransformFrame};
use futures_util::future::BoxFuture;
use std::{
    collections::HashSet,
    fmt::Debug,
    ops::Range,
    sync::{Arc, Mutex},
    time::Duration,
};

use base64::{engine::general_purpose::STANDARD, Engine};
use serde_json::{json, Value};

use super::llm_context::LLMContext;
use crate::frames::{LLMContextSummaryRequestFrame, LLMContextSummaryResultFrame};
use crate::services::shared::llm_protocol::LlmError;
use crate::utils::id::obj_id;

/// Isolated, non-streaming inference used to compress a conversation.
/// The returned future owns its request so speech processing can continue.
pub trait SummaryModel: Debug + Send + Sync {
    fn summarize(
        &self,
        messages: &[Value],
        max_tokens: usize,
    ) -> BoxFuture<'static, Result<String, LlmError>>;
}

/// Why a summary request produced no summary.
#[derive(Debug, thiserror::Error)]
pub enum SummaryError {
    #[error("No messages to summarize")]
    NoMessages,
    #[error("The LLM returned an empty summary")]
    EmptySummary,
    #[error("Summary inference timed out")]
    TimedOut,
    #[error(transparent)]
    Model(#[from] LlmError),
}

/// Counts for a successfully applied summary, after checking the original context.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SummaryAppliedEvent {
    pub original_message_count: usize,
    pub new_message_count: usize,
    pub summarized_message_count: usize,
    pub preserved_message_count: usize,
}

/// Settings shared by manual and automatic summary requests.
#[derive(Debug, Clone)]
pub struct LLMContextSummaryConfig {
    pub target_context_tokens: usize,
    pub min_messages_after_summary: usize,
    pub summarization_prompt: String,
    pub summary_message_template: String,
    pub summarization_timeout: Duration,
    /// Separate model for summary generation; defaults to the pipeline LLM.
    pub llm: Option<Arc<dyn SummaryModel>>,
}

impl Default for LLMContextSummaryConfig {
    fn default() -> Self {
        Self {
            target_context_tokens: 6000,
            min_messages_after_summary: 4,
            summarization_prompt: "Summarize this conversation concisely. Preserve key facts, decisions, preferences, unresolved questions and action items. Return only the summary.".into(),
            summary_message_template: "Conversation summary: {summary}".into(),
            summarization_timeout: Duration::from_secs(120),
            llm: None,
        }
    }
}

/// Either enabled threshold can trigger compression.
#[derive(Debug, Clone)]
pub struct LLMAutoContextSummarizationConfig {
    pub max_context_tokens: Option<usize>,
    pub max_unsummarized_messages: Option<usize>,
    pub summary_config: LLMContextSummaryConfig,
}

impl Default for LLMAutoContextSummarizationConfig {
    fn default() -> Self {
        Self {
            max_context_tokens: Some(8000),
            max_unsummarized_messages: Some(20),
            summary_config: LLMContextSummaryConfig::default(),
        }
    }
}

fn first_conversation_index(messages: &[Value]) -> usize {
    usize::from(
        messages
            .first()
            .is_some_and(|message| message["role"] == "system"),
    )
}

fn summary_range(messages: &[Value], keep: usize) -> Option<Range<usize>> {
    let start = first_conversation_index(messages);
    let end = messages.len().saturating_sub(keep);
    if end <= start {
        return None;
    }
    let mut pending = HashSet::new();
    // A cut is safe when every tool call before it has a completed result.
    // Remember the last safe cut, including when parallel calls overlap.
    let mut safe_end = start;
    for (index, msg) in messages[start..end].iter().enumerate() {
        let content = msg["content"].as_str().unwrap_or_default();
        match msg["role"].as_str() {
            Some("assistant") => {
                for call in msg["tool_calls"].as_array().into_iter().flatten() {
                    if let Some(id) = call["id"].as_str() {
                        pending.insert(id);
                    }
                }
            }
            Some("tool") => {
                let event = serde_json::from_str::<Value>(content).unwrap_or(Value::Null);
                if content != "IN_PROGRESS"
                    && !(event["type"] == "async_tool" && event["status"] == "started")
                {
                    if let Some(id) = msg["tool_call_id"].as_str() {
                        pending.remove(id);
                    }
                }
            }
            Some("developer") => {
                if let Ok(event) = serde_json::from_str::<Value>(content) {
                    if event["type"] == "async_tool" && event["status"] == "finished" {
                        if let Some(id) = event["tool_call_id"].as_str() {
                            pending.remove(id);
                        }
                    }
                }
            }
            _ => {}
        }
        if pending.is_empty() {
            safe_end = start + index + 1;
        }
    }
    (safe_end > start).then_some(start..safe_end)
}

fn audio_tokens(part: &Value) -> usize {
    let Some(data) = part["input_audio"]["data"].as_str() else {
        return 0;
    };
    let Some(prefix) = data.get(..1024.min(data.len())) else {
        return 0;
    };
    let Ok(header) = STANDARD.decode(prefix) else {
        return 0;
    };
    if !header.starts_with(b"RIFF") || header.get(8..12) != Some(b"WAVE") {
        return 0;
    }
    let mut offset = 12;
    while let Some(chunk) = header.get(offset..).filter(|c| c.len() >= 20) {
        let size = u32::from_le_bytes(chunk[4..8].try_into().unwrap()) as usize;
        if &chunk[..4] == b"fmt " {
            let rate = u32::from_le_bytes(chunk[16..20].try_into().unwrap()) as usize;
            let length =
                data.len() / 4 * 3 - data.bytes().rev().take(2).filter(|&c| c == b'=').count();
            return (length * 32).checked_div(rate).unwrap_or(0);
        }
        offset += 8 + size + (size % 2);
    }
    0
}

fn estimated_tokens(messages: &[Value]) -> usize {
    let chars = |s: &Value| s.as_str().unwrap_or_default().chars().count();
    messages
        .iter()
        .map(|msg| {
            let mut total = 10 + chars(&msg["content"]) / 4;
            for part in msg["content"].as_array().into_iter().flatten() {
                total += match part["type"].as_str() {
                    Some("text") => chars(&part["text"]) / 4,
                    Some("image_url" | "image") => 500,
                    Some("input_audio") => audio_tokens(part),
                    _ => 0,
                };
            }
            for call in msg["tool_calls"].as_array().into_iter().flatten() {
                total +=
                    (chars(&call["function"]["name"]) + chars(&call["function"]["arguments"])) / 4;
            }
            if msg.get("tool_call_id").is_some() {
                total += 10;
            }
            total
        })
        .sum()
}

struct PendingSummary {
    active: bool,
    id: String,
    prefix: Vec<Value>,
    config: LLMContextSummaryConfig,
}

pub(super) enum Trigger {
    Automatic,
    Manual(Option<LLMContextSummaryConfig>),
}

#[derive(Default, Clone)]
pub(super) struct Summarizer {
    pub auto: Option<LLMAutoContextSummarizationConfig>,
    pub on_applied: Option<Arc<dyn Fn(SummaryAppliedEvent) + Send + Sync>>,
    state: Arc<Mutex<SummaryState>>,
}

#[derive(Default)]
struct SummaryState {
    pending: Option<PendingSummary>,
    last_summary: Option<Value>,
}

impl Summarizer {
    pub fn interrupt(&mut self) {
        if let Some(request) = &mut self.state.lock().unwrap().pending {
            // The interruptible request might have been dropped; permit a retry.
            // Its uninterruptible result can still apply until a new request supersedes it.
            request.active = false;
        }
    }

    pub fn clear_pending(&mut self) {
        self.state.lock().unwrap().pending = None;
    }

    pub fn request(
        &mut self,
        context: &LLMContext,
        trigger: Trigger,
    ) -> Option<(LLMContextSummaryRequestFrame, Option<Arc<dyn SummaryModel>>)> {
        let mut state = self.state.lock().unwrap();
        if state.pending.as_ref().is_some_and(|request| request.active) {
            return None;
        }
        let messages = context.get_messages();
        let config = match trigger {
            Trigger::Manual(config) => config
                .or_else(|| self.auto.as_ref().map(|a| a.summary_config.clone()))
                .unwrap_or_default(),
            Trigger::Automatic => {
                let auto = self.auto.as_ref()?;
                let start = first_conversation_index(messages);
                let prior = messages
                    .get(start)
                    .is_some_and(|m| Some(m) == state.last_summary.as_ref());
                let count = messages.len() - start - usize::from(prior);
                if !auto.max_unsummarized_messages.is_some_and(|n| count >= n)
                    && !auto
                        .max_context_tokens
                        .is_some_and(|n| estimated_tokens(messages) >= n)
                {
                    return None;
                }
                auto.summary_config.clone()
            }
        };
        if config.target_context_tokens == 0
            || !config.summary_message_template.contains("{summary}")
        {
            tracing::warn!(
                "Summary needs a positive token budget and a template containing {{summary}}"
            );
            return None;
        }
        let range = summary_range(messages, config.min_messages_after_summary)?;
        let id = obj_id().to_string();
        let mut frame = LLMContextSummaryRequestFrame::new(
            id.clone(),
            Value::Array(messages.to_vec()),
            config.min_messages_after_summary,
            config.target_context_tokens,
            config.summarization_prompt.clone(),
        );
        frame.summarization_timeout = config.summarization_timeout;
        let model = config.llm.clone();
        state.pending = Some(PendingSummary {
            active: true,
            id,
            prefix: messages[..range.end].to_vec(),
            config,
        });
        Some((frame, model))
    }

    fn apply(
        &self,
        context: &mut LLMContext,
        result: LLMContextSummaryResultFrame,
    ) -> Option<(SummaryAppliedEvent, LLMMessagesTransformFrame)> {
        let mut state = self.state.lock().unwrap();
        if state.pending.as_ref()?.id != result.request_id {
            return None;
        }
        let pending = state.pending.take()?;
        let end = pending.prefix.len();
        let messages = context.get_messages();
        if result.error.is_some()
            || result.summary.trim().is_empty()
            || result.last_summarized_index != end - 1
            || !messages.starts_with(&pending.prefix)
            || messages.len() - end < pending.config.min_messages_after_summary
        {
            return None;
        }
        let start = first_conversation_index(messages);
        let content = pending
            .config
            .summary_message_template
            .replace("{summary}", result.summary.trim());
        let summary = json!({"role": "user", "content": content});
        let mut updated = messages[..start].to_vec();
        updated.push(summary.clone());
        updated.extend_from_slice(&messages[end..]);
        let event = SummaryAppliedEvent {
            original_message_count: messages.len(),
            new_message_count: updated.len(),
            summarized_message_count: end - start,
            preserved_message_count: messages.len() - end + start,
        };
        context.set_messages(updated);
        state.last_summary = Some(summary.clone());

        // The LLM may already have appended another turn when this reaches
        // it. Compact only the verified prefix and keep its own newer suffix.
        let initial = context.get_messages_for_api();
        let sync = LLMMessagesTransformFrame::new(
            move |mut service_messages| {
                if service_messages.is_empty() {
                    return initial;
                }
                let offset = if service_messages.starts_with(&pending.prefix) {
                    0
                } else if service_messages[0]["role"] == "system"
                    && service_messages[1..].starts_with(&pending.prefix)
                {
                    1
                } else {
                    return service_messages;
                };
                service_messages.splice(offset + start..offset + end, [summary]);
                service_messages
            },
            false,
        );
        Some((event, sync))
    }

    pub async fn finish(
        &self,
        context: &tokio::sync::Mutex<LLMContext>,
        result: LLMContextSummaryResultFrame,
        upstream: &tokio::sync::mpsc::UnboundedSender<FrameEnum>,
    ) {
        let applied = self.apply(&mut *context.lock().await, result);
        if let Some((event, update)) = applied {
            let _ = upstream.send(update.into());
            if let Some(callback) = &self.on_applied {
                callback(event);
            }
        }
    }
}

/// Build the model request before spawning, and bound the full inference
/// including reading its response body.
pub(crate) fn generate(
    model: &dyn SummaryModel,
    request: LLMContextSummaryRequestFrame,
) -> BoxFuture<'static, LLMContextSummaryResultFrame> {
    let inference = inference_messages(&request).map(|(messages, last)| {
        (
            model.summarize(&messages, request.target_context_tokens),
            last,
        )
    });
    Box::pin(async move {
        let mut result = LLMContextSummaryResultFrame::new(request.request_id, String::new(), 0);
        let summary = async {
            let (call, last) = inference.ok_or(SummaryError::NoMessages)?;
            result.last_summarized_index = last;
            let text = tokio::time::timeout(request.summarization_timeout, call)
                .await
                .map_err(|_| SummaryError::TimedOut)??;
            match text.trim() {
                "" => Err(SummaryError::EmptySummary),
                text => Ok(text.to_owned()),
            }
        };
        match summary.await {
            Ok(summary) => result.summary = summary,
            // The result frame reports failures as text.
            Err(error) => result.error = Some(error.to_string()),
        }
        result
    })
}

/// Construct the isolated summary inference request. Only conversational text
/// and tool interactions are sent to the model; media bytes stay local.
pub(crate) fn inference_messages(
    request: &LLMContextSummaryRequestFrame,
) -> Option<(Vec<Value>, usize)> {
    let messages = request.context.as_array()?;
    let range = summary_range(messages, request.min_messages_to_keep)?;
    let mut transcript = Vec::new();
    for msg in &messages[range.clone()] {
        let role = msg["role"].as_str().unwrap_or("unknown");
        let text = match &msg["content"] {
            Value::String(s) => s.clone(),
            Value::Array(parts) => parts
                .iter()
                .filter(|p| p["type"] == "text")
                .filter_map(|p| p["text"].as_str())
                .collect::<Vec<_>>()
                .join(" "),
            _ => String::new(),
        };
        if role == "tool" {
            transcript.push(format!(
                "TOOL_RESULT[{}]: {text}",
                msg["tool_call_id"].as_str().unwrap_or("unknown")
            ));
        } else if !text.is_empty() {
            transcript.push(format!("{}: {text}", role.to_uppercase()));
        }
        for call in msg["tool_calls"].as_array().into_iter().flatten() {
            let function = &call["function"];
            transcript.push(format!(
                "TOOL_CALL: {}({})",
                function["name"].as_str().unwrap_or("unknown"),
                function["arguments"].as_str().unwrap_or("")
            ));
        }
    }
    Some((
        vec![
            json!({"role":"system","content":request.summarization_prompt}),
            json!({"role":"user","content":format!("Conversation history:\n{}", transcript.join("\n\n"))}),
        ],
        range.end - 1,
    ))
}

#[cfg(test)]
mod tests {
    use super::super::llm_response::LLMAssistantContextAggregator;
    use super::*;
    use crate::frames::LLMFullResponseStartFrame;
    use crate::processors::{FrameDirection, Processor, ProcessorContext};
    use std::sync::Arc;
    use tokio::sync::{mpsc, Mutex};

    fn history() -> LLMContext {
        LLMContext::with_messages(vec![
            json!({"role":"system","content":"Be concise"}),
            json!({"role":"user","content":"My name is Alice"}),
            json!({"role":"assistant","content":"Hello Alice"}),
            json!({"role":"user","content":"Remember that"}),
        ])
    }

    #[tokio::test]
    async fn auto_summary_preserves_new_turns_and_does_not_trigger_chat() {
        let context = Arc::new(Mutex::new(history()));
        let mut agg = LLMAssistantContextAggregator::new(context.clone()).with_auto_summarization(
            LLMAutoContextSummarizationConfig {
                max_context_tokens: None,
                max_unsummarized_messages: Some(3),
                summary_config: LLMContextSummaryConfig {
                    min_messages_after_summary: 1,
                    ..Default::default()
                },
            },
        );
        let (down, mut output) = mpsc::unbounded_channel();
        let (up, mut requests) = mpsc::unbounded_channel();
        let ctx = ProcessorContext::for_test(down, up);
        agg.process(
            LLMFullResponseStartFrame::new().into(),
            FrameDirection::Downstream,
            &ctx,
        )
        .await;
        assert!(matches!(
            output.try_recv(),
            Ok(crate::frames::FrameEnum::LLMFullResponseStart(_))
        ));
        let crate::frames::FrameEnum::LLMContextSummaryRequest(request) =
            requests.try_recv().unwrap()
        else {
            panic!()
        };
        assert_eq!(
            inference_messages(&request).unwrap().0[1]["content"],
            "Conversation history:\nUSER: My name is Alice\n\nASSISTANT: Hello Alice"
        );
        context.lock().await.add_assistant_message("I'll remember.");
        agg.process(
            LLMContextSummaryResultFrame::new(request.request_id, "User is Alice.".into(), 2)
                .into(),
            FrameDirection::Downstream,
            &ctx,
        )
        .await;
        let crate::frames::FrameEnum::LLMMessagesTransform(sync) = requests.try_recv().unwrap()
        else {
            panic!()
        };
        let update = sync.apply(
            history()
                .get_messages()
                .iter()
                .cloned()
                .chain([json!({"role":"assistant","content":"I'll remember."})])
                .collect(),
        );
        assert_eq!(update.run_llm, Some(false));
        assert_eq!(update.messages, context.lock().await.get_messages());
        assert_eq!(
            update.messages[1]["content"],
            "Conversation summary: User is Alice."
        );
        assert_eq!(update.messages.len(), 4);
        agg.process(
            LLMFullResponseStartFrame::new().into(),
            FrameDirection::Downstream,
            &ctx,
        )
        .await;
        assert!(requests.try_recv().is_err());
    }

    #[tokio::test]
    async fn dedicated_model_applies_summary_and_reports_counts() {
        #[derive(Debug)]
        struct Model;
        impl SummaryModel for Model {
            fn summarize(
                &self,
                messages: &[Value],
                max_tokens: usize,
            ) -> BoxFuture<'static, Result<String, LlmError>> {
                assert_eq!(max_tokens, 42);
                assert_eq!(messages[0]["content"], "Facts");
                Box::pin(async { Ok("Alice.".into()) })
            }
        }
        let context = Arc::new(Mutex::new(history()));
        let (events, mut observed) = mpsc::unbounded_channel();
        let mut agg =
            LLMAssistantContextAggregator::new(context.clone()).on_summary_applied(move |event| {
                events.send(event).unwrap();
            });
        let (down, _output) = mpsc::unbounded_channel();
        let (up, mut requests) = mpsc::unbounded_channel();
        let ctx = ProcessorContext::for_test(down, up);
        let manual = crate::frames::LLMSummarizeContextFrame {
            config: Some(LLMContextSummaryConfig {
                llm: Some(Arc::new(Model)),
                min_messages_after_summary: 1,
                target_context_tokens: 42,
                summarization_prompt: "Facts".into(),
                ..Default::default()
            }),
            ..Default::default()
        };
        agg.process(manual.into(), FrameDirection::Downstream, &ctx)
            .await;
        let event = tokio::time::timeout(Duration::from_secs(2), observed.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            event,
            SummaryAppliedEvent {
                original_message_count: 4,
                new_message_count: 3,
                summarized_message_count: 2,
                preserved_message_count: 2
            }
        );
        assert!(matches!(
            requests.try_recv(),
            Ok(FrameEnum::LLMMessagesTransform(_))
        ));
        assert_eq!(
            context.lock().await.get_messages()[1]["content"],
            "Conversation summary: Alice."
        );
    }

    #[test]
    fn stale_result_cannot_modify_replaced_conversation() {
        let mut context = history();
        let mut summarizer = Summarizer::default();
        let config = LLMContextSummaryConfig {
            min_messages_after_summary: 1,
            ..Default::default()
        };
        let (request, _) = summarizer
            .request(&context, Trigger::Manual(Some(config)))
            .unwrap();
        context.set_messages(vec![json!({"role":"user","content":"New chat"})]);
        assert!(summarizer
            .apply(
                &mut context,
                LLMContextSummaryResultFrame::new(request.request_id, "Alice".into(), 2)
            )
            .is_none());
        assert_eq!(context.message_count(), 1);
    }

    #[test]
    fn incomplete_parallel_and_async_tool_calls_stay_in_context() {
        let mut messages = vec![
            json!({"role":"user","content":"Look it up"}),
            json!({"role":"assistant","tool_calls":[{"id":"a"},{"id":"b"}]}),
            json!({"role":"tool","tool_call_id":"a","content":"IN_PROGRESS"}),
            json!({"role":"tool","tool_call_id":"b","content":"ready"}),
            json!({"role":"tool","tool_call_id":"a","content":r#"{"type":"async_tool","status":"started"}"#}),
        ];
        assert_eq!(summary_range(&messages, 0), Some(0..1));
        messages.push(json!({"role":"developer","content":r#"{"type":"async_tool","status":"finished","tool_call_id":"a"}"#}));
        assert_eq!(summary_range(&messages, 0), Some(0..6));
        assert_eq!(summary_range(&messages, 1), Some(0..1));
    }
}
