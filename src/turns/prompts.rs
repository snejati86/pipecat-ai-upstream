// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! Optional prompts when the conversation stays quiet. Place TurnPromptProcessor
//! between UserIdleProcessor and the user context aggregator. Register
//! WaitReassuranceExtension on the text LLM to let it choose silence.
//! TurnCompletionExtension can also request a short or long continuation prompt.

use std::time::Duration;

use async_trait::async_trait;
use serde_json::json;
use tokio::task::JoinHandle;

use crate::frames::LLMMarkerResponseFrame;
use crate::frames::{
    FrameEnum, LLMMessagesAppendFrame, UserTurnCompletionKind, UserWaitingTimeoutUpdateFrame,
};
use crate::processors::{FrameDirection, Processor, ProcessorContext};
use crate::services::shared::llm_extension::LlmExtension;
use crate::utils::base_object::obj_id;

fn prompt(text: String) -> FrameEnum {
    let mut message = LLMMessagesAppendFrame::new(vec![json!({"role":"developer","content":text})]);
    message.run_llm = Some(true);
    message.into()
}

/// Requests a brief reassurance when waiting and a continuation prompt after an
/// incomplete semantic turn. Continued speech or session termination cancels
/// an outstanding continuation prompt. Set a delay to zero to disable it.
pub struct TurnPromptProcessor {
    id: u64,
    name: &'static str,
    short: Duration,
    long: Duration,
    user_speaking: bool,
    pending: Option<JoinHandle<()>>,
}

crate::impl_processor!(TurnPromptProcessor);

impl Default for TurnPromptProcessor {
    fn default() -> Self {
        Self::new(Duration::from_secs(5), Duration::from_secs(10))
    }
}

impl TurnPromptProcessor {
    pub fn new(short: Duration, long: Duration) -> Self {
        Self {
            id: obj_id(),
            name: "TurnPromptProcessor",
            short,
            long,
            user_speaking: false,
            pending: None,
        }
    }

    async fn cancel(&mut self) {
        if let Some(task) = self.pending.take() {
            task.abort();
            let _ = task.await;
        }
    }
}

#[async_trait]
impl Processor for TurnPromptProcessor {
    fn id(&self) -> u64 {
        self.id
    }
    fn name(&self) -> &str {
        self.name
    }

    async fn process(
        &mut self,
        frame: FrameEnum,
        direction: FrameDirection,
        ctx: &ProcessorContext,
    ) {
        if let FrameEnum::UserWaiting(event) = &frame {
            if direction == FrameDirection::Downstream {
                let secs = event.quiet_secs.round();
                ctx.send_downstream(prompt(format!(
                    "The user is waiting on background work you started on their behalf, and nothing has been said for about {secs} seconds. Reassure them only if appropriate, taking their preferences and previous updates into account."
                )));
            }
        }
        match &frame {
            FrameEnum::UserTurnCompletion(f)
                if direction == FrameDirection::Upstream && !self.user_speaking =>
            {
                self.cancel().await;
                let next = match f.kind {
                    Some(UserTurnCompletionKind::Short) => Some((
                        self.short,
                        "Give a brief, contextual invitation for the user to finish their thought.",
                    )),
                    Some(UserTurnCompletionKind::Long) => Some((
                        self.long,
                        "The user has been quiet for a while. Give a brief, friendly check-in.",
                    )),
                    _ => None,
                };
                if let Some((delay, text)) = next.filter(|(d, _)| !d.is_zero()) {
                    let downstream = ctx.downstream_sender();
                    self.pending = Some(tokio::spawn(async move {
                        tokio::time::sleep(delay).await;
                        let _ = downstream.send(prompt(format!("{text} Begin with ● and one short sentence. Do not use an incomplete marker.")));
                    }));
                }
            }
            FrameEnum::Start(_) | FrameEnum::Cancel(_) | FrameEnum::End(_) => {
                self.user_speaking = false;
                self.cancel().await;
            }
            FrameEnum::UserStartedSpeaking(_) | FrameEnum::VADUserStartedSpeaking(_) => {
                self.user_speaking = true;
                self.cancel().await;
            }
            FrameEnum::UserStoppedSpeaking(_) | FrameEnum::VADUserStoppedSpeaking(_) => {
                self.user_speaking = false;
            }
            FrameEnum::Interruption(_)
            | FrameEnum::Transcription(_)
            | FrameEnum::InterimTranscription(_) => self.cancel().await,
            _ => {}
        }
        ctx.send(frame, direction);
    }
    async fn cleanup(&mut self) {
        self.cancel().await;
    }
}

#[derive(Default)]
enum Reply {
    #[default]
    Opening,
    Spoken,
    Silent,
}

/// Configures the waiting interval and filters a silent response (`∅`) before
/// it reaches TTS. Runs after the completion-marker filter, so `● ∅` works.
pub struct WaitReassuranceExtension {
    interval: Duration,
    opening: String,
    reply: Reply,
}

impl WaitReassuranceExtension {
    pub fn new(interval: Duration) -> Self {
        Self {
            interval,
            opening: String::new(),
            reply: Reply::Opening,
        }
    }
}

#[async_trait]
impl LlmExtension for WaitReassuranceExtension {
    fn order(&self) -> i32 {
        10
    }

    fn system_instruction(&self) -> Option<&str> {
        Some("When a developer message says the user is waiting on background work, say one short sentence about the work still being underway only if an update would help. Do not invent findings, promise a result, or ask a question. To stay silent, answer that message with ∅ after any required turn marker. Answer the user's own messages normally.")
    }

    async fn filter_push_frame(
        &mut self,
        frame: FrameEnum,
        direction: FrameDirection,
        ctx: &ProcessorContext,
    ) -> Vec<FrameEnum> {
        if direction != FrameDirection::Downstream {
            return vec![frame];
        }
        match frame {
            FrameEnum::Start(_) => {
                ctx.send_upstream(UserWaitingTimeoutUpdateFrame::new(self.interval).into())
            }
            FrameEnum::LLMFullResponseStart(_) | FrameEnum::Interruption(_) => {
                self.opening.clear();
                self.reply = Reply::Opening;
            }
            FrameEnum::LLMText(mut text) => match self.reply {
                Reply::Silent => return vec![],
                Reply::Spoken => return vec![text.into()],
                Reply::Opening => {
                    self.opening.push_str(&text.text);
                    let trimmed = self.opening.trim_start();
                    if trimmed.is_empty() {
                        return vec![];
                    }
                    if trimmed.starts_with('∅') {
                        self.reply = Reply::Silent;
                        let report = LLMMarkerResponseFrame::new(
                            std::mem::take(&mut self.opening),
                            Some("∅".into()),
                            Some("silent".into()),
                            vec!["∅".into()],
                        );
                        ctx.send_upstream(report.clone().into());
                        return vec![report.into()];
                    }
                    self.reply = Reply::Spoken;
                    text.text = std::mem::take(&mut self.opening);
                    return vec![text.into()];
                }
            },
            _ => {}
        }
        vec![frame]
    }
}
