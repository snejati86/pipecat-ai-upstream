// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! Wake-phrase gating for transcriptions in the Rust pipeline.

use std::time::Duration;

use async_trait::async_trait;
use tokio::time::Instant;

use crate::frames::{
    FrameEnum, InterruptionFrame, TranscriptionFinalizedFrame, UserStartedSpeakingFrame,
};
use crate::processors::{FrameDirection, Processor, ProcessorContext, ProcessorWeight};
use crate::utils::base_object::obj_id;

/// Place after speech-to-text and before the user context aggregator.
/// Conversation opens when a final transcript matches a configured phrase.
/// Activity extends the awake window unless each turn requires a new phrase.
pub struct WakePhraseUserTurnStartStrategy {
    id: u64,
    name: &'static str,
    phrases: Vec<Vec<String>>,
    tail: Vec<String>,
    timeout: Duration,
    single_activation: bool,
    awake_until: Option<Instant>,
    interrupts: bool,
    speaking: bool,
}

crate::impl_processor!(WakePhraseUserTurnStartStrategy);

impl WakePhraseUserTurnStartStrategy {
    /// Creates a strategy with a ten-second inactivity window.
    pub fn new(phrases: impl IntoIterator<Item = impl AsRef<str>>) -> Self {
        Self {
            id: obj_id(),
            name: "WakePhraseUserTurnStartStrategy",
            phrases: phrases
                .into_iter()
                .map(|phrase| normalize(phrase.as_ref()))
                .filter(|phrase| !phrase.is_empty())
                .collect(),
            tail: Vec::new(),
            timeout: Duration::from_secs(10),
            single_activation: false,
            awake_until: None,
            interrupts: false,
            speaking: false,
        }
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    pub fn with_single_activation(mut self, enabled: bool) -> Self {
        self.single_activation = enabled;
        self
    }

    pub fn is_awake(&self) -> bool {
        self.awake_until.is_some_and(|until| until > Instant::now())
    }

    fn phrase_detected(&mut self, text: &str) -> bool {
        self.tail.extend(normalize(text));
        for phrase in &self.phrases {
            if self.tail.windows(phrase.len()).any(|text| text == phrase) {
                self.tail.clear();
                return true;
            }
        }

        // A phrase can straddle transcripts. Keep only enough words to
        // complete the longest possible partial match on the next transcript.
        let keep = self
            .phrases
            .iter()
            .map(Vec::len)
            .max()
            .unwrap_or(0)
            .saturating_sub(1);
        self.tail.drain(..self.tail.len().saturating_sub(keep));
        false
    }

    fn start_turn(&mut self, ctx: &ProcessorContext) {
        if !self.speaking {
            self.speaking = true;
            if self.interrupts {
                ctx.send_downstream(InterruptionFrame::new().into());
            }
            ctx.send_downstream(UserStartedSpeakingFrame::new().into());
        }
    }

    fn finish_turn(&mut self) {
        self.speaking = false;
        if self.single_activation {
            self.awake_until = None;
        }
    }
}

fn normalize(text: &str) -> Vec<String> {
    text.chars()
        .filter(|c| c.is_alphanumeric() || c.is_whitespace() || *c == '_')
        .flat_map(char::to_lowercase)
        .collect::<String>()
        .split_whitespace()
        .map(str::to_owned)
        .collect()
}

#[async_trait]
impl Processor for WakePhraseUserTurnStartStrategy {
    fn name(&self) -> &str {
        self.name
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
        if direction == FrameDirection::Upstream {
            ctx.send_upstream(frame);
            return;
        }

        let awake = self.is_awake();
        if !awake {
            self.speaking = false;
            if self.awake_until.take().is_some() {
                self.tail.clear();
            }
        }
        match frame {
            FrameEnum::Start(ref start) => {
                self.interrupts = start.allow_interruptions;
                self.awake_until = None;
                self.tail.clear();
                self.speaking = false;
            }
            FrameEnum::Transcription(ref transcript) => {
                if !awake && !self.phrase_detected(&transcript.text) {
                    return;
                }
                if !awake || !self.single_activation {
                    self.awake_until = Instant::now().checked_add(self.timeout);
                }
                self.start_turn(ctx);
                if transcript.finalized {
                    self.finish_turn();
                }
            }
            FrameEnum::VADUserStartedSpeaking(_) | FrameEnum::UserStartedSpeaking(_) if awake => {
                if !self.single_activation {
                    self.awake_until = Instant::now().checked_add(self.timeout);
                }
                self.start_turn(ctx);
                // The synthesized turn-start frame is the start signal for
                // downstream aggregators. Keep the more specific VAD signal.
                if matches!(frame, FrameEnum::UserStartedSpeaking(_)) {
                    return;
                }
            }
            FrameEnum::UserStoppedSpeaking(_) if awake => {
                self.finish_turn();
                // Put an ordered marker behind pending text. The speaking
                // event itself is a priority frame and can overtake it.
                ctx.send_downstream(TranscriptionFinalizedFrame::new("", "").into());
            }
            FrameEnum::TranscriptionFinalized(_) if awake => self.finish_turn(),
            FrameEnum::UserSpeaking(_) | FrameEnum::BotSpeaking(_)
                if awake && !self.single_activation =>
            {
                self.awake_until = Instant::now().checked_add(self.timeout);
            }
            FrameEnum::VADUserStartedSpeaking(_)
            | FrameEnum::UserStartedSpeaking(_)
            | FrameEnum::UserStoppedSpeaking(_)
            | FrameEnum::TranscriptionFinalized(_)
            | FrameEnum::InterimTranscription(_)
                if !awake =>
            {
                return
            }
            _ => {}
        }
        ctx.send_downstream(frame);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::frames::TranscriptionFrame;
    use crate::pipeline::ChannelPipeline;
    use crate::processors::aggregators::{
        llm_context::LLMContext, llm_response::LLMUserContextAggregator,
    };
    use std::sync::Arc;
    use tokio::sync::Mutex;

    #[tokio::test]
    async fn split_wake_phrase_opens_one_finalized_turn() {
        let context = Arc::new(Mutex::new(LLMContext::new()));
        let mut pipeline = ChannelPipeline::new(vec![
            Box::new(
                WakePhraseUserTurnStartStrategy::new(["hey pipecat"]).with_single_activation(true),
            ),
            Box::new(LLMUserContextAggregator::new(context.clone())),
        ]);
        let _output = pipeline.take_output().unwrap();
        for (text, finalized) in [
            ("Ignore me", true),
            ("HEY,", false),
            ("Pipecat! What time is it?", true),
            ("Ignore this too", true),
        ] {
            let mut frame = TranscriptionFrame::new(text, "user", "");
            frame.finalized = finalized;
            pipeline.send(frame.into()).await;
        }
        pipeline
            .flush_pipeline(Duration::from_secs(1))
            .await
            .unwrap();
        {
            let context = context.lock().await;
            assert_eq!(context.message_count(), 1);
            assert_eq!(
                context.get_messages()[0]["content"],
                "Pipecat! What time is it?"
            );
        }
        pipeline.shutdown().await;
    }
}
