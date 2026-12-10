// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! Composable start and stop strategies for a single user's transcript stream.
//! Place the controller after STT and before the user context aggregator. It
//! forwards interim text for display and publishes one finalized transcript per
//! accepted turn, preserving the metadata of the last transcription segment.
//!
//! ```
//! use pipecat::pipeline::ChannelPipeline;
//! use pipecat::processors::Processor;
//! use pipecat::services::LLMService;
//! use pipecat::turns::controller::{SemanticTurnClassifier, UserTurnController};
//!
//! fn pipeline(judge: impl LLMService + 'static, user_aggregator: Box<dyn Processor>) -> ChannelPipeline {
//!     ChannelPipeline::new(vec![
//!         Box::new(UserTurnController::default().with_semantic_completion()),
//!         Box::new(SemanticTurnClassifier::new(judge)),
//!         user_aggregator,
//!     ])
//! }
//! ```

use async_trait::async_trait;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Mutex;
use tokio::task::JoinHandle;

use crate::frames::{
    ErrorFrame, ExtensionFrame, FrameEnum, InterruptionFrame, TranscriptionFrame,
    UserStartedSpeakingFrame, UserStoppedSpeakingFrame, UserTurnCompletionFrame,
    UserTurnCompletionKind,
};
use crate::processors::{FrameDirection, Processor, ProcessorContext};
use crate::services::LLMService;
use crate::utils::id::obj_id;

/// How an ordered list of strategies decides. In All mode votes persist until
/// speech resumes (for stop strategies) or the current turn ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StrategyMode {
    First,
    All,
}

/// Whether the application's rules supplement or replace a service's rules.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MergeMode {
    Extend,
    Replace,
}

type Predicate = Box<dyn Fn(&FrameEnum) -> bool + Send + Sync>;

/// Frame predicates that can be shared between an application and a service.
/// Create a replacement set with `new`, or extend a service's set with `with_strategy`.
pub struct TurnStrategies {
    mode: StrategyMode,
    rules: Vec<(Predicate, bool)>,
}

impl TurnStrategies {
    pub fn new(
        mode: StrategyMode,
        first: impl Fn(&FrameEnum) -> bool + Send + Sync + 'static,
    ) -> Self {
        Self {
            mode,
            rules: vec![(Box::new(first), false)],
        }
    }

    pub fn with_strategy(
        mut self,
        rule: impl Fn(&FrameEnum) -> bool + Send + Sync + 'static,
    ) -> Self {
        self.rules.push((Box::new(rule), false));
        self
    }

    /// Keep the application's decision mode. In Extend mode the service's
    /// predicates run first, as they do in Pipecat's user turn controller.
    pub fn merge_with(mut self, recommended: Self, mode: MergeMode) -> Self {
        if mode == MergeMode::Extend {
            let mut rules = recommended.rules;
            rules.append(&mut self.rules);
            self.rules = rules;
        }
        self.reset();
        self
    }

    fn observe(&mut self, frame: &FrameEnum) -> bool {
        let mut all = true;
        for (rule, voted) in &mut self.rules {
            let vote = rule(frame);
            if self.mode == StrategyMode::First && vote {
                return true;
            }
            *voted |= vote;
            all &= *voted;
        }
        self.mode == StrategyMode::All && all
    }

    fn reset(&mut self) {
        for (_, voted) in &mut self.rules {
            *voted = false;
        }
    }
}

/// A turn ready for an external classifier. Reply from downstream with a
/// UserTurnCompletionFrame carrying the same context_frame_id.
#[derive(Debug)]
pub struct EvaluateUserTurn {
    pub context_frame_id: u64,
    pub transcript: String,
}

impl EvaluateUserTurn {
    pub fn from_frame(frame: &FrameEnum) -> Option<&Self> {
        match frame {
            FrameEnum::Extension(ext) => ext.data.downcast_ref(),
            _ => None,
        }
    }
}

fn speech_start(frame: &FrameEnum) -> bool {
    matches!(
        frame,
        FrameEnum::VADUserStartedSpeaking(_) | FrameEnum::UserStartedSpeaking(_)
    )
}

fn transcript_start(frame: &FrameEnum) -> bool {
    match frame {
        FrameEnum::Transcription(f) => !f.text.trim().is_empty(),
        FrameEnum::InterimTranscription(f) => !f.text.trim().is_empty(),
        _ => false,
    }
}

/// Converts speech and transcription signals into user turn boundaries.
/// A controller handles one user's stream. With semantic completion, place a
/// `SemanticTurnClassifier` or a downstream verdict producer after it.
pub struct UserTurnController {
    id: u64,
    name: &'static str,
    start: TurnStrategies,
    stop: TurnStrategies,
    active: bool,
    interruptions: bool,
    paused: bool,
    semantic: bool,
    pending: Option<u64>,
    text: Option<TranscriptionFrame>,
}

crate::impl_processor!(UserTurnController);

impl Default for UserTurnController {
    fn default() -> Self {
        Self::new(
            TurnStrategies::new(StrategyMode::First, speech_start).with_strategy(transcript_start),
            TurnStrategies::new(StrategyMode::First, |f| {
                matches!(
                    f,
                    FrameEnum::VADUserStoppedSpeaking(_)
                        | FrameEnum::UserStoppedSpeaking(_)
                        | FrameEnum::TranscriptionFinalized(_)
                ) || matches!(f, FrameEnum::Transcription(t) if t.finalized)
            }),
        )
    }
}

impl UserTurnController {
    pub fn new(start: TurnStrategies, stop: TurnStrategies) -> Self {
        Self {
            id: obj_id(),
            name: "UserTurnController",
            start,
            stop,
            active: false,
            interruptions: false,
            semantic: false,
            paused: false,
            pending: None,
            text: None,
        }
    }

    /// Require a matching external verdict before releasing the final text.
    pub fn with_semantic_completion(mut self) -> Self {
        self.semantic = true;
        self
    }

    fn reset(&mut self) {
        self.start.reset();
        self.stop.reset();
        self.active = false;
        self.paused = false;
        self.pending = None;
        self.text = None;
    }

    fn finish(&mut self, ctx: &ProcessorContext) {
        if let Some(mut transcript) = self.text.take() {
            transcript.finalized = true;
            ctx.send_downstream(transcript.into());
        }
        ctx.send_downstream(UserStoppedSpeakingFrame::new().into());
        self.reset();
    }

    fn decide(&mut self, ctx: &ProcessorContext) {
        if !self.active || !self.paused || self.pending.is_some() {
            return;
        }
        let Some(text) = &self.text else {
            return;
        };
        if self.semantic {
            let id = obj_id();
            self.pending = Some(id);
            let request = EvaluateUserTurn {
                context_frame_id: id,
                transcript: text.text.clone(),
            };
            ctx.send_downstream(ExtensionFrame::new(Box::new(request), "EvaluateUserTurn").into());
        } else {
            self.finish(ctx);
        }
    }
}

#[async_trait]
impl Processor for UserTurnController {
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
        if let FrameEnum::UserTurnCompletion(ref result) = frame {
            if result.context_frame_id.is_some() && result.context_frame_id == self.pending {
                if matches!(result.kind, Some(UserTurnCompletionKind::Complete)) {
                    self.finish(ctx);
                }
                return;
            }
        }
        if direction == FrameDirection::Upstream
            || matches!(
                frame,
                FrameEnum::UserBackchannel(_) | FrameEnum::BotBackchannel(_)
            )
        {
            ctx.send(frame, direction);
            return;
        }
        if matches!(
            frame,
            FrameEnum::Start(_) | FrameEnum::End(_) | FrameEnum::Cancel(_)
        ) {
            self.interruptions =
                matches!(&frame, FrameEnum::Start(start) if start.allow_interruptions);
            self.reset();
            ctx.send(frame, direction);
            return;
        }
        if speech_start(&frame)
            || matches!(&frame, FrameEnum::InterimTranscription(f) if !f.text.trim().is_empty())
        {
            self.pending = None;
            self.paused = false;
            self.stop.reset();
        }
        if !self.active && self.start.observe(&frame) {
            self.active = true;
            if self.interruptions {
                ctx.send_downstream(InterruptionFrame::new().into());
            }
            ctx.send_downstream(UserStartedSpeakingFrame::new().into());
        }
        if !self.active
            && matches!(
                &frame,
                FrameEnum::UserStoppedSpeaking(_)
                    | FrameEnum::VADUserStoppedSpeaking(_)
                    | FrameEnum::TranscriptionFinalized(_)
            )
        {
            self.reset();
        }
        if self.active && self.stop.observe(&frame) {
            self.paused = true;
        }
        // A finalization with no words confirms an empty turn. A VAD stop
        // alone can precede the final STT segment, so leave that turn open.
        if self.paused
            && self.text.is_none()
            && matches!(&frame, FrameEnum::TranscriptionFinalized(_))
        {
            self.finish(ctx);
            ctx.send_downstream(super::idle::WaitForUser.into());
            return;
        }
        match frame {
            FrameEnum::Transcription(mut f) if !f.text.trim().is_empty() => {
                self.pending = None;
                if let Some(previous) = self.text.take() {
                    f.text = format!("{} {}", previous.text.trim_end(), f.text.trim_start());
                }
                self.text = Some(f);
            }
            FrameEnum::UserStartedSpeaking(_)
            | FrameEnum::UserStoppedSpeaking(_)
            | FrameEnum::Transcription(_)
            | FrameEnum::TranscriptionFinalized(_) => {}
            other => ctx.send(other, direction),
        }
        self.decide(ctx);
    }
}

/// Classify pauses with a dedicated LLM service. A complete verdict commits
/// immediately. Short and long verdicts give the user more time to continue.
/// The controller ignores a delayed result if newer speech superseded it.
pub struct SemanticTurnClassifier {
    id: u64,
    name: &'static str,
    service: Arc<Mutex<Box<dyn LLMService>>>,
    short: Duration,
    long: Duration,
    task: Option<JoinHandle<()>>,
}

crate::impl_processor!(SemanticTurnClassifier);

impl SemanticTurnClassifier {
    pub fn new(service: impl LLMService + 'static) -> Self {
        Self {
            id: obj_id(),
            name: "SemanticTurnClassifier",
            service: Arc::new(Mutex::new(Box::new(service))),
            short: Duration::from_secs(5),
            long: Duration::from_secs(10),
            task: None,
        }
    }
    pub fn with_timeouts(mut self, short: Duration, long: Duration) -> Self {
        self.short = short;
        self.long = long;
        self
    }
    async fn cancel(&mut self) {
        if let Some(task) = self.task.take() {
            task.abort();
            let _ = task.await;
        }
    }
}

/// Parse the leading semantic marker used by Pipecat 1.18.
pub fn completion_marker(text: &str) -> Option<UserTurnCompletionKind> {
    match text.trim_start().chars().next()? {
        '●' => Some(UserTurnCompletionKind::Complete),
        '◐' => Some(UserTurnCompletionKind::Short),
        '○' => Some(UserTurnCompletionKind::Long),
        _ => None,
    }
}

#[async_trait]
impl Processor for SemanticTurnClassifier {
    fn id(&self) -> u64 {
        self.id
    }
    fn name(&self) -> &str {
        self.name
    }

    async fn setup(&mut self) {
        self.service.lock().await.start().await;
    }

    async fn process(
        &mut self,
        frame: FrameEnum,
        direction: FrameDirection,
        ctx: &ProcessorContext,
    ) {
        if let Some(request) =
            EvaluateUserTurn::from_frame(&frame).filter(|_| direction == FrameDirection::Downstream)
        {
            self.cancel().await;
            let service = self.service.clone();
            let (short, long) = (self.short, self.long);
            let id = request.context_frame_id;
            let messages = [
                serde_json::json!({"role":"system","content":"Judge whether the speaker finished their thought. Reply with exactly one marker: ● for complete, ◐ for a short pause mid-thought, ○ when more time is needed."}),
                serde_json::json!({"role":"user","content":request.transcript}),
            ];
            let upstream = ctx.upstream_sender();
            self.task = Some(tokio::spawn(async move {
                let result = tokio::time::timeout(Duration::from_secs(30), async {
                    service.lock().await.run_inference(&messages).await
                })
                .await
                .ok()
                .and_then(Result::ok);
                let marker = result
                    .as_deref()
                    .and_then(|s| s.trim_start().chars().next());
                let kind = result.as_deref().and_then(completion_marker);
                let wait = match kind {
                    Some(UserTurnCompletionKind::Short) => Some(short),
                    Some(UserTurnCompletionKind::Long) => Some(long),
                    Some(UserTurnCompletionKind::Complete) => None,
                    None => {
                        let _ = upstream.send(ErrorFrame::new("Turn classifier returned no completion marker; accepting the transcript", false).into());
                        None
                    }
                };
                let frame = UserTurnCompletionFrame::new(
                    kind.or(Some(UserTurnCompletionKind::Complete)),
                    marker.map(|c| c.to_string()),
                    Some(id),
                );
                let _ = upstream.send(frame.into());
                if let Some(delay) = wait {
                    tokio::time::sleep(delay).await;
                    let _ = upstream.send(
                        UserTurnCompletionFrame::new(
                            Some(UserTurnCompletionKind::Complete),
                            None,
                            Some(id),
                        )
                        .into(),
                    );
                }
            }));
        } else {
            if matches!(
                frame,
                FrameEnum::End(_) | FrameEnum::Cancel(_) | FrameEnum::Start(_)
            ) {
                self.cancel().await;
            }
            ctx.send(frame, direction);
        }
    }
    async fn cleanup(&mut self) {
        self.cancel().await;
        self.service.lock().await.stop().await;
    }
}
