// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use tokio::sync::{mpsc, Mutex};
use tokio::time::timeout;

use super::controller::{
    completion_marker, SemanticTurnClassifier, StrategyMode, TurnStrategies, UserTurnController,
};
use super::idle::{UserIdleProcessor, UserSilence};
use crate::frames::*;
use crate::pipeline::ChannelPipeline;
use crate::processors::aggregators::llm_context::LLMContext;
use crate::processors::aggregators::llm_response::LLMUserContextAggregator;
use crate::processors::{FrameDirection, Processor, ProcessorContext};
use crate::services::{AIService, LLMService, LlmError, TtsError};

fn context() -> (ProcessorContext, mpsc::UnboundedReceiver<FrameEnum>) {
    let (down, rx) = mpsc::unbounded_channel();
    let (up, _) = mpsc::unbounded_channel();
    (ProcessorContext::for_test(down, up), rx)
}

async fn send(p: &mut impl Processor, f: impl Into<FrameEnum>, ctx: &ProcessorContext) {
    p.process(f.into(), FrameDirection::Downstream, ctx).await;
}

fn transcript(text: &str, finalized: bool) -> TranscriptionFrame {
    let mut f = TranscriptionFrame::new(text, "caller", "12:00");
    f.finalized = finalized;
    f
}

#[tokio::test]
async fn composed_votes_and_new_speech_invalidate_pending_verdicts() {
    let start = TurnStrategies::new(StrategyMode::All, |f| {
        matches!(f, FrameEnum::UserStartedSpeaking(_))
    })
    .with_strategy(|f| matches!(f, FrameEnum::Transcription(_)));
    let stop = TurnStrategies::new(StrategyMode::All, |f| {
        matches!(f, FrameEnum::UserStoppedSpeaking(_))
    })
    .with_strategy(|f| matches!(f, FrameEnum::TranscriptionFinalized(_)));
    let mut p = UserTurnController::new(start, stop).with_semantic_completion();
    let (ctx, mut rx) = context();
    send(&mut p, UserStartedSpeakingFrame::new(), &ctx).await;
    assert!(rx.try_recv().is_err());
    send(&mut p, transcript("Go", false), &ctx).await;
    assert!(matches!(
        rx.try_recv().unwrap(),
        FrameEnum::UserStartedSpeaking(_)
    ));
    send(&mut p, UserStoppedSpeakingFrame::new(), &ctx).await;
    assert!(rx.try_recv().is_err());
    send(&mut p, TranscriptionFinalizedFrame::new("caller", ""), &ctx).await;
    let FrameEnum::EvaluateUserTurn(first) = rx.try_recv().unwrap() else {
        panic!("expected a turn evaluation request");
    };
    assert_eq!(first.transcript, "Go");
    send(&mut p, UserStartedSpeakingFrame::new(), &ctx).await;
    send(&mut p, transcript("north", false), &ctx).await;
    send(&mut p, TranscriptionFinalizedFrame::new("caller", ""), &ctx).await;
    assert!(rx.try_recv().is_err());
    send(&mut p, UserStoppedSpeakingFrame::new(), &ctx).await;
    let FrameEnum::EvaluateUserTurn(current) = rx.try_recv().unwrap() else {
        panic!("expected a turn evaluation request");
    };
    assert_eq!(current.transcript, "Go north");
    for (id, kind) in [
        (first.context_frame_id, UserTurnCompletionKind::Complete),
        (current.context_frame_id, UserTurnCompletionKind::Short),
    ] {
        p.process(
            UserTurnCompletionFrame::new(Some(kind), None, Some(id)).into(),
            FrameDirection::Upstream,
            &ctx,
        )
        .await;
        assert!(rx.try_recv().is_err());
    }
    p.process(
        UserTurnCompletionFrame::new(
            Some(UserTurnCompletionKind::Complete),
            None,
            Some(current.context_frame_id),
        )
        .into(),
        FrameDirection::Upstream,
        &ctx,
    )
    .await;
    assert!(
        matches!(rx.try_recv().unwrap(),FrameEnum::Transcription(t) if t.text == "Go north" && t.finalized)
    );
    assert!(matches!(
        rx.try_recv().unwrap(),
        FrameEnum::UserStoppedSpeaking(_)
    ));
}

struct TestClassifier;
#[async_trait]
impl AIService for TestClassifier {}
#[async_trait]
impl LLMService for TestClassifier {
    async fn run_inference(&mut self, messages: &[serde_json::Value]) -> Result<String, LlmError> {
        assert_eq!(messages[1]["content"], "Book a train");
        Ok(" ◐".into())
    }
}

#[tokio::test]
async fn classifier_timeout_commits_one_turn_to_shared_context() {
    assert_eq!(
        completion_marker("● yes"),
        Some(UserTurnCompletionKind::Complete)
    );
    assert_eq!(completion_marker(" ○"), Some(UserTurnCompletionKind::Long));
    assert_eq!(completion_marker("words"), None);
    let shared = Arc::new(Mutex::new(LLMContext::new()));
    let mut pipeline = ChannelPipeline::new(vec![
        Box::new(UserTurnController::default().with_semantic_completion()),
        Box::new(
            SemanticTurnClassifier::new(TestClassifier)
                .with_timeouts(Duration::from_millis(5), Duration::from_millis(100)),
        ),
        Box::new(LLMUserContextAggregator::new(shared.clone()).with_external_turn_completion(true)),
    ]);
    let mut output = pipeline.take_output().unwrap();
    pipeline.send(transcript("Book a train", true).into()).await;
    timeout(Duration::from_secs(2), async {
        loop {
            let frame = output.recv().await.unwrap().frame;
            if let FrameEnum::LLMMessagesAppend(m) = frame {
                assert_eq!(m.messages[0]["content"], "Book a train");
                break;
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(shared.lock().await.get_messages().len(), 1);
    pipeline.shutdown().await;
}

#[tokio::test]
async fn background_work_changes_idle_timer_and_speech_cancels_it() {
    let mut p = UserIdleProcessor::new(Duration::ZERO, Duration::from_secs(20));
    let (ctx, mut rx) = context();
    send(&mut p, BotStoppedSpeakingFrame::new(), &ctx).await;
    send(&mut p, BackgroundWorkStartedFrame::new("a".into()), &ctx).await;
    send(&mut p, BackgroundWorkStartedFrame::new("b".into()), &ctx).await;
    send(&mut p, BackgroundWorkFinishedFrame::new("a".into()), &ctx).await;
    send(
        &mut p,
        UserWaitingTimeoutUpdateFrame::new(Duration::from_millis(2)),
        &ctx,
    )
    .await;
    let wait = async {
        loop {
            if let Some(event) = UserSilence::from_frame(&rx.recv().await.unwrap()) {
                break event;
            }
        }
    };
    assert_eq!(
        timeout(Duration::from_secs(1), wait).await.unwrap(),
        UserSilence::Waiting
    );
    send(&mut p, BackgroundWorkFinishedFrame::new("b".into()), &ctx).await;
    send(
        &mut p,
        UserIdleTimeoutUpdateFrame::new(Duration::from_millis(2)),
        &ctx,
    )
    .await;
    let wait = async {
        loop {
            if let Some(event) = UserSilence::from_frame(&rx.recv().await.unwrap()) {
                break event;
            }
        }
    };
    assert_eq!(
        timeout(Duration::from_secs(1), wait).await.unwrap(),
        UserSilence::Idle
    );
    send(&mut p, BotStoppedSpeakingFrame::new(), &ctx).await;
    send(&mut p, UserStartedSpeakingFrame::new(), &ctx).await;
    send(&mut p, BotStoppedSpeakingFrame::new(), &ctx).await;
    tokio::time::sleep(Duration::from_millis(10)).await;
    while let Ok(f) = rx.try_recv() {
        assert!(UserSilence::from_frame(&f).is_none());
    }
    p.cleanup().await;
}

#[tokio::test]
async fn service_rules_extend_app_rules_or_are_replaced() {
    use super::controller::MergeMode;

    for (mode, starts_on_speech) in [(MergeMode::Extend, true), (MergeMode::Replace, false)] {
        let own = TurnStrategies::new(StrategyMode::First, |f| {
            matches!(f, FrameEnum::Transcription(_))
        });
        let service = TurnStrategies::new(StrategyMode::All, |f| {
            matches!(f, FrameEnum::UserStartedSpeaking(_))
        });
        let stop = TurnStrategies::new(StrategyMode::First, |f| {
            matches!(f, FrameEnum::TranscriptionFinalized(_))
        });
        let mut turns = UserTurnController::new(own.merge_with(service, mode), stop);
        let (ctx, mut rx) = context();
        send(&mut turns, UserStartedSpeakingFrame::new(), &ctx).await;
        assert_eq!(rx.try_recv().is_ok(), starts_on_speech);
        send(&mut turns, transcript("hello", false), &ctx).await;
        assert_eq!(rx.try_recv().is_ok(), !starts_on_speech);
    }
}

#[tokio::test]
async fn explicit_empty_turn_rearms_idle_detection() {
    let mut turn = UserTurnController::default().with_semantic_completion();
    let mut idle = UserIdleProcessor::new(Duration::from_millis(2), Duration::ZERO);
    let (ctx, mut rx) = context();
    let (idle_ctx, mut idle_rx) = context();
    send(&mut turn, UserStartedSpeakingFrame::new(), &ctx).await;
    send(
        &mut turn,
        TranscriptionFinalizedFrame::new("caller", ""),
        &ctx,
    )
    .await;
    while let Ok(f) = rx.try_recv() {
        send(&mut idle, f, &idle_ctx).await;
    }
    timeout(Duration::from_secs(1), async {
        loop {
            let frame = idle_rx.recv().await.unwrap();
            if UserSilence::from_frame(&frame) == Some(UserSilence::Idle) {
                break;
            }
        }
    })
    .await
    .unwrap();
    idle.cleanup().await;
}

#[tokio::test]
async fn streamed_marker_controls_spoken_text_and_reports_once_per_response() {
    use super::completion_extension::TurnCompletionExtension;
    use crate::services::shared::llm_extension::LlmExtension;
    let mut ext = TurnCompletionExtension::default();
    let (down, _) = mpsc::unbounded_channel();
    let (up, mut reports) = mpsc::unbounded_channel();
    let ctx = ProcessorContext::for_test(down, up);
    let d = FrameDirection::Downstream;
    let input = LLMMessagesAppendFrame::new(vec![]);
    let id = input.fields.id;
    ext.process_frame(&input.into(), d).await;
    for (chunks, spoken, expected) in [
        (
            vec![" ", "● Hey", " there"],
            "Hey there",
            Some(UserTurnCompletionKind::Complete),
        ),
        (
            vec!["◐", "Don't speak this"],
            "",
            Some(UserTurnCompletionKind::Short),
        ),
        (vec!["○ one chunk"], "", Some(UserTurnCompletionKind::Long)),
        (vec!["No", " marker"], "No marker", None),
    ] {
        ext.filter_push_frame(LLMFullResponseStartFrame::new().into(), d, &ctx)
            .await;
        let mut frames = vec![];
        let raw = chunks.concat();
        for chunk in chunks {
            frames.extend(
                ext.filter_push_frame(LLMTextFrame::new(chunk.into()).into(), d, &ctx)
                    .await,
            );
        }
        frames.extend(
            ext.filter_push_frame(LLMFullResponseEndFrame::new().into(), d, &ctx)
                .await,
        );
        assert!(frames
            .iter()
            .any(|f| matches!(f, FrameEnum::LLMMarkerResponse(response) if response.raw == raw)));
        let marker = frames.iter().find_map(|frame| match frame {
            FrameEnum::LLMMarker(marker) => Some(marker),
            _ => None,
        });
        assert_eq!(
            marker.map(|m| m.append_to_context_immediately),
            expected.map(|kind| kind != UserTurnCompletionKind::Complete)
        );
        let text: String = frames
            .into_iter()
            .filter_map(|f| {
                if let FrameEnum::LLMText(t) = f {
                    Some(t.text)
                } else {
                    None
                }
            })
            .collect();
        assert_eq!(text, spoken);
        assert!(
            matches!(reports.try_recv().unwrap(),FrameEnum::UserTurnCompletion(f) if f.kind == expected && f.context_frame_id == Some(id))
        );
        assert!(reports.try_recv().is_err());
    }
}

#[tokio::test]
async fn waiting_prompts_allow_silence_and_rearm_without_tts() {
    use super::prompts::{TurnPromptProcessor, WaitReassuranceExtension};
    use crate::services::shared::llm_extension::LlmExtension;
    let d = FrameDirection::Downstream;
    let mut idle = UserIdleProcessor::new(Duration::ZERO, Duration::ZERO);
    let mut prompts = TurnPromptProcessor::default();
    let mut extension = WaitReassuranceExtension::new(Duration::from_millis(2));
    let (down, _) = mpsc::unbounded_channel();
    let (up, mut signals) = mpsc::unbounded_channel();
    let ext_ctx = ProcessorContext::for_test(down, up);
    let (idle_ctx, mut events) = context();
    let (prompt_ctx, mut messages) = context();
    extension
        .filter_push_frame(StartFrame::default().into(), d, &ext_ctx)
        .await;
    idle.process(
        signals.try_recv().unwrap(),
        FrameDirection::Upstream,
        &idle_ctx,
    )
    .await;
    send(
        &mut idle,
        BackgroundWorkStartedFrame::new("report".into()),
        &idle_ctx,
    )
    .await;
    for _ in 0..2 {
        timeout(Duration::from_secs(1), async {
            loop {
                let frame = events.recv().await.unwrap();
                if UserSilence::from_frame(&frame) == Some(UserSilence::Waiting) {
                    send(&mut prompts, frame, &prompt_ctx).await;
                    break;
                }
            }
        })
        .await
        .unwrap();
        let message = messages.try_recv().unwrap();
        assert!(matches!(message,FrameEnum::LLMMessagesAppend(f) if
            f.run_llm == Some(true) && f.messages[0]["role"] == "developer" &&
            f.messages[0]["content"].as_str().unwrap().contains("background work")));
        let _ = messages.try_recv().unwrap(); // forwarded waiting notification
        extension
            .filter_push_frame(LLMFullResponseStartFrame::new().into(), d, &ext_ctx)
            .await;
        for chunk in [" ", "∅", "ignored"] {
            let output = extension
                .filter_push_frame(LLMTextFrame::new(chunk.into()).into(), d, &ext_ctx)
                .await;
            if chunk == "∅" {
                assert!(
                    matches!(&output[..], [FrameEnum::LLMMarkerResponse(report)] if report.kind.as_deref() == Some("silent") && report.raw == " ∅")
                );
            } else {
                assert!(output.is_empty());
            }
        }
        idle.process(
            signals.try_recv().unwrap(),
            FrameDirection::Upstream,
            &idle_ctx,
        )
        .await;
    }
    idle.cleanup().await;
}

#[tokio::test]
async fn incomplete_response_reprompts_unless_user_resumes() {
    use super::prompts::TurnPromptProcessor;
    let mut prompts = TurnPromptProcessor::new(Duration::from_millis(2), Duration::from_millis(2));
    let (ctx, mut rx) = context();
    let verdict = |kind| UserTurnCompletionFrame::new(Some(kind), None, Some(9)).into();
    prompts
        .process(
            verdict(UserTurnCompletionKind::Long),
            FrameDirection::Upstream,
            &ctx,
        )
        .await;
    send(&mut prompts, UserStartedSpeakingFrame::new(), &ctx).await;
    assert!(matches!(
        rx.try_recv().unwrap(),
        FrameEnum::UserStartedSpeaking(_)
    ));
    assert!(timeout(Duration::from_millis(20), rx.recv()).await.is_err());
    send(&mut prompts, UserStoppedSpeakingFrame::new(), &ctx).await;
    assert!(matches!(
        rx.try_recv().unwrap(),
        FrameEnum::UserStoppedSpeaking(_)
    ));
    prompts
        .process(
            verdict(UserTurnCompletionKind::Short),
            FrameDirection::Upstream,
            &ctx,
        )
        .await;
    assert!(
        matches!(timeout(Duration::from_secs(1),rx.recv()).await.unwrap().unwrap(),FrameEnum::LLMMessagesAppend(f) if f.messages[0]["content"].as_str().unwrap().contains("their thought"))
    );
    prompts.cleanup().await;
}

#[tokio::test]
async fn overlapping_acknowledgment_preserves_bot_turn_but_user_request_barges_in() {
    use super::backchannel::UserBackchannelGate;
    let mut gate = UserBackchannelGate::new(|t| t.text == "mhm");
    let (ctx, mut rx) = context();
    gate.process(
        BotStartedSpeakingFrame::new().into(),
        FrameDirection::Upstream,
        &ctx,
    )
    .await;
    send(&mut gate, UserStartedSpeakingFrame::new(), &ctx).await;
    send(&mut gate, UserStoppedSpeakingFrame::new(), &ctx).await;
    assert!(rx.try_recv().is_err());
    send(&mut gate, transcript("mhm", true), &ctx).await;
    assert!(
        matches!(rx.try_recv().unwrap(),FrameEnum::UserBackchannel(f) if f.text=="mhm" && f.user_id=="caller" && f.timestamp=="12:00")
    );
    send(
        &mut gate,
        TranscriptionFinalizedFrame::new("caller", ""),
        &ctx,
    )
    .await;
    assert!(rx.try_recv().is_err());
    send(&mut gate, UserStartedSpeakingFrame::new(), &ctx).await;
    send(&mut gate, transcript("I have a question", false), &ctx).await;
    assert!(matches!(
        rx.try_recv().unwrap(),
        FrameEnum::UserStartedSpeaking(_)
    ));
    assert!(
        matches!(rx.try_recv().unwrap(),FrameEnum::Transcription(f) if f.text=="I have a question")
    );
    send(&mut gate, UserStoppedSpeakingFrame::new(), &ctx).await;
    assert!(matches!(
        rx.try_recv().unwrap(),
        FrameEnum::UserStoppedSpeaking(_)
    ));
}

#[tokio::test]
async fn backchannel_audio_survives_interruption_and_opt_in_cancels_synthesis() {
    use super::backchannel::BotBackchannelTts;
    use crate::services::TTSService;
    use tokio::sync::Notify;
    struct Voice {
        called: mpsc::UnboundedSender<String>,
        release: Arc<Notify>,
    }
    #[async_trait]
    impl AIService for Voice {}
    #[async_trait]
    impl TTSService for Voice {
        async fn run_tts(&mut self, text: &str) -> Result<Vec<FrameEnum>, TtsError> {
            self.called.send(text.to_owned()).unwrap();
            self.release.notified().await;
            Ok(vec![
                TTSStartedFrame::new(None).into(),
                OutputAudioRawFrame::new(vec![0; 160], 8000, 1).into(),
                TTSStoppedFrame::new(None).into(),
            ])
        }
    }

    let (called, mut calls) = mpsc::unbounded_channel();
    let release = Arc::new(Notify::new());
    let mut tts = BotBackchannelTts::new(Voice {
        called,
        release: release.clone(),
    });
    let (ctx, mut out) = context();
    let first = BotBackchannelFrame::new("Mm-hmm.");
    assert!(Frame::is_uninterruptible(&first));
    send(&mut tts, first, &ctx).await;
    assert_eq!(
        timeout(Duration::from_secs(1), calls.recv())
            .await
            .unwrap()
            .unwrap(),
        "Mm-hmm."
    );
    send(&mut tts, InterruptionFrame::new(), &ctx).await;
    assert!(matches!(
        out.try_recv().unwrap(),
        FrameEnum::Interruption(_)
    ));
    release.notify_one();
    let mut labeled = false;
    for _ in 0..4 {
        let frame = timeout(Duration::from_secs(1), out.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(frame.is_uninterruptible());
        match frame {
            FrameEnum::AggregatedText(t) => {
                assert!(t.will_be_spoken && !t.append_to_context);
                assert_eq!(t.text_type, "backchannel");
                labeled = true;
            }
            FrameEnum::OutputAudioRaw(a) => {
                assert!(labeled);
                assert_eq!(a.audio.audio.len(), 160);
            }
            FrameEnum::TTSStarted(_) | FrameEnum::TTSStopped(_) => {}
            other => panic!("Unexpected frame: {other:?}"),
        }
    }
    let mut next = BotBackchannelFrame::new("Right.");
    next.interruptible = true;
    send(&mut tts, next, &ctx).await;
    assert_eq!(
        timeout(Duration::from_secs(1), calls.recv())
            .await
            .unwrap()
            .unwrap(),
        "Right."
    );
    send(&mut tts, InterruptionFrame::new(), &ctx).await;
    assert!(matches!(
        out.try_recv().unwrap(),
        FrameEnum::Interruption(_)
    ));
    release.notify_one();
    assert!(timeout(Duration::from_millis(20), out.recv())
        .await
        .is_err());
    tts.cleanup().await;
}
