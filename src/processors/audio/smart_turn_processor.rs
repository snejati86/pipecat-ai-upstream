// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! Smart Turn processor — neural-network turn completion detection.
//!
//! Intercepts `UserStoppedSpeaking` frames and asks the Smart Turn model,
//! once per stop, whether the user has finished their turn. If the model
//! judges the turn incomplete, the frame and the data frames behind it are
//! held until either:
//! - A hard timeout is reached
//! - The user starts speaking again (cancels the pending stop)
//!
//! If the model cannot be loaded or audio cannot be analysed, the processor
//! emits one non-fatal error upstream and passes every frame through
//! undelayed until the next start frame.

use std::collections::VecDeque;
use std::fmt::Display;
use std::mem;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;

use crate::audio::resampler::ModelInput;
use crate::audio::smart_turn::{SmartTurn, SmartTurnError};
use crate::frames::frame_enum::FrameEnum;
use crate::frames::{
    AudioRawData, ErrorFrame, Frame, FrameKind, MetricsFrame, UserStoppedSpeakingFrame,
};
use crate::metrics::{MetricRecord, TurnMetricsData};
use crate::processors::processor::{Processor, ProcessorContext, ProcessorWeight};
use crate::processors::FrameDirection;
use crate::utils::id::obj_id;

/// Maximum audio buffer size in samples (8 seconds at 16kHz).
const MAX_AUDIO_BUFFER: usize = 128_000;

/// Default turn completion probability threshold.
const DEFAULT_THRESHOLD: f32 = 0.5;

/// Default hard timeout before releasing a held stop frame.
const DEFAULT_HARD_TIMEOUT: Duration = Duration::from_secs(3);

/// Turn completion probability of an utterance of 16 kHz mono samples.
trait TurnPredictor: Send + Sync {
    fn predict(&mut self, audio: &[f32]) -> Result<f32, SmartTurnError>;
}

impl TurnPredictor for SmartTurn {
    fn predict(&mut self, audio: &[f32]) -> Result<f32, SmartTurnError> {
        SmartTurn::predict(self, audio)
    }
}

enum Predictor {
    /// No model here. `setup` or a start frame loads it; during an inference
    /// it is on the blocking pool.
    Unloaded,
    Ready(Box<dyn TurnPredictor>),
    /// The model could not be loaded, which the next frame reports.
    LoadFailed(SmartTurnError),
    /// A failure was reported upstream. Stop frames pass through undelayed
    /// until the next start frame.
    Failed,
}

struct PendingStop {
    frame: UserStoppedSpeakingFrame,
    /// Frames that arrived after the stop and must follow it downstream.
    held: Vec<FrameEnum>,
}

/// Smart Turn processor that gates UserStoppedSpeaking frames
/// based on neural turn completion detection.
pub struct SmartTurnProcessor {
    id: u64,
    name: String,
    model_path: Option<PathBuf>,
    predictor: Predictor,
    input: ModelInput,
    /// The most recent [`MAX_AUDIO_BUFFER`] samples of 16 kHz input audio.
    audio_buffer: VecDeque<f32>,
    pending_stop: Arc<Mutex<Option<PendingStop>>>,
    timeout_task: Option<tokio::task::JoinHandle<()>>,
    enable_metrics: bool,
    /// Probability threshold for turn completion
    completion_threshold: f32,
    /// Hard timeout after which the stop frame is released regardless
    hard_timeout: Duration,
}

crate::impl_processor!(SmartTurnProcessor);

impl SmartTurnProcessor {
    /// Create a processor that loads the Smart Turn model from
    /// `~/.cache/pipecat/models/smart_turn_v3.onnx`.
    pub fn new() -> Self {
        Self {
            id: obj_id(),
            name: "SmartTurn".to_string(),
            model_path: None,
            predictor: Predictor::Unloaded,
            input: ModelInput::new(),
            audio_buffer: VecDeque::with_capacity(MAX_AUDIO_BUFFER),
            pending_stop: Arc::new(Mutex::new(None)),
            timeout_task: None,
            enable_metrics: false,
            completion_threshold: DEFAULT_THRESHOLD,
            hard_timeout: DEFAULT_HARD_TIMEOUT,
        }
    }

    /// Load the Smart Turn ONNX model from this file instead of the cache.
    pub fn with_model_path(mut self, model_path: impl Into<PathBuf>) -> Self {
        self.model_path = Some(model_path.into());
        self
    }

    /// Set the completion probability threshold (default 0.5).
    pub fn with_threshold(mut self, threshold: f32) -> Self {
        self.completion_threshold = threshold;
        self
    }

    /// Set the hard timeout (default 3 seconds).
    pub fn with_hard_timeout(mut self, timeout: Duration) -> Self {
        self.hard_timeout = timeout;
        self
    }

    async fn load_model(&self) -> Predictor {
        match SmartTurn::load(self.model_path.clone()).await {
            Ok(model) => {
                tracing::info!("SmartTurn: model loaded successfully");
                Predictor::Ready(Box::new(model))
            }
            Err(err) => Predictor::LoadFailed(err),
        }
    }

    /// Stop gating and report why, once. A held stop frame is released.
    fn fail(&mut self, stage: &str, err: impl Display, ctx: &ProcessorContext) {
        self.predictor = Predictor::Failed;
        self.audio_buffer.clear();
        self.input.reset();
        self.release_pending(ctx, true);
        tracing::error!("SmartTurn: {stage} failed: {err}");
        ctx.send_upstream(
            ErrorFrame::non_fatal(format!("{} {stage} failed: {err}", self.name)).into(),
        );
    }

    fn defer_stop(&mut self, frame: UserStoppedSpeakingFrame, ctx: &ProcessorContext) {
        self.release_pending(ctx, true);
        let frame_id = frame.id();
        *self.pending_stop.lock().unwrap() = Some(PendingStop {
            frame,
            held: Vec::new(),
        });
        let deadline = tokio::time::Instant::now() + self.hard_timeout;
        let pending = Arc::clone(&self.pending_stop);
        let downstream = ctx.downstream_sender();
        let cancelled = ctx.cancel_token().clone();
        self.timeout_task = Some(tokio::spawn(async move {
            tokio::select! {
                _ = cancelled.cancelled() => {}
                _ = tokio::time::sleep_until(deadline) => {
                    let mut pending = pending.lock().unwrap();
                    if pending.as_ref().is_some_and(|stop| stop.frame.id() == frame_id) {
                        let stop = pending.take().unwrap();
                        let _ = downstream.send(stop.frame.into());
                        for frame in stop.held {
                            let _ = downstream.send(frame);
                        }
                    }
                }
            }
        }));
    }

    fn release_pending(&mut self, ctx: &ProcessorContext, emit_stop: bool) {
        if let Some(task) = self.timeout_task.take() {
            task.abort();
        }
        let mut pending = self.pending_stop.lock().unwrap();
        if let Some(pending) = pending.take() {
            if emit_stop {
                ctx.send_downstream(pending.frame.into());
            }
            for frame in pending.held {
                ctx.send_downstream(frame);
            }
        }
    }

    /// Queue `frame` behind a pending stop, or send it on if there is none.
    fn hold_or_send(&self, frame: FrameEnum, ctx: &ProcessorContext) {
        let mut pending = self.pending_stop.lock().unwrap();
        match pending.as_mut() {
            Some(pending) => pending.held.push(frame),
            None => ctx.send_downstream(frame),
        }
    }

    /// Append a frame of input audio to the model's audio window.
    fn buffer_audio(&mut self, audio: &AudioRawData, ctx: &ProcessorContext) {
        if !matches!(self.predictor, Predictor::Ready(_)) {
            return;
        }
        if let Err(err) = self.input.push(
            &audio.audio,
            audio.sample_rate,
            audio.num_channels,
            &mut self.audio_buffer,
        ) {
            return self.fail("audio conversion", err, ctx);
        }
        let excess = self.audio_buffer.len().saturating_sub(MAX_AUDIO_BUFFER);
        self.audio_buffer.drain(..excess);
    }

    /// Hold `stop` and run the model once on the audio heard so far,
    /// releasing the frame if the turn is complete.
    ///
    /// Inference runs on the blocking pool with the predictor and the audio
    /// moved there and back, so nothing is copied and only one inference can
    /// be in flight. Audio that arrives while the stop is held does not
    /// trigger another one: new speech cancels the stop and leads to a new
    /// one, and trailing silence is covered by the hard timeout.
    async fn decide(&mut self, stop: UserStoppedSpeakingFrame, ctx: &ProcessorContext) {
        let mut predictor = match mem::replace(&mut self.predictor, Predictor::Unloaded) {
            Predictor::Ready(predictor) => predictor,
            unavailable => {
                self.predictor = unavailable;
                tracing::debug!("SmartTurn: no model, passing UserStoppedSpeaking through");
                return ctx.send_downstream(stop.into());
            }
        };

        let received_at = tokio::time::Instant::now();
        self.defer_stop(stop, ctx);
        tracing::debug!(
            audio_samples = self.audio_buffer.len(),
            "SmartTurn: holding UserStoppedSpeaking"
        );
        if self.audio_buffer.is_empty() {
            self.predictor = Predictor::Ready(predictor);
            return;
        }

        let mut audio = mem::take(&mut self.audio_buffer);
        let inference = tokio::task::spawn_blocking(move || {
            let result = predictor.predict(audio.make_contiguous());
            (predictor, audio, result)
        })
        .await;

        let probability = match inference {
            Ok((predictor, audio, result)) => {
                self.predictor = Predictor::Ready(predictor);
                self.audio_buffer = audio;
                match result {
                    Ok(probability) => probability,
                    Err(err) => return self.fail("inference", err, ctx),
                }
            }
            Err(err) => return self.fail("inference task", err, ctx),
        };

        tracing::debug!("SmartTurn: turn completion probability = {probability:.3}");
        let is_complete = probability > self.completion_threshold;
        if self.enable_metrics {
            let metric = MetricRecord::Turn(TurnMetricsData {
                processor: self.name.clone(),
                model: Some("smart-turn-v3".into()),
                is_complete,
                probability: f64::from(probability),
                e2e_processing_time_ms: received_at.elapsed().as_secs_f64() * 1000.0,
            });
            ctx.send_downstream(MetricsFrame::from_records(vec![metric]).into());
        }
        if is_complete {
            tracing::debug!("SmartTurn: turn complete, releasing stop frame");
            self.release_pending(ctx, true);
        }
    }
}

impl Default for SmartTurnProcessor {
    fn default() -> Self {
        Self::new()
    }
}

impl Drop for SmartTurnProcessor {
    fn drop(&mut self) {
        if let Some(task) = self.timeout_task.take() {
            task.abort();
        }
    }
}

#[async_trait]
impl Processor for SmartTurnProcessor {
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
        if matches!(self.predictor, Predictor::Unloaded) {
            self.predictor = self.load_model().await;
        }
    }

    async fn cleanup(&mut self) {
        self.predictor = Predictor::Unloaded;
        self.audio_buffer.clear();
        self.input.reset();
        if let Some(task) = self.timeout_task.take() {
            task.abort();
        }
        self.pending_stop.lock().unwrap().take();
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
        if matches!(frame, FrameEnum::Start(_))
            && matches!(self.predictor, Predictor::Unloaded | Predictor::Failed)
        {
            self.predictor = self.load_model().await;
        }
        if let Predictor::LoadFailed(err) = &self.predictor {
            let err = err.to_string();
            self.fail("model load", err, ctx);
        }

        match frame {
            FrameEnum::Start(ref start) => {
                self.enable_metrics = start.enable_metrics;
                ctx.send_downstream(frame);
            }

            FrameEnum::InputAudioRaw(ref input) => {
                self.buffer_audio(&input.audio, ctx);
                self.hold_or_send(frame, ctx);
            }

            FrameEnum::UserStoppedSpeaking(stop) => self.decide(stop, ctx).await,

            FrameEnum::UserStartedSpeaking(_) => {
                self.release_pending(ctx, false);
                ctx.send_downstream(frame);
            }

            FrameEnum::End(_) | FrameEnum::Cancel(_) | FrameEnum::Interruption(_) => {
                self.release_pending(ctx, matches!(frame, FrameEnum::End(_)));
                self.audio_buffer.clear();
                self.input.reset();
                ctx.send_downstream(frame);
            }

            system if system.kind() == FrameKind::System => ctx.send_downstream(system),
            other => self.hold_or_send(other, ctx),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::frames::{InputAudioRawFrame, StartFrame, TextFrame, UserStartedSpeakingFrame};
    use tokio::sync::mpsc::{self, UnboundedReceiver};
    use tokio_util::sync::CancellationToken;

    /// What the fake predictor saw and what it should answer.
    #[derive(Default)]
    struct Script {
        /// The audio passed to each inference.
        calls: Vec<Vec<f32>>,
        probability: f32,
        fail: bool,
    }

    struct FakePredictor(Arc<Mutex<Script>>);

    impl TurnPredictor for FakePredictor {
        fn predict(&mut self, audio: &[f32]) -> Result<f32, SmartTurnError> {
            let mut script = self.0.lock().unwrap();
            script.calls.push(audio.to_vec());
            if script.fail {
                return Err(SmartTurnError::MissingOutput);
            }
            Ok(script.probability)
        }
    }

    struct Harness {
        processor: SmartTurnProcessor,
        script: Arc<Mutex<Script>>,
        ctx: ProcessorContext,
        down: UnboundedReceiver<FrameEnum>,
        up: UnboundedReceiver<FrameEnum>,
    }

    impl Harness {
        fn new(mut processor: SmartTurnProcessor, probability: Option<f32>) -> Self {
            let script = Arc::new(Mutex::new(Script::default()));
            if let Some(probability) = probability {
                script.lock().unwrap().probability = probability;
                processor.predictor = Predictor::Ready(Box::new(FakePredictor(script.clone())));
            }
            let (down_tx, down) = mpsc::unbounded_channel();
            let (up_tx, up) = mpsc::unbounded_channel();
            Self {
                processor,
                script,
                ctx: ProcessorContext::new(down_tx, up_tx, CancellationToken::new(), 1),
                down,
                up,
            }
        }

        /// A processor whose fake model answers `probability`.
        fn answering(probability: f32) -> Self {
            Self::new(SmartTurnProcessor::new(), Some(probability))
        }

        async fn send(&mut self, frame: impl Into<FrameEnum>) {
            self.processor
                .process(frame.into(), FrameDirection::Downstream, &self.ctx)
                .await;
        }

        /// 20 ms of 16 kHz mono audio.
        async fn audio(&mut self) {
            self.send(InputAudioRawFrame::new(vec![0; 640], 16000, 1))
                .await;
        }

        fn inferences(&self) -> usize {
            self.script.lock().unwrap().calls.len()
        }

        fn downstream(&mut self) -> Vec<FrameEnum> {
            std::iter::from_fn(|| self.down.try_recv().ok()).collect()
        }

        fn upstream(&mut self) -> Vec<FrameEnum> {
            std::iter::from_fn(|| self.up.try_recv().ok()).collect()
        }
    }

    fn is_non_fatal_error(frame: &FrameEnum) -> bool {
        matches!(frame, FrameEnum::Error(error) if !error.fatal)
    }

    #[tokio::test]
    async fn releases_held_stop_without_more_input() {
        let mut processor = SmartTurnProcessor::new().with_hard_timeout(Duration::from_millis(20));
        let (down, mut output) = mpsc::unbounded_channel();
        let (up, _) = mpsc::unbounded_channel();
        let ctx = ProcessorContext::for_test(down, up);
        let stop = UserStoppedSpeakingFrame::new();
        let stop_id = stop.id();

        processor.defer_stop(stop, &ctx);
        processor.hold_or_send(TextFrame::new("held").into(), &ctx);
        assert!(output.try_recv().is_err());
        tokio::time::timeout(Duration::from_secs(1), async {
            assert!(matches!(output.recv().await.unwrap(), FrameEnum::UserStoppedSpeaking(frame) if frame.id() == stop_id));
            assert!(matches!(output.recv().await.unwrap(), FrameEnum::Text(frame) if frame.text == "held"));
        }).await.unwrap();
    }

    #[tokio::test]
    async fn audio_during_a_pending_stop_does_not_rerun_inference() {
        let mut h = Harness::answering(0.1);
        for _ in 0..10 {
            h.audio().await;
        }
        assert_eq!(h.downstream().len(), 10);

        // The incomplete turn is judged once and its stop frame is held.
        h.send(UserStoppedSpeakingFrame::new()).await;
        assert_eq!(h.inferences(), 1);
        for _ in 0..100 {
            h.audio().await;
        }
        assert_eq!(h.inferences(), 1);
        assert!(h.downstream().is_empty());

        // New speech drops the stop and releases the audio held behind it.
        h.send(UserStartedSpeakingFrame::new()).await;
        let released = h.downstream();
        assert_eq!(released.len(), 101);
        assert!(released[..100]
            .iter()
            .all(|f| matches!(f, FrameEnum::InputAudioRaw(_))));
        assert!(matches!(released[100], FrameEnum::UserStartedSpeaking(_)));

        // The next stop is a new decision, made on all the audio so far.
        h.audio().await;
        h.send(UserStoppedSpeakingFrame::new()).await;
        assert_eq!(h.inferences(), 2);
        let script = h.script.lock().unwrap();
        assert_eq!(script.calls[0].len(), 10 * 320);
        assert_eq!(script.calls[1].len(), 111 * 320);
    }

    #[tokio::test]
    async fn complete_turn_releases_the_stop_at_once() {
        let mut h = Harness::answering(0.9);
        h.send(StartFrame::new(16000, 16000, false, true)).await;
        h.audio().await;
        h.send(UserStoppedSpeakingFrame::new()).await;
        h.audio().await;

        assert!(matches!(
            h.downstream()[..],
            [
                FrameEnum::Start(_),
                FrameEnum::InputAudioRaw(_),
                FrameEnum::Metrics(_),
                FrameEnum::UserStoppedSpeaking(_),
                FrameEnum::InputAudioRaw(_)
            ]
        ));
        assert_eq!(h.inferences(), 1);
        assert!(h.upstream().is_empty());
        // The audio window survives the round trip through the blocking pool.
        assert_eq!(h.processor.audio_buffer.len(), 640);
    }

    #[tokio::test]
    async fn stereo_audio_is_downmixed_before_buffering() {
        let mut h = Harness::answering(0.9);
        // 320 stereo sample frames: left at half scale, right silent.
        let stereo: Vec<u8> = (0..320)
            .flat_map(|_| [16384i16, 0])
            .flat_map(i16::to_le_bytes)
            .collect();
        h.send(InputAudioRawFrame::new(stereo, 16000, 2)).await;
        h.send(UserStoppedSpeakingFrame::new()).await;

        let script = h.script.lock().unwrap();
        assert_eq!(script.calls[0].len(), 320, "20 ms of stereo is 320 samples");
        assert!(script.calls[0].iter().all(|&sample| sample == 0.25));
    }

    #[tokio::test]
    async fn audio_window_keeps_the_most_recent_eight_seconds() {
        let mut h = Harness::answering(0.9);
        let ramp =
            |from: i16| -> Vec<u8> { (from..from + 16000).flat_map(i16::to_le_bytes).collect() };
        // Nine seconds, each starting one sample value higher.
        for second in 0..9 {
            h.send(InputAudioRawFrame::new(ramp(second), 16000, 1))
                .await;
        }
        assert_eq!(h.processor.audio_buffer.len(), MAX_AUDIO_BUFFER);
        assert_eq!(h.processor.audio_buffer[0], 1.0 / 32768.0);
        assert_eq!(
            h.processor.audio_buffer[MAX_AUDIO_BUFFER - 1],
            16007.0 / 32768.0
        );
    }

    #[tokio::test]
    async fn unusable_audio_reports_one_error_and_stops_pass_through() {
        let mut h = Harness::answering(0.1);
        for _ in 0..3 {
            h.send(InputAudioRawFrame::new(vec![0; 640], 0, 1)).await;
        }
        h.send(UserStoppedSpeakingFrame::new()).await;
        h.audio().await;

        assert!(matches!(
            h.downstream()[..],
            [
                FrameEnum::InputAudioRaw(_),
                FrameEnum::InputAudioRaw(_),
                FrameEnum::InputAudioRaw(_),
                FrameEnum::UserStoppedSpeaking(_),
                FrameEnum::InputAudioRaw(_)
            ]
        ));
        let upstream = h.upstream();
        assert_eq!(upstream.len(), 1);
        assert!(is_non_fatal_error(&upstream[0]));
        assert_eq!(h.inferences(), 0);
    }

    #[tokio::test]
    async fn model_load_failure_reports_one_error_and_frames_still_flow() {
        let processor = SmartTurnProcessor::new().with_model_path("/nonexistent/smart_turn.onnx");
        let mut h = Harness::new(processor, None);
        h.processor.setup().await;
        assert!(h.upstream().is_empty());

        h.audio().await;
        h.send(UserStoppedSpeakingFrame::new()).await;
        h.audio().await;

        assert!(matches!(
            h.downstream()[..],
            [
                FrameEnum::InputAudioRaw(_),
                FrameEnum::UserStoppedSpeaking(_),
                FrameEnum::InputAudioRaw(_)
            ]
        ));
        let upstream = h.upstream();
        assert_eq!(upstream.len(), 1);
        assert!(is_non_fatal_error(&upstream[0]));
    }

    #[tokio::test]
    async fn inference_failure_releases_the_stop_and_reports_once() {
        let mut h = Harness::answering(0.1);
        h.script.lock().unwrap().fail = true;
        h.audio().await;
        h.send(UserStoppedSpeakingFrame::new()).await;
        h.send(UserStoppedSpeakingFrame::new()).await;

        assert!(matches!(
            h.downstream()[..],
            [
                FrameEnum::InputAudioRaw(_),
                FrameEnum::UserStoppedSpeaking(_),
                FrameEnum::UserStoppedSpeaking(_)
            ]
        ));
        let upstream = h.upstream();
        assert_eq!(upstream.len(), 1);
        assert!(is_non_fatal_error(&upstream[0]));
        assert_eq!(h.inferences(), 1);
    }
}
