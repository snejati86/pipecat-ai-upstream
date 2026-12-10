// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! Silero VAD processor — neural-network voice activity detection.
//!
//! Input audio of any sample rate and channel count is analysed in 32 ms
//! windows and always passed through. If the model cannot be loaded or a
//! frame cannot be analysed, the processor emits one non-fatal error
//! upstream and stops analysing until the next start frame.

use std::fmt::Display;
use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};

use async_trait::async_trait;

use crate::audio::resampler::ModelInput;
use crate::audio::vad::silero::{SileroError, SileroVAD, SILERO_CHUNK_SAMPLES, SILERO_WINDOW};
use crate::audio::vad::state_machine::{VADEvent, VADStateMachine};
use crate::audio::vad::{VADParams, VADState};
use crate::frames::frame_enum::FrameEnum;
use crate::frames::{
    AudioRawData, ErrorFrame, UserStartedSpeakingFrame, UserStoppedSpeakingFrame,
    VADUserStartedSpeakingFrame, VADUserStoppedSpeakingFrame,
};
use crate::processors::processor::{Processor, ProcessorContext, ProcessorWeight};
use crate::processors::FrameDirection;
use crate::utils::id::obj_id;

/// Speech probability of consecutive [`SILERO_CHUNK_SAMPLES`]-sample windows.
trait SpeechModel: Send + Sync {
    fn process(&mut self, window: &[f32]) -> Result<f32, SileroError>;
    fn reset(&mut self);
}

impl SpeechModel for SileroVAD {
    fn process(&mut self, window: &[f32]) -> Result<f32, SileroError> {
        SileroVAD::process(self, window)
    }

    fn reset(&mut self) {
        SileroVAD::reset(self);
    }
}

enum Analysis {
    /// No model yet. `setup` or a start frame loads it.
    Unloaded,
    Running(Box<dyn SpeechModel>),
    /// The model could not be loaded, which the next frame reports.
    LoadFailed(SileroError),
    /// A failure was reported upstream. Audio passes through unanalysed
    /// until the next start frame.
    Failed,
}

/// Silero VAD Processor that wraps the Silero VAD v5 ONNX model
/// with a VADStateMachine for speech boundary detection.
pub struct SileroVADProcessor {
    id: u64,
    name: String,
    model_path: Option<PathBuf>,
    analysis: Analysis,
    state_machine: VADStateMachine,
    input: ModelInput,
    /// 16 kHz samples that do not fill a model window yet.
    samples: Vec<f32>,
}

crate::impl_processor!(SileroVADProcessor);

impl SileroVADProcessor {
    /// Create a processor that downloads the Silero model on first use and
    /// caches it under `~/.cache/pipecat/models/`.
    pub fn new(params: VADParams) -> Self {
        Self {
            id: obj_id(),
            name: "SileroVAD".to_string(),
            model_path: None,
            analysis: Analysis::Unloaded,
            state_machine: VADStateMachine::new(params, SILERO_WINDOW),
            input: ModelInput::new(),
            samples: Vec::with_capacity(SILERO_CHUNK_SAMPLES * 4),
        }
    }

    /// Load the Silero VAD v5 ONNX model from a local file instead of
    /// downloading it.
    pub fn with_model_path(mut self, model_path: impl Into<PathBuf>) -> Self {
        self.model_path = Some(model_path.into());
        self
    }

    async fn load_model(&self) -> Analysis {
        let loaded = match &self.model_path {
            Some(path) => SileroVAD::load(path).await,
            None => SileroVAD::new().await,
        };
        match loaded {
            Ok(model) => {
                tracing::info!("SileroVAD: model loaded successfully");
                Analysis::Running(Box::new(model))
            }
            Err(err) => Analysis::LoadFailed(err),
        }
    }

    /// Stop analysing and report why, once. A turn the detector had opened
    /// is closed, since it can no longer see the speech end.
    fn fail(&mut self, stage: &str, err: impl Display, ctx: &ProcessorContext) {
        self.analysis = Analysis::Failed;
        if matches!(
            self.state_machine.state(),
            VADState::Speaking | VADState::Stopping
        ) {
            Self::emit(VADEvent::SpeechStopped, self.state_machine.params(), ctx);
        }
        self.reset();
        tracing::error!("SileroVAD: {stage} failed: {err}");
        ctx.send_upstream(
            ErrorFrame::non_fatal(format!("{} {stage} failed: {err}", self.name)).into(),
        );
    }

    fn reset(&mut self) {
        if let Analysis::Running(model) = &mut self.analysis {
            model.reset();
        }
        self.state_machine.reset();
        self.input.reset();
        self.samples.clear();
    }

    fn emit(event: VADEvent, params: &VADParams, ctx: &ProcessorContext) {
        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs_f64();
        match event {
            VADEvent::SpeechStarted => {
                tracing::debug!("SileroVAD: speech started");
                ctx.send_downstream(UserStartedSpeakingFrame::new().into());
                ctx.send_downstream(
                    VADUserStartedSpeakingFrame::new(params.start_secs, timestamp).into(),
                );
            }
            VADEvent::SpeechStopped => {
                tracing::debug!("SileroVAD: speech stopped");
                ctx.send_downstream(UserStoppedSpeakingFrame::new().into());
                ctx.send_downstream(
                    VADUserStoppedSpeakingFrame::new(params.stop_secs, timestamp).into(),
                );
            }
        }
    }

    /// Run the model over every complete window of buffered audio, emitting
    /// speech start/stop frames.
    fn analyze(&mut self, audio: &AudioRawData, ctx: &ProcessorContext) {
        let Analysis::Running(model) = &mut self.analysis else {
            return;
        };
        if let Err(err) = self.input.push(
            &audio.audio,
            audio.sample_rate,
            audio.num_channels,
            &mut self.samples,
        ) {
            return self.fail("audio conversion", err, ctx);
        }

        let mut windows = self.samples.chunks_exact(SILERO_CHUNK_SAMPLES);
        let mut failure = None;
        for window in &mut windows {
            match model.process(window) {
                Ok(probability) => {
                    tracing::trace!(prob = probability, "SileroVAD: chunk probability");
                    let event = self
                        .state_machine
                        .process_confidence(f64::from(probability));
                    if let Some(event) = event {
                        Self::emit(event, self.state_machine.params(), ctx);
                    }
                }
                Err(err) => {
                    failure = Some(err);
                    break;
                }
            }
        }
        if let Some(err) = failure {
            return self.fail("inference", err, ctx);
        }
        let analyzed = self.samples.len() - windows.remainder().len();
        self.samples.drain(..analyzed);
    }
}

#[async_trait]
impl Processor for SileroVADProcessor {
    fn name(&self) -> &str {
        &self.name
    }

    fn id(&self) -> u64 {
        self.id
    }

    fn weight(&self) -> ProcessorWeight {
        ProcessorWeight::Standard
    }

    async fn setup(&mut self) {
        if matches!(self.analysis, Analysis::Unloaded) {
            self.analysis = self.load_model().await;
        }
    }

    async fn cleanup(&mut self) {
        self.reset();
        self.analysis = Analysis::Unloaded;
    }

    async fn process(
        &mut self,
        frame: FrameEnum,
        direction: FrameDirection,
        ctx: &ProcessorContext,
    ) {
        if matches!(frame, FrameEnum::Start(_))
            && matches!(self.analysis, Analysis::Unloaded | Analysis::Failed)
        {
            self.analysis = self.load_model().await;
        }
        if let Analysis::LoadFailed(err) = &self.analysis {
            let err = err.to_string();
            self.fail("model load", err, ctx);
        }

        match &frame {
            FrameEnum::InputAudioRaw(input) => self.analyze(&input.audio, ctx),
            FrameEnum::VADParamsUpdate(update) => {
                self.state_machine.update_params(update.params.clone());
            }
            FrameEnum::End(_) | FrameEnum::Cancel(_) => {
                tracing::debug!("SileroVAD: reset");
                self.reset();
            }
            _ => {}
        }
        ctx.send(frame, direction);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::frames::{InputAudioRawFrame, StartFrame, VADParamsUpdateFrame};
    use std::sync::{Arc, Mutex};
    use tokio::sync::mpsc::{self, UnboundedReceiver};
    use tokio_util::sync::CancellationToken;

    /// What the fake model saw and what it should answer.
    #[derive(Default)]
    struct Script {
        windows: Vec<Vec<f32>>,
        probability: f32,
        fail: bool,
        resets: usize,
    }

    struct FakeModel(Arc<Mutex<Script>>);

    impl SpeechModel for FakeModel {
        fn process(&mut self, window: &[f32]) -> Result<f32, SileroError> {
            let mut script = self.0.lock().unwrap();
            if script.fail {
                return Err(SileroError::EmptyProbability);
            }
            script.windows.push(window.to_vec());
            Ok(script.probability)
        }

        fn reset(&mut self) {
            self.0.lock().unwrap().resets += 1;
        }
    }

    struct Harness {
        processor: SileroVADProcessor,
        script: Arc<Mutex<Script>>,
        ctx: ProcessorContext,
        down: UnboundedReceiver<FrameEnum>,
        up: UnboundedReceiver<FrameEnum>,
    }

    impl Harness {
        fn new(mut processor: SileroVADProcessor, with_model: bool) -> Self {
            let script = Arc::new(Mutex::new(Script::default()));
            if with_model {
                processor.analysis = Analysis::Running(Box::new(FakeModel(script.clone())));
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

        fn with_fake_model() -> Self {
            Self::new(SileroVADProcessor::new(VADParams::default()), true)
        }

        async fn send(&mut self, frame: impl Into<FrameEnum>) {
            self.processor
                .process(frame.into(), FrameDirection::Downstream, &self.ctx)
                .await;
        }

        /// One 32 ms mono window at 16 kHz with the given model answer.
        async fn window(&mut self, probability: f32) -> Vec<FrameEnum> {
            self.script.lock().unwrap().probability = probability;
            self.send(InputAudioRawFrame::new(vec![0; 1024], 16000, 1))
                .await;
            self.downstream()
        }

        fn downstream(&mut self) -> Vec<FrameEnum> {
            std::iter::from_fn(|| self.down.try_recv().ok()).collect()
        }

        fn upstream(&mut self) -> Vec<FrameEnum> {
            std::iter::from_fn(|| self.up.try_recv().ok()).collect()
        }

        /// Windows fed until the frames they produce satisfy `found`.
        async fn windows_until(&mut self, probability: f32, found: fn(&FrameEnum) -> bool) -> u32 {
            for count in 1..=200 {
                if self.window(probability).await.iter().any(found) {
                    return count;
                }
            }
            panic!("no matching frame after 200 windows");
        }
    }

    fn pcm(samples: impl IntoIterator<Item = i16>) -> Vec<u8> {
        samples.into_iter().flat_map(i16::to_le_bytes).collect()
    }

    fn is_non_fatal_error(frame: &FrameEnum) -> bool {
        matches!(frame, FrameEnum::Error(error) if !error.fatal)
    }

    #[tokio::test]
    async fn speech_frames_precede_the_audio_that_confirmed_them() {
        let mut h = Harness::with_fake_model();
        for _ in 0..5 {
            let frames = h.window(0.9).await;
            assert!(matches!(frames[..], [FrameEnum::InputAudioRaw(_)]));
        }
        let frames = h.window(0.9).await;
        assert!(matches!(
            frames[..],
            [
                FrameEnum::UserStartedSpeaking(_),
                FrameEnum::VADUserStartedSpeaking(_),
                FrameEnum::InputAudioRaw(_)
            ]
        ));
        assert!(h.upstream().is_empty());
    }

    #[tokio::test]
    async fn params_update_keeps_32_ms_timing() {
        let mut h = Harness::with_fake_model();
        h.send(VADParamsUpdateFrame::new(VADParams::default()))
            .await;
        assert!(matches!(
            h.downstream()[..],
            [FrameEnum::VADParamsUpdate(_)]
        ));

        // 0.2 s and 0.8 s in 32 ms windows, not in 10 ms windows.
        let started = h
            .windows_until(0.9, |f| matches!(f, FrameEnum::UserStartedSpeaking(_)))
            .await;
        let stopped = h
            .windows_until(0.0, |f| matches!(f, FrameEnum::UserStoppedSpeaking(_)))
            .await;
        assert_eq!((started, stopped), (6, 25));
    }

    #[tokio::test]
    async fn stereo_audio_is_downmixed_before_analysis() {
        let mut h = Harness::with_fake_model();
        // 512 stereo sample frames: left at half scale, right silent.
        let stereo = pcm((0..512).flat_map(|_| [16384, 0]));
        h.send(InputAudioRawFrame::new(stereo, 16000, 2)).await;

        let script = h.script.lock().unwrap();
        assert_eq!(script.windows.len(), 1, "32 ms of stereo is one window");
        assert!(script.windows[0].iter().all(|&sample| sample == 0.25));
    }

    #[tokio::test]
    async fn resampled_audio_reaches_the_model_at_16_khz() {
        let mut h = Harness::with_fake_model();
        // One second of 8 kHz stereo in 20 ms frames.
        for _ in 0..50 {
            h.send(InputAudioRawFrame::new(vec![0; 640], 8000, 2)).await;
        }
        let windows = h.script.lock().unwrap().windows.len();
        // 16000 samples less the resampler delay, in 512-sample windows.
        assert!((28..=31).contains(&windows), "{windows}");
    }

    #[tokio::test]
    async fn unusable_audio_reports_one_error_and_keeps_flowing() {
        let mut h = Harness::with_fake_model();
        for _ in 0..3 {
            h.send(InputAudioRawFrame::new(vec![0; 1024], 0, 1)).await;
        }
        h.send(InputAudioRawFrame::new(vec![0; 1024], 16000, 1))
            .await;

        let downstream = h.downstream();
        assert_eq!(downstream.len(), 4);
        assert!(downstream
            .iter()
            .all(|f| matches!(f, FrameEnum::InputAudioRaw(_))));
        let upstream = h.upstream();
        assert_eq!(upstream.len(), 1);
        assert!(is_non_fatal_error(&upstream[0]));
        assert!(h.script.lock().unwrap().windows.is_empty());
    }

    #[tokio::test]
    async fn model_load_failure_reports_one_error_and_audio_still_flows() {
        let processor = SileroVADProcessor::new(VADParams::default())
            .with_model_path("/nonexistent/silero_vad.onnx");
        let mut h = Harness::new(processor, false);
        h.processor.setup().await;
        assert!(h.upstream().is_empty());

        h.send(InputAudioRawFrame::new(vec![0; 1024], 16000, 1))
            .await;
        for _ in 0..3 {
            h.send(InputAudioRawFrame::new(vec![0; 1024], 8000, 2))
                .await;
        }

        assert_eq!(h.downstream().len(), 4);
        let upstream = h.upstream();
        assert_eq!(upstream.len(), 1);
        assert!(is_non_fatal_error(&upstream[0]));
    }

    #[tokio::test]
    async fn start_frame_loads_the_model_when_setup_did_not_run() {
        let processor = SileroVADProcessor::new(VADParams::default())
            .with_model_path("/nonexistent/silero_vad.onnx");
        let mut h = Harness::new(processor, false);
        h.send(StartFrame::new(16000, 16000, false, false)).await;

        assert!(matches!(h.downstream()[..], [FrameEnum::Start(_)]));
        let upstream = h.upstream();
        assert_eq!(upstream.len(), 1);
        assert!(is_non_fatal_error(&upstream[0]));
        assert!(matches!(h.processor.analysis, Analysis::Failed));
    }

    #[tokio::test]
    async fn inference_failure_closes_the_open_turn() {
        let mut h = Harness::with_fake_model();
        h.windows_until(0.9, |f| matches!(f, FrameEnum::UserStartedSpeaking(_)))
            .await;

        h.script.lock().unwrap().fail = true;
        h.send(InputAudioRawFrame::new(vec![0; 1024], 16000, 1))
            .await;
        assert!(matches!(
            h.downstream()[..],
            [
                FrameEnum::UserStoppedSpeaking(_),
                FrameEnum::VADUserStoppedSpeaking(_),
                FrameEnum::InputAudioRaw(_)
            ]
        ));
        let upstream = h.upstream();
        assert_eq!(upstream.len(), 1);
        assert!(is_non_fatal_error(&upstream[0]));

        // Later audio is passed through without touching the model.
        h.script.lock().unwrap().fail = false;
        let frames = h.window(0.9).await;
        assert!(matches!(frames[..], [FrameEnum::InputAudioRaw(_)]));
        assert!(h.upstream().is_empty());
    }

    #[tokio::test]
    async fn end_frame_resets_the_model_and_partial_window() {
        let mut h = Harness::with_fake_model();
        h.send(InputAudioRawFrame::new(vec![0; 600], 16000, 1))
            .await;
        assert_eq!(h.processor.samples.len(), 300);
        h.send(crate::frames::EndFrame::new()).await;
        assert!(h.processor.samples.is_empty());
        assert_eq!(h.script.lock().unwrap().resets, 1);
    }
}
