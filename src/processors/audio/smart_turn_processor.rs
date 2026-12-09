// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! Smart Turn processor — neural-network turn completion detection.
//!
//! Intercepts `UserStoppedSpeaking` frames and uses the Smart Turn model
//! to determine if the user has truly finished their turn. If the model
//! indicates the turn is incomplete, the frame is held until either:
//! - More audio arrives and the model confirms turn completion
//! - A hard timeout is reached
//! - The user starts speaking again (cancels the pending stop)

use std::collections::VecDeque;
use std::fmt;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;

use crate::audio::resampler::{pcm16_to_f32, AudioResampler, TARGET_SAMPLE_RATE};
use crate::audio::smart_turn::SmartTurn;
use crate::frames::frame_enum::FrameEnum;
use crate::frames::{Frame, FrameKind, MetricsFrame, UserStoppedSpeakingFrame};
use crate::metrics::{MetricRecord, TurnMetricsData};
use crate::processors::processor::{Processor, ProcessorContext, ProcessorWeight};
use crate::processors::FrameDirection;
use crate::utils::base_object::obj_id;

/// Maximum audio buffer size in samples (8 seconds at 16kHz).
const MAX_AUDIO_BUFFER: usize = 128_000;

/// Default turn completion probability threshold.
const DEFAULT_THRESHOLD: f32 = 0.5;

/// Default hard timeout before releasing a held stop frame.
const DEFAULT_HARD_TIMEOUT: Duration = Duration::from_secs(3);

struct PendingStop {
    frame: UserStoppedSpeakingFrame,
    held: Vec<FrameEnum>,
    received_at: tokio::time::Instant,
}

/// Smart Turn processor that gates UserStoppedSpeaking frames
/// based on neural turn completion detection.
pub struct SmartTurnProcessor {
    id: u64,
    name: String,
    smart_turn: Option<SmartTurn>,
    model_path: Option<String>,
    /// Ring buffer of f32 audio samples at 16kHz
    audio_buffer: VecDeque<f32>,
    pending_stop: Arc<Mutex<Option<PendingStop>>>,
    timeout_task: Option<tokio::task::JoinHandle<()>>,
    enable_metrics: bool,
    /// Probability threshold for turn completion
    completion_threshold: f32,
    /// Hard timeout after which the stop frame is released regardless
    hard_timeout: Duration,
    /// Resampler for converting input sample rate to 16kHz
    resampler: Option<AudioResampler>,
    input_sample_rate: u32,
    initialized: bool,
}

impl SmartTurnProcessor {
    /// Create a new SmartTurnProcessor.
    ///
    /// # Arguments
    /// * `model_path` - Optional path to the Smart Turn ONNX model.
    ///   If None, tries to load from `~/.cache/pipecat/models/smart_turn_v3.onnx`.
    pub fn new(model_path: Option<String>) -> Self {
        Self {
            id: obj_id(),
            name: "SmartTurn".to_string(),
            smart_turn: None,
            model_path,
            audio_buffer: VecDeque::with_capacity(MAX_AUDIO_BUFFER),
            pending_stop: Arc::new(Mutex::new(None)),
            timeout_task: None,
            enable_metrics: false,
            completion_threshold: DEFAULT_THRESHOLD,
            hard_timeout: DEFAULT_HARD_TIMEOUT,
            resampler: None,
            input_sample_rate: 0,
            initialized: false,
        }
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

    fn init_resampler(&mut self, input_sample_rate: u32) {
        self.input_sample_rate = input_sample_rate;

        if AudioResampler::needs_resampling(input_sample_rate) {
            self.resampler = Some(AudioResampler::new(input_sample_rate));
            tracing::info!(
                "SmartTurn: resampler {}Hz -> {}Hz",
                input_sample_rate,
                TARGET_SAMPLE_RATE
            );
        }
    }

    fn defer_stop(&mut self, frame: UserStoppedSpeakingFrame, ctx: &ProcessorContext) {
        self.release_pending(ctx, true);
        let received_at = tokio::time::Instant::now();
        let frame_id = frame.id();
        *self.pending_stop.lock().unwrap() = Some(PendingStop {
            frame,
            held: Vec::new(),
            received_at,
        });
        let deadline = received_at + self.hard_timeout;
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

    fn hold_or_send(&self, frame: FrameEnum, ctx: &ProcessorContext) -> bool {
        let mut pending = self.pending_stop.lock().unwrap();
        if let Some(pending) = pending.as_mut() {
            pending.held.push(frame);
            true
        } else {
            ctx.send_downstream(frame);
            false
        }
    }

    /// Append samples to audio buffer (with cap).
    fn append_audio(&mut self, samples: &[f32]) {
        for &s in samples {
            if self.audio_buffer.len() >= MAX_AUDIO_BUFFER {
                self.audio_buffer.pop_front();
            }
            self.audio_buffer.push_back(s);
        }
    }

    /// Check hard timeout and run inference if pending.
    ///
    /// Uses `spawn_blocking` for ONNX inference to avoid blocking the
    /// tokio runtime thread.
    async fn check_pending(&mut self, ctx: &ProcessorContext) {
        let received_at = self
            .pending_stop
            .lock()
            .unwrap()
            .as_ref()
            .map(|p| p.received_at);
        let Some(received_at) = received_at else {
            return;
        };

        // Run inference
        if self.smart_turn.is_some() {
            let audio: Vec<f32> = self.audio_buffer.make_contiguous().to_vec();
            if !audio.is_empty() {
                // Take the model temporarily to move it into spawn_blocking
                let mut model = self.smart_turn.take().unwrap();
                let result = tokio::task::spawn_blocking(move || {
                    let r = model.predict(&audio);
                    (model, r)
                })
                .await;

                match result {
                    Ok((model, Ok(prob))) => {
                        self.smart_turn = Some(model);
                        tracing::debug!("SmartTurn: turn completion probability = {:.3}", prob);
                        let is_complete = prob > self.completion_threshold;
                        if self.enable_metrics {
                            let metric = MetricRecord::Turn(TurnMetricsData {
                                processor: self.name.clone(),
                                model: Some("smart-turn-v3".into()),
                                is_complete,
                                probability: f64::from(prob),
                                e2e_processing_time_ms: received_at.elapsed().as_secs_f64()
                                    * 1000.0,
                            });
                            ctx.send_downstream(MetricsFrame::from_records(vec![metric]).into());
                        }
                        if is_complete {
                            tracing::debug!("SmartTurn: turn complete, releasing stop frame");
                            self.release_pending(ctx, true);
                        }
                    }
                    Ok((model, Err(e))) => {
                        self.smart_turn = Some(model);
                        tracing::warn!("SmartTurn: inference error: {e}, releasing stop frame");
                        self.release_pending(ctx, true);
                    }
                    Err(e) => {
                        tracing::error!("SmartTurn: spawn_blocking panicked: {e}");
                        self.release_pending(ctx, true);
                    }
                }
            }
        } else {
            // No model loaded, pass through immediately
            self.release_pending(ctx, true);
        }
    }
}

impl fmt::Debug for SmartTurnProcessor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SmartTurnProcessor")
            .field("id", &self.id)
            .field("pending_stop", &self.pending_stop.lock().unwrap().is_some())
            .field("audio_buffer_len", &self.audio_buffer.len())
            .field("threshold", &self.completion_threshold)
            .finish()
    }
}

impl fmt::Display for SmartTurnProcessor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "SmartTurn")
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
        let result = if let Some(ref path) = self.model_path {
            SmartTurn::from_path(std::path::Path::new(path))
        } else {
            SmartTurn::from_cache()
        };

        match result {
            Ok(st) => {
                self.smart_turn = Some(st);
                tracing::info!("SmartTurn: model loaded successfully");
            }
            Err(e) => {
                tracing::warn!("SmartTurn: model not available ({}), will pass through", e);
            }
        }
    }

    async fn cleanup(&mut self) {
        self.smart_turn = None;
        self.audio_buffer.clear();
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
        match frame {
            FrameEnum::Start(ref sf) => {
                self.enable_metrics = sf.enable_metrics;
                if !self.initialized && sf.audio_in_sample_rate > 0 {
                    self.init_resampler(sf.audio_in_sample_rate);
                    self.initialized = true;
                }
                ctx.send_downstream(frame);
            }

            FrameEnum::InputAudioRaw(ref af) => {
                if !self.initialized && af.audio.sample_rate > 0 {
                    self.init_resampler(af.audio.sample_rate);
                    self.initialized = true;
                }

                // Convert and buffer audio
                let f32_samples = pcm16_to_f32(&af.audio.audio);
                let resampled = if let Some(ref mut r) = self.resampler {
                    r.resample(&f32_samples)
                } else {
                    f32_samples
                };
                self.append_audio(&resampled);

                if self.hold_or_send(frame, ctx) {
                    self.check_pending(ctx).await;
                }
            }

            FrameEnum::UserStoppedSpeaking(stop_frame) => {
                if self.smart_turn.is_some() {
                    // Hold the frame and run inference
                    self.defer_stop(stop_frame, ctx);
                    tracing::debug!(
                        audio_samples = self.audio_buffer.len(),
                        "SmartTurn: holding UserStoppedSpeaking"
                    );

                    // Run immediate inference on current audio buffer
                    self.check_pending(ctx).await;
                } else {
                    // No model, pass through
                    tracing::debug!("SmartTurn: no model, passing UserStoppedSpeaking through");
                    ctx.send_downstream(FrameEnum::UserStoppedSpeaking(stop_frame));
                }
            }

            FrameEnum::UserStartedSpeaking(_) => {
                self.release_pending(ctx, false);
                ctx.send_downstream(frame);
            }

            FrameEnum::End(_) | FrameEnum::Cancel(_) | FrameEnum::Interruption(_) => {
                self.release_pending(ctx, matches!(frame, FrameEnum::End(_)));
                self.audio_buffer.clear();
                ctx.send_downstream(frame);
            }

            system if system.kind() == FrameKind::System => ctx.send_downstream(system),
            other => {
                self.hold_or_send(other, ctx);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::frames::TextFrame;
    use tokio::sync::mpsc;

    #[tokio::test]
    async fn releases_held_stop_without_more_input() {
        let mut processor =
            SmartTurnProcessor::new(None).with_hard_timeout(Duration::from_millis(20));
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
}
