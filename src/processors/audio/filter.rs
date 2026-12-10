// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! Audio filtering at the input or output edge of a Pipecat pipeline.
//!
//! Insert an input filter before VAD/STT or an output filter between TTS and
//! playback. A failing filter emits a nonfatal upstream error once and passes
//! the original PCM through for the rest of the session.

use std::error::Error;

use async_trait::async_trait;
use serde_json::{Map, Value};

use crate::frames::{AudioRawData, ErrorFrame, Frame, FrameEnum};
use crate::processors::{FrameDirection, Processor, ProcessorContext};
use crate::utils::id::obj_id;

/// The error of a filter implementation. Filters are supplied by the
/// application and wrap native audio libraries, so their error type is erased.
pub type FilterError = Box<dyn Error + Send + Sync>;

/// Control frames received by a running audio filter.
#[derive(Debug)]
pub enum FilterControl<'a> {
    Enable(bool),
    Settings(&'a Map<String, Value>),
    Other,
}

/// A stateful PCM16 filter, owned by one input or output stream.
#[async_trait]
pub trait AudioFilter: Send {
    /// Initialize for the transport's sample rate, or reinitialize after a rate change.
    async fn start(&mut self, _sample_rate: u32) -> Result<(), FilterError> {
        Ok(())
    }

    /// Release resources acquired during a start attempt.
    async fn stop(&mut self) -> Result<(), FilterError> {
        Ok(())
    }

    /// Handle runtime configuration. The processor implements enable/bypass itself.
    async fn control(&mut self, _control: FilterControl<'_>) -> Result<(), FilterError> {
        Ok(())
    }

    /// Return filtered PCM16 in the input format. An empty result buffers this frame.
    async fn filter(&mut self, audio: &AudioRawData) -> Result<Vec<u8>, FilterError>;
}

#[derive(Clone, Copy)]
enum AudioSide {
    Input,
    Output,
}

#[derive(Clone, Copy)]
enum FilterState {
    Idle,
    Running(u32),
    Failed,
}

/// Apply a filter to one side of a pipeline while preserving frame identity,
/// direction, timestamps and channel metadata.
pub struct AudioFilterProcessor {
    id: u64,
    name: String,
    side: AudioSide,
    filter: Box<dyn AudioFilter>,
    state: FilterState,
    enabled: bool,
}

crate::impl_processor!(AudioFilterProcessor);

impl AudioFilterProcessor {
    /// Apply to input audio, typically before speech recognition.
    pub fn input(filter: impl AudioFilter + 'static) -> Self {
        Self::new(AudioSide::Input, filter)
    }

    /// Apply to default-destination output audio and TTS audio before playback or recording.
    pub fn output(filter: impl AudioFilter + 'static) -> Self {
        Self::new(AudioSide::Output, filter)
    }

    fn new(side: AudioSide, filter: impl AudioFilter + 'static) -> Self {
        Self {
            id: obj_id(),
            name: match side {
                AudioSide::Input => "InputAudioFilter",
                AudioSide::Output => "OutputAudioFilter",
            }
            .into(),
            side,
            filter: Box::new(filter),
            state: FilterState::Idle,
            enabled: true,
        }
    }

    fn fail(&mut self, stage: &str, err: FilterError, ctx: &ProcessorContext) {
        self.state = FilterState::Failed;
        ctx.send_upstream(
            ErrorFrame::non_fatal(format!("{} {stage} failed: {err}", self.name)).into(),
        );
    }

    async fn stop(&mut self) -> Result<(), FilterError> {
        if matches!(self.state, FilterState::Idle) {
            return Ok(());
        }
        self.state = FilterState::Idle;
        self.filter.stop().await
    }

    async fn start(&mut self, rate: u32, ctx: &ProcessorContext) {
        if let Err(err) = self.stop().await {
            ctx.send_upstream(
                ErrorFrame::non_fatal(format!("{} cleanup failed: {err}", self.name)).into(),
            );
        }
        match self.filter.start(rate).await {
            Ok(()) => self.state = FilterState::Running(rate),
            Err(err) => self.fail("setup", err, ctx),
        }
    }

    async fn control(&mut self, control: FilterControl<'_>, ctx: &ProcessorContext) {
        if let FilterControl::Enable(enable) = control {
            self.enabled = enable;
        }
        if matches!(self.state, FilterState::Running(_)) {
            if let Err(err) = self.filter.control(control).await {
                self.fail("control update", err, ctx);
            }
        }
    }

    /// Returns false when the filter is buffering and the frame should be held back.
    async fn filter_audio(&mut self, audio: &mut AudioRawData, ctx: &ProcessorContext) -> bool {
        if matches!(self.state, FilterState::Failed) || !self.enabled {
            return true;
        }
        if !matches!(self.state, FilterState::Running(rate) if rate == audio.sample_rate) {
            self.start(audio.sample_rate, ctx).await;
        }
        if matches!(self.state, FilterState::Failed) {
            return true;
        }
        match self.filter.filter(audio).await {
            Ok(pcm) if pcm.is_empty() => return false,
            Ok(pcm) => *audio = AudioRawData::new(pcm, audio.sample_rate, audio.num_channels),
            Err(err) => self.fail("processing", err, ctx),
        }
        true
    }
}

#[async_trait]
impl Processor for AudioFilterProcessor {
    fn name(&self) -> &str {
        &self.name
    }
    fn id(&self) -> u64 {
        self.id
    }

    async fn process(&mut self, mut frame: FrameEnum, dir: FrameDirection, ctx: &ProcessorContext) {
        // Pipecat output filters belong to the default transport destination.
        if matches!(self.side, AudioSide::Output)
            && frame
                .transport_destination()
                .is_some_and(|dest| !dest.is_empty())
        {
            ctx.send(frame, dir);
            return;
        }
        match &mut frame {
            FrameEnum::Start(f) => {
                let rate = match self.side {
                    AudioSide::Input => f.audio_in_sample_rate,
                    AudioSide::Output => f.audio_out_sample_rate,
                };
                self.enabled = true;
                self.start(rate, ctx).await;
            }
            FrameEnum::End(_) | FrameEnum::Cancel(_) => {
                if let Err(err) = self.stop().await {
                    ctx.send_upstream(
                        ErrorFrame::non_fatal(format!("{} cleanup failed: {err}", self.name))
                            .into(),
                    );
                }
            }
            FrameEnum::FilterEnable(f) => self.control(FilterControl::Enable(f.enable), ctx).await,
            FrameEnum::FilterUpdateSettings(f) => {
                self.control(FilterControl::Settings(&f.settings), ctx)
                    .await
            }
            FrameEnum::FilterControl(_) => self.control(FilterControl::Other, ctx).await,
            FrameEnum::InputAudioRaw(f) if matches!(self.side, AudioSide::Input) => {
                if !self.filter_audio(&mut f.audio, ctx).await {
                    return;
                }
            }
            FrameEnum::OutputAudioRaw(f) if matches!(self.side, AudioSide::Output) => {
                if !self.filter_audio(&mut f.audio, ctx).await {
                    return;
                }
            }
            FrameEnum::TTSAudioRaw(f) if matches!(self.side, AudioSide::Output) => {
                if !self.filter_audio(&mut f.audio, ctx).await {
                    return;
                }
            }
            _ => {}
        }
        ctx.send(frame, dir);
    }

    async fn cleanup(&mut self) {
        if let Err(err) = self.stop().await {
            tracing::warn!("{} cleanup failed: {err}", self.name);
        }
    }
}
