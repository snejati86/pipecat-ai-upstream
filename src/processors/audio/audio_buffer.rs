// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! Synchronized PCM16 conversation recording for Pipecat pipelines.
//!
//! Place the recorder where it can observe both microphone input and bot output.
//! Each chunk has aligned mono tracks as well as a mixed or interleaved recording.
//!
//! ```
//! use pipecat::prelude::*;
//! use pipecat::processors::audio::audio_buffer::{
//!     AudioBufferEvent, AudioBufferParams, AudioBufferProcessor,
//! };
//!
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() {
//! let (tx, mut events) = tokio::sync::mpsc::unbounded_channel();
//! let recorder = AudioBufferProcessor::new(AudioBufferParams {
//!     auto_start_recording: true,
//!     ..Default::default()
//! }, move |event| { let _ = tx.send(event); }).unwrap();
//! let pipeline = ChannelPipeline::new(vec![Box::new(recorder)]);
//! pipeline.send(StartFrame::default().into()).await;
//! pipeline.send(OutputAudioRawFrame::new(vec![42, 0], 24_000, 1).into()).await;
//! pipeline.send(EndFrame::new().into()).await;
//! while let Some(event) = events.recv().await {
//!     match event {
//!         AudioBufferEvent::AudioData { audio, .. } => assert_eq!(audio, [42, 0]),
//!         AudioBufferEvent::RecordingStopped => break,
//!         _ => {}
//!     }
//! }
//! pipeline.shutdown().await;
//! # }
//! ```

use std::mem;
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use tokio::task::JoinHandle;
use tokio::time::Instant;

use crate::audio::resampler::{ResampleError, SincStreamAudioResampler};
use crate::audio::utils::mix_channels;
use crate::frames::{AudioRawData, ErrorFrame, FrameEnum};
use crate::processors::{FrameDirection, Processor, ProcessorContext};
use crate::utils::id::obj_id;

/// Options for recording user and bot audio.
#[derive(Debug, Clone)]
pub struct AudioBufferParams {
    /// Output sample rate in Hz. Defaults to the rate in the pipeline's start frame.
    pub sample_rate: Option<u32>,
    /// One channel mixes both tracks. Two channels put the user on the left.
    pub num_channels: u32,
    /// Emit a chunk when either mono track reaches this many bytes.
    /// `None` records until stop.
    pub buffer_size: Option<NonZeroUsize>,
    /// Collect runs of speech and emit them when a conversational turn ends.
    pub enable_turn_audio: bool,
    /// Begin recording on the pipeline's start frame.
    pub auto_start_recording: bool,
}

impl Default for AudioBufferParams {
    fn default() -> Self {
        Self {
            sample_rate: None,
            num_channels: 1,
            buffer_size: None,
            enable_turn_audio: false,
            auto_start_recording: false,
        }
    }
}

/// Recording options an [`AudioBufferProcessor`] cannot honour.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum AudioBufferError {
    #[error("num_channels must be one or two, not {0}")]
    UnsupportedChannels(u32),
    #[error("sample_rate must be positive")]
    ZeroSampleRate,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Speaker {
    User,
    Bot,
}

/// All audio payloads contain signed little-endian PCM16.
#[derive(Debug, PartialEq)]
pub enum AudioBufferEvent {
    RecordingStarted,
    /// Mixed mono or interleaved stereo, plus each aligned mono track.
    AudioData {
        audio: Vec<u8>,
        user_audio: Vec<u8>,
        bot_audio: Vec<u8>,
        sample_rate: u32,
        num_channels: u32,
    },
    /// Mono speech runs from one speaker in a turn, with gaps between runs omitted.
    TurnAudio {
        speaker: Speaker,
        turn_number: u64,
        audio: Vec<u8>,
        sample_rate: u32,
    },
    RecordingStopped,
}

type Handler = Arc<dyn Fn(AudioBufferEvent) + Send + Sync>;

#[derive(Default)]
struct Track {
    pcm: Vec<u8>,
    last_write: Option<Instant>,
    speaking: bool,
    resampler: SincStreamAudioResampler,
    rates: Option<(u32, u32)>,
}

impl Track {
    fn append(
        &mut self,
        other: &mut Self,
        frame: &AudioRawData,
        rate: u32,
        now: Instant,
    ) -> Result<Vec<u8>, ResampleError> {
        if frame.num_channels == 0 {
            return Err(ResampleError::NoChannels);
        }
        let mono = mix_channels(&frame.audio, frame.num_channels as usize);
        if mono.is_empty() {
            return Ok(Vec::new());
        }
        let rates = (frame.sample_rate, rate);
        if self.rates != Some(rates) {
            self.resampler = SincStreamAudioResampler::new();
            self.rates = Some(rates);
        }
        let data = self.resampler.resample(&mono, frame.sample_rate, rate)?;
        if data.is_empty() {
            return Ok(data);
        }
        if let Some(last) = self.last_write {
            let incoming = Duration::from_secs_f64(data.len() as f64 / (2.0 * f64::from(rate)));
            let gap = now.duration_since(last).saturating_sub(incoming);
            if gap > Duration::from_millis(200) {
                let silence = (gap.as_secs_f64() * f64::from(rate)) as usize;
                self.pcm.resize(self.pcm.len() + silence * 2, 0);
            }
        }
        self.last_write = Some(now);
        if !other.speaking {
            other.pcm.resize(other.pcm.len().max(self.pcm.len()), 0);
            other.last_write = Some(now);
        }
        self.pcm.extend_from_slice(&data);
        Ok(data)
    }
}

#[derive(Default)]
struct Turn {
    number: u64,
    bot_has_spoken: bool,
    user_audio: Vec<u8>,
    bot_audio: Vec<u8>,
    deadline: Option<Instant>,
}

impl Turn {
    fn take(&mut self) -> Self {
        let next = Self {
            number: self.number + 1,
            ..Default::default()
        };
        mem::replace(self, next)
    }

    fn emit(self, rate: u32, handler: &Handler) {
        for (speaker, audio) in [
            (Speaker::User, self.user_audio),
            (Speaker::Bot, self.bot_audio),
        ] {
            if !audio.is_empty() {
                handler(AudioBufferEvent::TurnAudio {
                    speaker,
                    turn_number: self.number,
                    audio,
                    sample_rate: rate,
                });
            }
        }
    }
}

/// A pass-through processor which records audio visible at its position in the pipeline.
/// Place it after bot output is generated. Event handlers should return promptly.
pub struct AudioBufferProcessor {
    id: u64,
    name: String,
    params: AudioBufferParams,
    rate: u32,
    recording: bool,
    /// Whether this recording has already reported audio it could not record.
    failure_reported: bool,
    user: Track,
    bot: Track,
    user_run: Vec<u8>,
    turn: Arc<Mutex<Turn>>,
    turn_timer: Option<JoinHandle<()>>,
    handler: Handler,
}

crate::impl_processor!(AudioBufferProcessor);

impl AudioBufferProcessor {
    pub fn new(
        params: AudioBufferParams,
        handler: impl Fn(AudioBufferEvent) + Send + Sync + 'static,
    ) -> Result<Self, AudioBufferError> {
        if !matches!(params.num_channels, 1 | 2) {
            return Err(AudioBufferError::UnsupportedChannels(params.num_channels));
        }
        if params.sample_rate == Some(0) {
            return Err(AudioBufferError::ZeroSampleRate);
        }
        Ok(Self {
            id: obj_id(),
            name: "AudioBufferProcessor".into(),
            rate: params.sample_rate.unwrap_or_default(),
            params,
            recording: false,
            failure_reported: false,
            user: Track::default(),
            bot: Track::default(),
            user_run: Vec::new(),
            turn: Arc::default(),
            turn_timer: None,
            handler: Arc::new(handler),
        })
    }

    pub fn is_recording(&self) -> bool {
        self.recording
    }

    pub fn start_recording(&mut self) {
        if self.recording {
            return;
        }
        self.user = Track::default();
        self.bot = Track::default();
        self.user_run.clear();
        self.turn = Arc::new(Mutex::new(Turn {
            number: 1,
            ..Turn::default()
        }));
        self.recording = true;
        self.failure_reported = false;
        (self.handler)(AudioBufferEvent::RecordingStarted);
    }

    pub fn stop_recording(&mut self) {
        if !self.recording {
            return;
        }
        self.flush();
        self.cancel_turn_timer();
        if self.params.enable_turn_audio {
            let finished = {
                let mut turn = self.turn.lock().unwrap();
                if self.user.speaking {
                    turn.user_audio.append(&mut self.user_run);
                }
                turn.take()
            };
            finished.emit(self.rate, &self.handler);
        }
        self.recording = false;
        (self.handler)(AudioBufferEvent::RecordingStopped);
    }

    fn flush(&mut self) {
        let len = self.user.pcm.len().max(self.bot.pcm.len());
        if len == 0 {
            return;
        }
        let mut user_audio = mem::take(&mut self.user.pcm);
        let mut bot_audio = mem::take(&mut self.bot.pcm);
        user_audio.resize(len, 0);
        bot_audio.resize(len, 0);
        let mut audio = Vec::with_capacity(len * self.params.num_channels as usize);
        for (&u, &b) in user_audio
            .as_chunks::<2>()
            .0
            .iter()
            .zip(bot_audio.as_chunks::<2>().0)
        {
            if self.params.num_channels == 2 {
                audio.extend_from_slice(&u);
                audio.extend_from_slice(&b);
            } else {
                let mixed = i16::from_le_bytes(u).saturating_add(i16::from_le_bytes(b));
                audio.extend_from_slice(&mixed.to_le_bytes());
            }
        }
        let now = Some(Instant::now());
        self.user.last_write = now;
        self.bot.last_write = now;
        (self.handler)(AudioBufferEvent::AudioData {
            audio,
            user_audio,
            bot_audio,
            sample_rate: self.rate,
            num_channels: self.params.num_channels,
        });
    }

    fn cancel_turn_timer(&mut self) {
        if let Some(timer) = self.turn_timer.take() {
            self.turn.lock().unwrap().deadline = None;
            timer.abort();
        }
    }

    fn schedule_turn_end(&mut self) {
        self.cancel_turn_timer();
        let deadline = Instant::now() + Duration::from_millis(2500);
        self.turn.lock().unwrap().deadline = Some(deadline);
        let turn = self.turn.clone();
        let rate = self.rate;
        let handler = self.handler.clone();
        self.turn_timer = Some(tokio::spawn(async move {
            tokio::time::sleep_until(deadline).await;
            let finished = {
                let mut turn = turn.lock().unwrap();
                (turn.deadline == Some(deadline)).then(|| turn.take())
            };
            if let Some(turn) = finished {
                turn.emit(rate, &handler);
            }
        }));
    }

    /// Record one frame. Audio that cannot be converted to the recording's
    /// sample rate is left out and reported as the error.
    fn record(&mut self, frame: &FrameEnum) -> Result<(), ResampleError> {
        let turns = self.params.enable_turn_audio;
        match frame {
            FrameEnum::UserStartedSpeaking(_) => {
                if turns {
                    self.cancel_turn_timer();
                    let finished = {
                        let mut turn = self.turn.lock().unwrap();
                        turn.bot_has_spoken.then(|| turn.take())
                    };
                    if let Some(turn) = finished {
                        turn.emit(self.rate, &self.handler);
                    }
                }
                self.user.speaking = true;
            }
            FrameEnum::UserStoppedSpeaking(_) => {
                self.user.speaking = false;
                if turns {
                    self.turn
                        .lock()
                        .unwrap()
                        .user_audio
                        .append(&mut self.user_run);
                }
            }
            FrameEnum::BotStartedSpeaking(_) => {
                self.bot.speaking = true;
                self.bot.resampler.reset();
                if turns {
                    self.cancel_turn_timer();
                    self.turn.lock().unwrap().bot_has_spoken = true;
                }
            }
            FrameEnum::BotStoppedSpeaking(_) => {
                if turns && self.bot.speaking && self.turn.lock().unwrap().bot_has_spoken {
                    self.schedule_turn_end();
                }
                self.bot.speaking = false;
            }
            FrameEnum::UserMuteStopped(_) => self.user.resampler.reset(),
            FrameEnum::InputAudioRaw(f) => {
                let data = self
                    .user
                    .append(&mut self.bot, &f.audio, self.rate, Instant::now())?;
                if turns {
                    self.user_run.extend(data);
                    if !self.user.speaking {
                        let discard = self.user_run.len().saturating_sub(self.rate as usize * 2);
                        self.user_run.drain(..discard);
                    }
                }
            }
            FrameEnum::OutputAudioRaw(f) => self.record_bot(&f.audio)?,
            FrameEnum::TTSAudioRaw(f) => self.record_bot(&f.audio)?,
            _ => {}
        }
        let buffered = self.user.pcm.len().max(self.bot.pcm.len());
        if self
            .params
            .buffer_size
            .is_some_and(|size| buffered >= size.get())
        {
            self.flush();
        }
        Ok(())
    }

    fn record_bot(&mut self, frame: &AudioRawData) -> Result<(), ResampleError> {
        let data = self
            .bot
            .append(&mut self.user, frame, self.rate, Instant::now())?;
        if self.params.enable_turn_audio && self.bot.speaking {
            let mut turn = self.turn.lock().unwrap();
            if turn.bot_has_spoken {
                turn.bot_audio.extend(data);
            }
        }
        Ok(())
    }
}

#[async_trait]
impl Processor for AudioBufferProcessor {
    fn name(&self) -> &str {
        &self.name
    }
    fn id(&self) -> u64 {
        self.id
    }

    async fn process(
        &mut self,
        frame: FrameEnum,
        direction: FrameDirection,
        ctx: &ProcessorContext,
    ) {
        match &frame {
            FrameEnum::Start(start) => {
                self.rate = self
                    .params
                    .sample_rate
                    .unwrap_or(start.audio_out_sample_rate);
                if self.params.auto_start_recording {
                    self.start_recording();
                }
            }
            FrameEnum::AudioBufferStartRecording(_) => self.start_recording(),
            FrameEnum::AudioBufferStopRecording(_) | FrameEnum::End(_) | FrameEnum::Cancel(_) => {
                self.stop_recording()
            }
            frame if self.recording => {
                if let Err(err) = self.record(frame) {
                    // One report per recording; the audio keeps flowing.
                    if !mem::replace(&mut self.failure_reported, true) {
                        ctx.send_upstream(
                            ErrorFrame::non_fatal(format!("{} recording failed: {err}", self.name))
                                .into(),
                        );
                    }
                }
            }
            _ => {}
        }
        ctx.send(frame, direction);
    }

    async fn cleanup(&mut self) {
        self.stop_recording();
    }
}

impl Drop for AudioBufferProcessor {
    fn drop(&mut self) {
        self.cancel_turn_timer();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::frames::*;
    use tokio::sync::mpsc;

    fn pcm(samples: &[i16]) -> Vec<u8> {
        samples
            .iter()
            .flat_map(|sample| sample.to_le_bytes())
            .collect()
    }

    fn recorder(
        params: AudioBufferParams,
    ) -> (
        AudioBufferProcessor,
        mpsc::UnboundedReceiver<AudioBufferEvent>,
    ) {
        let (sender, rx) = mpsc::unbounded_channel();
        let recorder = AudioBufferProcessor::new(params, move |event| {
            sender.send(event).unwrap();
        })
        .unwrap();
        (recorder, rx)
    }

    #[tokio::test]
    async fn queued_controls_start_and_stop_and_preserve_frame_direction() {
        let (mut recorder, mut events) = recorder(AudioBufferParams::default());
        let (down, mut down_rx) = mpsc::unbounded_channel();
        let (up, mut up_rx) = mpsc::unbounded_channel();
        let ctx = ProcessorContext::for_test(down, up);
        let output = || FrameEnum::OutputAudioRaw(OutputAudioRawFrame::new(pcm(&[4, 5]), 8000, 1));
        for frame in [
            FrameEnum::Start(StartFrame::new(8000, 8000, false, false)),
            output(),
            AudioBufferStartRecordingFrame::new().into(),
            AudioBufferStartRecordingFrame::new().into(),
            output(),
            AudioBufferStopRecordingFrame::new().into(),
            output(),
            AudioBufferStopRecordingFrame::new().into(),
        ] {
            recorder
                .process(frame, FrameDirection::Upstream, &ctx)
                .await;
        }
        assert_eq!(
            events.try_recv().unwrap(),
            AudioBufferEvent::RecordingStarted
        );
        assert_eq!(
            events.try_recv().unwrap(),
            AudioBufferEvent::AudioData {
                audio: pcm(&[4, 5]),
                user_audio: pcm(&[0, 0]),
                bot_audio: pcm(&[4, 5]),
                sample_rate: 8000,
                num_channels: 1,
            }
        );
        assert_eq!(
            events.try_recv().unwrap(),
            AudioBufferEvent::RecordingStopped
        );
        assert!(events.try_recv().is_err());
        assert_eq!(up_rx.len(), 8);
        assert!(matches!(up_rx.try_recv().unwrap(), FrameEnum::Start(_)));
        assert!(down_rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn threshold_emits_aligned_tracks_and_end_flushes_stereo_remainder() {
        let (mut recorder, mut events) = recorder(AudioBufferParams {
            num_channels: 2,
            buffer_size: NonZeroUsize::new(6),
            auto_start_recording: true,
            ..Default::default()
        });
        let (tx, _rx) = mpsc::unbounded_channel();
        let ctx = ProcessorContext::for_test(tx.clone(), tx);
        for frame in [
            FrameEnum::Start(StartFrame::new(16000, 16000, false, false)),
            FrameEnum::InputAudioRaw(InputAudioRawFrame::new(pcm(&[3, 7, 8, 12]), 16000, 2)),
            FrameEnum::OutputAudioRaw(OutputAudioRawFrame::new(pcm(&[1, 2, 3]), 16000, 1)),
            FrameEnum::OutputAudioRaw(OutputAudioRawFrame::new(pcm(&[9]), 16000, 1)),
            EndFrame::new().into(),
        ] {
            recorder
                .process(frame, FrameDirection::Downstream, &ctx)
                .await;
        }
        assert_eq!(
            events.try_recv().unwrap(),
            AudioBufferEvent::RecordingStarted
        );
        assert_eq!(
            events.try_recv().unwrap(),
            AudioBufferEvent::AudioData {
                audio: pcm(&[5, 1, 10, 2, 0, 3]),
                user_audio: pcm(&[5, 10, 0]),
                bot_audio: pcm(&[1, 2, 3]),
                num_channels: 2,
                sample_rate: 16000,
            }
        );
        assert_eq!(
            events.try_recv().unwrap(),
            AudioBufferEvent::AudioData {
                audio: pcm(&[0, 9]),
                user_audio: pcm(&[0]),
                bot_audio: pcm(&[9]),
                num_channels: 2,
                sample_rate: 16000,
            }
        );
        assert_eq!(
            events.try_recv().unwrap(),
            AudioBufferEvent::RecordingStopped
        );
    }

    #[tokio::test]
    async fn bot_turn_timeout_fires_without_more_frames_and_mono_mix_clips() {
        let (mut recorder, mut events) = recorder(AudioBufferParams {
            enable_turn_audio: true,
            sample_rate: Some(8000),
            ..Default::default()
        });
        recorder.start_recording();
        for frame in [
            FrameEnum::InputAudioRaw(InputAudioRawFrame::new(pcm(&[30_000]), 8000, 1)),
            BotStartedSpeakingFrame::new().into(),
            FrameEnum::OutputAudioRaw(OutputAudioRawFrame::new(pcm(&[20_000]), 8000, 1)),
            BotStoppedSpeakingFrame::new().into(),
        ] {
            recorder.record(&frame).unwrap();
        }
        assert_eq!(
            events.recv().await.unwrap(),
            AudioBufferEvent::RecordingStarted
        );
        let ended = tokio::time::timeout(Duration::from_secs(5), events.recv())
            .await
            .unwrap();
        assert_eq!(
            ended.unwrap(),
            AudioBufferEvent::TurnAudio {
                speaker: Speaker::Bot,
                turn_number: 1,
                audio: pcm(&[20_000]),
                sample_rate: 8000,
            }
        );
        recorder.stop_recording();
        assert!(
            matches!(events.recv().await.unwrap(), AudioBufferEvent::AudioData { audio, .. } if audio == pcm(&[i16::MAX]))
        );
        assert_eq!(
            events.recv().await.unwrap(),
            AudioBufferEvent::RecordingStopped
        );
    }

    #[test]
    fn wall_clock_gap_inserts_aligned_silence_without_overwriting_other_speaker() {
        let mut user = Track::default();
        let mut bot = Track::default();
        let data = AudioRawData::new(pcm(&[7; 10]), 100, 1);
        let start = Instant::now();
        user.append(&mut bot, &data, 100, start).unwrap();
        bot.speaking = true;
        bot.append(&mut user, &data, 100, start).unwrap();
        user.append(&mut bot, &data, 100, start + Duration::from_millis(600))
            .unwrap();
        assert_eq!(
            user.pcm,
            [pcm(&[7; 10]), pcm(&[0; 50]), pcm(&[7; 10])].concat()
        );
        assert_eq!(bot.pcm, pcm(&[7; 10]));
    }

    #[test]
    fn invalid_options_are_rejected_with_a_reason() {
        let recorder = |params| AudioBufferProcessor::new(params, |_| {}).map(|_| ());
        assert_eq!(
            recorder(AudioBufferParams {
                num_channels: 3,
                ..Default::default()
            }),
            Err(AudioBufferError::UnsupportedChannels(3))
        );
        assert_eq!(
            recorder(AudioBufferParams {
                sample_rate: Some(0),
                ..Default::default()
            }),
            Err(AudioBufferError::ZeroSampleRate)
        );
    }

    #[tokio::test]
    async fn unrecordable_audio_is_reported_once_and_recording_continues() {
        let (mut recorder, mut events) = recorder(AudioBufferParams {
            auto_start_recording: true,
            ..Default::default()
        });
        let (down, down_rx) = mpsc::unbounded_channel();
        let (up, mut up_rx) = mpsc::unbounded_channel();
        let ctx = ProcessorContext::for_test(down, up);
        let input = |rate, channels| {
            FrameEnum::InputAudioRaw(InputAudioRawFrame::new(pcm(&[6, 8]), rate, channels))
        };
        for frame in [
            FrameEnum::Start(StartFrame::new(8000, 8000, false, false)),
            input(0, 1),
            input(8000, 0),
            input(8000, 1),
            EndFrame::new().into(),
        ] {
            recorder
                .process(frame, FrameDirection::Downstream, &ctx)
                .await;
        }

        assert_eq!(down_rx.len(), 5);
        assert!(matches!(up_rx.try_recv().unwrap(), FrameEnum::Error(error) if !error.fatal));
        assert!(up_rx.try_recv().is_err());
        assert_eq!(
            events.try_recv().unwrap(),
            AudioBufferEvent::RecordingStarted
        );
        assert!(matches!(
            events.try_recv().unwrap(),
            AudioBufferEvent::AudioData { user_audio, .. } if user_audio == pcm(&[6, 8])
        ));
    }

    #[tokio::test]
    async fn speech_runs_join_and_barge_in_starts_the_next_numbered_turn() {
        let (mut r, mut events) = recorder(AudioBufferParams {
            enable_turn_audio: true,
            sample_rate: Some(16000),
            ..Default::default()
        });
        r.start_recording();
        let user =
            |sample| FrameEnum::InputAudioRaw(InputAudioRawFrame::new(pcm(&[sample]), 16000, 1));
        let bot =
            |sample| FrameEnum::OutputAudioRaw(OutputAudioRawFrame::new(pcm(&[sample]), 16000, 1));
        for frame in [
            user(2),
            UserStartedSpeakingFrame::new().into(),
            user(4),
            UserStoppedSpeakingFrame::new().into(),
            BotStartedSpeakingFrame::new().into(),
            bot(8),
            BotStoppedSpeakingFrame::new().into(),
            BotStartedSpeakingFrame::new().into(),
            bot(10),
            UserStartedSpeakingFrame::new().into(),
            user(13),
            BotStoppedSpeakingFrame::new().into(),
            UserStoppedSpeakingFrame::new().into(),
        ] {
            r.record(&frame).unwrap();
        }
        let turn = |speaker, turn_number, samples: &[i16]| AudioBufferEvent::TurnAudio {
            speaker,
            turn_number,
            audio: pcm(samples),
            sample_rate: 16000,
        };
        assert_eq!(
            events.try_recv().unwrap(),
            AudioBufferEvent::RecordingStarted
        );
        assert_eq!(events.try_recv().unwrap(), turn(Speaker::User, 1, &[2, 4]));
        assert_eq!(events.try_recv().unwrap(), turn(Speaker::Bot, 1, &[8, 10]));
        r.stop_recording();
        assert!(matches!(
            events.try_recv().unwrap(),
            AudioBufferEvent::AudioData { .. }
        ));
        assert_eq!(events.try_recv().unwrap(), turn(Speaker::User, 2, &[13]));
        assert_eq!(
            events.try_recv().unwrap(),
            AudioBufferEvent::RecordingStopped
        );
    }
}
