// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! Standalone VAD state machine — pure logic, no frame types or processor dependencies.
//!
//! This module provides a reusable voice activity detection state machine that
//! transitions through `Quiet -> Starting -> Speaking -> Stopping -> Quiet`
//! based on audio confidence and volume thresholds. It emits [`VADEvent`]
//! values on completed transitions without depending on any frame types or
//! processor traits.
//!
//! Speech is judged one [`AnalysisWindow`] at a time, and `start_secs` /
//! `stop_secs` are counted in whole windows. Two input modes are supported:
//!
//! - **`process_audio`**: Feeds raw mono PCM16 bytes, computes RMS confidence
//!   and smoothed volume internally for each window.
//! - **`process_confidence`**: Feeds one pre-computed confidence score per
//!   window (e.g. from Silero VAD), bypassing volume checks.

use std::mem;

use crate::audio::utils::{calculate_rms, exp_smoothing};
use crate::audio::vad::{VADParams, VADState};

/// Weight of the newest window in the smoothed volume.
const VOLUME_SMOOTHING_FACTOR: f64 = 0.2;

/// Events emitted by the VAD state machine on state transitions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VADEvent {
    /// Transitioned from Starting -> Speaking.
    SpeechStarted,
    /// Transitioned from Stopping -> Quiet.
    SpeechStopped,
}

/// The span of audio behind each speech decision.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AnalysisWindow {
    sample_rate: u32,
    samples: u32,
}

impl AnalysisWindow {
    /// A window of `samples` samples at `sample_rate` Hz.
    /// `None` if either is zero.
    pub const fn new(sample_rate: u32, samples: u32) -> Option<Self> {
        if sample_rate == 0 || samples == 0 {
            None
        } else {
            Some(Self {
                sample_rate,
                samples,
            })
        }
    }

    /// The 10 ms window of energy-based detection.
    /// `None` for sample rates below 100 Hz.
    pub const fn ten_ms(sample_rate: u32) -> Option<Self> {
        Self::new(sample_rate, sample_rate / 100)
    }

    /// Sample rate in Hz.
    pub const fn sample_rate(self) -> u32 {
        self.sample_rate
    }

    /// Samples per window.
    pub const fn samples(self) -> u32 {
        self.samples
    }

    /// Whole windows in `secs`. Ties round to even, which keeps the counts
    /// equal to pipecat 1.18's for every `secs`.
    fn count_in(self, secs: f64) -> u32 {
        let window_secs = f64::from(self.samples) / f64::from(self.sample_rate);
        (secs / window_secs).round_ties_even() as u32
    }
}

/// Standalone VAD state machine.
///
/// Accumulates audio data (or accepts pre-computed confidence scores) and
/// drives a four-state machine to detect speech start/stop events. This struct
/// is intentionally free of any frame types or async processor traits so it can
/// be embedded in any context.
///
/// ```
/// use pipecat::audio::vad::state_machine::{AnalysisWindow, VADEvent, VADStateMachine};
/// use pipecat::audio::vad::VADParams;
///
/// // One confidence score per 32 ms window: 0.2 s of speech is 6 windows.
/// let window = AnalysisWindow::new(16_000, 512).unwrap();
/// let mut vad = VADStateMachine::new(VADParams::default(), window);
/// let events: Vec<_> = (0..6).filter_map(|_| vad.process_confidence(0.9)).collect();
/// assert_eq!(events, [VADEvent::SpeechStarted]);
/// ```
pub struct VADStateMachine {
    params: VADParams,
    window: AnalysisWindow,
    state: VADState,
    /// Consecutive windows required to confirm speech start.
    start_windows: u32,
    /// Consecutive windows required to confirm speech stop.
    stop_windows: u32,
    /// Consecutive windows observed in the Starting state.
    starting_count: u32,
    /// Consecutive windows observed in the Stopping state.
    stopping_count: u32,
    /// PCM16 bytes that do not fill a window yet.
    buffer: Vec<u8>,
    prev_volume: f64,
}

impl VADStateMachine {
    /// Create a state machine in [`VADState::Quiet`] that judges speech one
    /// `window` at a time.
    pub fn new(params: VADParams, window: AnalysisWindow) -> Self {
        Self {
            start_windows: window.count_in(params.start_secs),
            stop_windows: window.count_in(params.stop_secs),
            params,
            window,
            state: VADState::Quiet,
            starting_count: 0,
            stopping_count: 0,
            buffer: Vec::new(),
            prev_volume: 0.0,
        }
    }

    /// Update the VAD parameters and reset the state machine.
    ///
    /// Recalculates the start/stop window counts for the new params and
    /// resets the state to [`VADState::Quiet`], clearing all counters and the
    /// internal buffer. The analysis window is unchanged.
    pub fn update_params(&mut self, params: VADParams) {
        self.start_windows = self.window.count_in(params.start_secs);
        self.stop_windows = self.window.count_in(params.stop_secs);
        self.params = params;
        self.reset();
    }

    /// Return the current VAD state.
    pub fn state(&self) -> VADState {
        self.state
    }

    /// Return a reference to the current VAD parameters.
    pub fn params(&self) -> &VADParams {
        &self.params
    }

    /// Return the analysis window.
    pub fn window(&self) -> AnalysisWindow {
        self.window
    }

    /// Feed raw mono PCM16 audio bytes and run the state machine.
    ///
    /// Audio is accumulated in an internal buffer. For each complete analysis
    /// window the RMS confidence and exponentially smoothed volume are
    /// computed and the state machine is advanced. Returns the transitions
    /// completed by this audio, in order; usually none.
    pub fn process_audio(&mut self, audio: &[u8]) -> Vec<VADEvent> {
        let window_bytes = self.window.samples as usize * 2;
        let mut buffer = mem::take(&mut self.buffer);
        buffer.extend_from_slice(audio);

        let mut events = Vec::new();
        let mut windows = buffer.chunks_exact(window_bytes);
        for window in &mut windows {
            let confidence = calculate_rms(window);
            let volume = exp_smoothing(confidence, self.prev_volume, VOLUME_SMOOTHING_FACTOR);
            self.prev_volume = volume;
            let speaking = confidence >= self.params.confidence && volume >= self.params.min_volume;
            events.extend(self.advance(speaking));
        }
        let analyzed = buffer.len() - windows.remainder().len();
        buffer.drain(..analyzed);
        self.buffer = buffer;
        events
    }

    /// Feed the confidence of one analysis window and run the state machine.
    ///
    /// This is intended for neural-network VAD backends (e.g. Silero) that
    /// produce their own confidence score in `[0.0, 1.0]`. The volume /
    /// `min_volume` check is **not** applied — only the confidence threshold
    /// from [`VADParams::confidence`] is used.
    pub fn process_confidence(&mut self, confidence: f64) -> Option<VADEvent> {
        self.advance(confidence >= self.params.confidence)
    }

    /// Reset the state machine to [`VADState::Quiet`], clearing all counters
    /// and the internal audio buffer.
    pub fn reset(&mut self) {
        self.state = VADState::Quiet;
        self.starting_count = 0;
        self.stopping_count = 0;
        self.buffer.clear();
        self.prev_volume = 0.0;
    }

    /// Advance the state machine by one analysis window.
    fn advance(&mut self, speaking: bool) -> Option<VADEvent> {
        match (self.state, speaking) {
            (VADState::Quiet, true) => {
                self.state = VADState::Starting;
                self.starting_count = 1;
            }
            (VADState::Starting, true) => self.starting_count += 1,
            (VADState::Stopping, true) => {
                self.state = VADState::Speaking;
                self.stopping_count = 0;
            }
            (VADState::Starting, false) => {
                self.state = VADState::Quiet;
                self.starting_count = 0;
            }
            (VADState::Speaking, false) => {
                self.state = VADState::Stopping;
                self.stopping_count = 1;
            }
            (VADState::Stopping, false) => self.stopping_count += 1,
            (VADState::Speaking, true) | (VADState::Quiet, false) => {}
        }

        if self.state == VADState::Starting && self.starting_count >= self.start_windows {
            self.state = VADState::Speaking;
            self.starting_count = 0;
            Some(VADEvent::SpeechStarted)
        } else if self.state == VADState::Stopping && self.stopping_count >= self.stop_windows {
            self.state = VADState::Quiet;
            self.stopping_count = 0;
            Some(VADEvent::SpeechStopped)
        } else {
            None
        }
    }
}

impl std::fmt::Debug for VADStateMachine {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("VADStateMachine")
            .field("state", &self.state)
            .field("params", &self.params)
            .field("window", &self.window)
            .field("start_windows", &self.start_windows)
            .field("stop_windows", &self.stop_windows)
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Silero's window: 512 samples (32 ms) at 16 kHz.
    const SILERO_WINDOW: AnalysisWindow = AnalysisWindow::new(16000, 512).unwrap();

    /// Helper: create PCM16 bytes from a slice of i16 samples.
    fn samples_to_bytes(samples: &[i16]) -> Vec<u8> {
        samples.iter().flat_map(|s| s.to_le_bytes()).collect()
    }

    fn energy_vad(params: VADParams) -> VADStateMachine {
        VADStateMachine::new(params, AnalysisWindow::ten_ms(16000).unwrap())
    }

    /// Windows at `confidence` fed until `event` is emitted.
    fn windows_until(sm: &mut VADStateMachine, confidence: f64, event: VADEvent) -> u32 {
        (1..=1000)
            .find(|_| sm.process_confidence(confidence) == Some(event))
            .expect("the event is emitted")
    }

    #[test]
    fn test_new_defaults() {
        let sm = energy_vad(VADParams::default());
        assert_eq!(sm.state(), VADState::Quiet);
    }

    #[test]
    fn analysis_window_rejects_empty_windows() {
        assert_eq!(AnalysisWindow::new(0, 512), None);
        assert_eq!(AnalysisWindow::new(16000, 0), None);
        assert_eq!(AnalysisWindow::ten_ms(99), None);
        assert_eq!(AnalysisWindow::ten_ms(0), None);
    }

    #[test]
    fn test_ten_ms_window() {
        let sm = energy_vad(VADParams::default());
        // 16000 / 100 = 160 samples per 10 ms window.
        assert_eq!(sm.window().samples(), 160);
        assert_eq!(sm.window().sample_rate(), 16000);
        // 0.2 s and 0.8 s in 10 ms windows.
        assert_eq!(sm.start_windows, 20);
        assert_eq!(sm.stop_windows, 80);
    }

    #[test]
    fn window_counts_round_ties_to_even() {
        let half_second = AnalysisWindow::new(16000, 8000).unwrap();
        let sm = VADStateMachine::new(
            VADParams {
                start_secs: 0.25, // 0.5 windows
                stop_secs: 1.25,  // 2.5 windows
                ..VADParams::default()
            },
            half_second,
        );
        assert_eq!((sm.start_windows, sm.stop_windows), (0, 2));
    }

    #[test]
    fn test_silence_stays_quiet() {
        let mut sm = energy_vad(VADParams {
            confidence: 0.5,
            start_secs: 0.1,
            stop_secs: 0.1,
            min_volume: 0.3,
        });

        // Feed 20 ms of silence (320 samples = 640 bytes = two 10 ms windows).
        let silence = samples_to_bytes(&vec![0i16; 320]);
        let events = sm.process_audio(&silence);

        assert_eq!(sm.state(), VADState::Quiet);
        assert!(events.is_empty());
    }

    #[test]
    fn test_loud_audio_triggers_speaking() {
        let mut sm = energy_vad(VADParams {
            confidence: 0.01,
            start_secs: 0.01,
            stop_secs: 0.01,
            min_volume: 0.01,
        });

        // Feed 200 ms of loud audio (3200 samples).
        let loud = samples_to_bytes(&vec![i16::MAX / 2; 3200]);
        let events = sm.process_audio(&loud);

        assert_eq!(sm.state(), VADState::Speaking);
        assert_eq!(events, [VADEvent::SpeechStarted]);
    }

    #[test]
    fn test_speech_to_quiet_transition() {
        let mut sm = energy_vad(VADParams {
            confidence: 0.01,
            start_secs: 0.01,
            stop_secs: 0.01,
            min_volume: 0.01,
        });

        // Start speaking with loud audio.
        let loud = samples_to_bytes(&vec![i16::MAX / 2; 3200]);
        let events = sm.process_audio(&loud);
        assert_eq!(events, [VADEvent::SpeechStarted]);
        assert_eq!(sm.state(), VADState::Speaking);

        // Now feed silence to transition to Quiet.
        let silence = samples_to_bytes(&vec![0i16; 3200]);
        let events = sm.process_audio(&silence);
        assert_eq!(events, [VADEvent::SpeechStopped]);
        assert_eq!(sm.state(), VADState::Quiet);
    }

    #[test]
    fn one_chunk_spanning_a_whole_utterance_yields_start_then_stop() {
        let mut sm = energy_vad(VADParams {
            confidence: 0.01,
            start_secs: 0.02,
            stop_secs: 0.02,
            min_volume: 0.0,
        });

        // Five loud 10 ms windows followed by five silent ones, in one call.
        let mut chunk = samples_to_bytes(&vec![i16::MAX / 2; 160 * 5]);
        chunk.extend(samples_to_bytes(&vec![0; 160 * 5]));
        let events = sm.process_audio(&chunk);

        assert_eq!(events, [VADEvent::SpeechStarted, VADEvent::SpeechStopped]);
        assert_eq!(sm.state(), VADState::Quiet);
    }

    #[test]
    fn audio_is_windowed_identically_however_it_is_split() {
        let params = VADParams {
            confidence: 0.3,
            start_secs: 0.03,
            stop_secs: 0.05,
            min_volume: 0.2,
        };
        let mut audio = samples_to_bytes(&vec![0; 400]);
        audio.extend(samples_to_bytes(&vec![i16::MAX / 2; 1000]));
        audio.extend(samples_to_bytes(&vec![0; 1500]));
        audio.extend(samples_to_bytes(&vec![i16::MAX; 700]));
        audio.extend(samples_to_bytes(&vec![0; 1100]));

        let mut whole = energy_vad(params.clone());
        let expected = whole.process_audio(&audio);
        assert_eq!(
            expected,
            [
                VADEvent::SpeechStarted,
                VADEvent::SpeechStopped,
                VADEvent::SpeechStarted,
                VADEvent::SpeechStopped
            ]
        );

        // Odd-sized pieces straddle sample and window boundaries.
        for piece_len in [1, 7, 319, 321, 1001] {
            let mut pieces = energy_vad(params.clone());
            let events: Vec<_> = audio
                .chunks(piece_len)
                .flat_map(|piece| pieces.process_audio(piece))
                .collect();
            assert_eq!(events, expected, "pieces of {piece_len} bytes");
            assert_eq!(pieces.buffer, whole.buffer);
        }
    }

    #[test]
    fn test_process_confidence_high() {
        let mut sm = energy_vad(VADParams {
            confidence: 0.5,
            start_secs: 0.02, // 2 windows at 10 ms each
            stop_secs: 0.02,
            min_volume: 0.3, // irrelevant for process_confidence
        });

        // The second consecutive high-confidence window confirms the start.
        assert_eq!(windows_until(&mut sm, 0.9, VADEvent::SpeechStarted), 2);
        assert_eq!(sm.state(), VADState::Speaking);
    }

    #[test]
    fn test_process_confidence_low_stays_quiet() {
        let mut sm = energy_vad(VADParams {
            confidence: 0.5,
            start_secs: 0.1,
            stop_secs: 0.1,
            min_volume: 0.3,
        });

        // Feed low confidence -- should stay Quiet.
        for _ in 0..50 {
            assert_eq!(sm.process_confidence(0.1), None);
        }
        assert_eq!(sm.state(), VADState::Quiet);
    }

    #[test]
    fn silero_window_times_start_and_stop_in_32_ms_steps() {
        let mut sm = VADStateMachine::new(VADParams::default(), SILERO_WINDOW);
        // 0.2 s / 32 ms = 6.25 and 0.8 s / 32 ms = 25.
        assert_eq!(windows_until(&mut sm, 0.9, VADEvent::SpeechStarted), 6);
        assert_eq!(windows_until(&mut sm, 0.0, VADEvent::SpeechStopped), 25);
    }

    #[test]
    fn params_update_keeps_the_analysis_window() {
        let mut sm = VADStateMachine::new(VADParams::default(), SILERO_WINDOW);

        // Same durations: the counts must still be in 32 ms windows.
        sm.update_params(VADParams::default());
        assert_eq!(sm.window(), SILERO_WINDOW);
        assert_eq!(windows_until(&mut sm, 0.9, VADEvent::SpeechStarted), 6);
        assert_eq!(windows_until(&mut sm, 0.0, VADEvent::SpeechStopped), 25);

        // New durations: 0.32 s is 10 windows and 0.48 s is 15.
        sm.update_params(VADParams {
            start_secs: 0.32,
            stop_secs: 0.48,
            ..VADParams::default()
        });
        assert_eq!(windows_until(&mut sm, 0.9, VADEvent::SpeechStarted), 10);
        assert_eq!(windows_until(&mut sm, 0.0, VADEvent::SpeechStopped), 15);
    }

    #[test]
    fn test_reset() {
        let mut sm = energy_vad(VADParams {
            confidence: 0.01,
            start_secs: 0.01,
            stop_secs: 0.01,
            min_volume: 0.01,
        });

        // Get into Speaking state, with a partial window left over.
        let loud = samples_to_bytes(&vec![i16::MAX / 2; 3250]);
        sm.process_audio(&loud);
        assert_eq!(sm.state(), VADState::Speaking);
        assert_eq!(sm.buffer.len(), 100);

        // Reset.
        sm.reset();
        assert_eq!(sm.state(), VADState::Quiet);
        assert_eq!(sm.starting_count, 0);
        assert_eq!(sm.stopping_count, 0);
        assert!(sm.buffer.is_empty());
        assert!((sm.prev_volume - 0.0).abs() < f64::EPSILON);
    }

    #[test]
    fn test_update_params() {
        let mut sm = energy_vad(VADParams {
            confidence: 0.01,
            start_secs: 0.01,
            stop_secs: 0.01,
            min_volume: 0.01,
        });

        // Get into Speaking state.
        let loud = samples_to_bytes(&vec![i16::MAX / 2; 3200]);
        sm.process_audio(&loud);
        assert_eq!(sm.state(), VADState::Speaking);

        // Update params -- should reset state.
        sm.update_params(VADParams {
            confidence: 0.9,
            start_secs: 0.5,
            stop_secs: 0.5,
            min_volume: 0.8,
        });
        assert_eq!(sm.state(), VADState::Quiet);
        assert!((sm.params().confidence - 0.9).abs() < f64::EPSILON);
        assert!((sm.params().start_secs - 0.5).abs() < f64::EPSILON);
        assert!((sm.params().stop_secs - 0.5).abs() < f64::EPSILON);
        assert!((sm.params().min_volume - 0.8).abs() < f64::EPSILON);
        assert!(sm.buffer.is_empty());
        assert_eq!((sm.start_windows, sm.stop_windows), (50, 50));
    }
}
