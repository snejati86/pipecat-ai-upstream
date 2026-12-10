// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! Mel spectrogram computation for Smart Turn preprocessing.
//!
//! Computes log-mel spectrograms matching Whisper/Smart Turn input format:
//! - 80 mel filterbank bins
//! - 400-sample FFT window (25ms at 16kHz)
//! - 160-sample hop length (10ms stride at 16kHz)
//! - Hann window
//! - Log-scaled and normalized

use std::mem;
use std::sync::Arc;

use ndarray::Array2;
use rustfft::num_complex::Complex;
use rustfft::{Fft, FftPlanner};

/// FFT window size (25ms at 16kHz).
const N_FFT: usize = 400;
/// Hop length (10ms stride at 16kHz).
const HOP_LENGTH: usize = 160;
/// Number of mel filterbank bins.
const N_MELS: usize = 80;
/// Expected sample rate.
const SAMPLE_RATE: f64 = 16000.0;
/// Maximum number of frames for Smart Turn (8 seconds at 16kHz).
pub const MAX_FRAMES: usize = 800;

/// Compute a Hann window of the given size.
fn hann_window(size: usize) -> Vec<f64> {
    (0..size)
        .map(|i| {
            let x = std::f64::consts::TAU * i as f64 / size as f64;
            0.5 * (1.0 - x.cos())
        })
        .collect()
}

/// Slaney mel scale, linear below 1 kHz and logarithmic above it.
fn hz_to_mel(hz: f64) -> f64 {
    if hz < 1000.0 {
        hz * 3.0 / 200.0
    } else {
        15.0 + (hz / 1000.0).ln() * 27.0 / 6.4_f64.ln()
    }
}

fn mel_to_hz(mel: f64) -> f64 {
    if mel < 15.0 {
        mel * 200.0 / 3.0
    } else {
        1000.0 * ((mel - 15.0) * 6.4_f64.ln() / 27.0).exp()
    }
}

/// Nonzero FFT-bin weights for each area-normalized triangular mel filter.
fn mel_filterbank() -> Vec<Vec<(usize, f64)>> {
    let mel_max = hz_to_mel(SAMPLE_RATE / 2.0);
    let edges: Vec<_> = (0..N_MELS + 2)
        .map(|i| mel_to_hz(mel_max * i as f64 / (N_MELS + 1) as f64))
        .collect();
    edges
        .windows(3)
        .map(|edges| {
            let (low, center, high) = (edges[0], edges[1], edges[2]);
            (0..=N_FFT / 2)
                .filter_map(|bin| {
                    let hz = bin as f64 * SAMPLE_RATE / N_FFT as f64;
                    let triangle = ((hz - low) / (center - low)).min((high - hz) / (high - center));
                    (triangle > 0.0).then_some((bin, triangle * 2.0 / (high - low)))
                })
                .collect()
        })
        .collect()
}

/// Mel spectrogram computation engine.
///
/// The working buffers are kept between calls, so repeated calls allocate
/// only the returned array.
pub struct MelSpectrogram {
    fft: Arc<dyn Fft<f64>>,
    hann: Vec<f64>,
    filterbank: Vec<Vec<(usize, f64)>>,
    /// A short clip left-padded with silence to the Smart Turn window.
    clip: Vec<f32>,
    /// Normalized samples with reflect padding on both sides.
    padded: Vec<f64>,
    /// One windowed frame, transformed in place.
    spectrum: Vec<Complex<f64>>,
    fft_scratch: Vec<Complex<f64>>,
}

impl MelSpectrogram {
    /// Create a new mel spectrogram engine.
    pub fn new() -> Self {
        let fft = FftPlanner::new().plan_fft_forward(N_FFT);
        Self {
            hann: hann_window(N_FFT),
            filterbank: mel_filterbank(),
            clip: Vec::new(),
            padded: Vec::new(),
            spectrum: vec![Complex::default(); N_FFT],
            fft_scratch: vec![Complex::default(); fft.get_inplace_scratch_len()],
            fft,
        }
    }

    /// Compute log-mel spectrogram from f32 audio samples (16kHz, mono).
    ///
    /// Returns an `[80, num_frames]` array. Use [`Self::compute_padded`] to get
    /// the `[80, 800]` shape required by Smart Turn.
    pub fn compute(&mut self, audio: &[f32]) -> Array2<f32> {
        if audio.is_empty() {
            return Array2::zeros((N_MELS, 0));
        }

        let num_frames = audio.len().saturating_sub(N_FFT) / HOP_LENGTH + 1;
        self.features(audio, num_frames)
    }

    /// Compute the Whisper features used by Pipecat Smart Turn v3.2.
    /// Keep the last eight seconds and left-pad shorter clips with silence.
    pub fn compute_padded(&mut self, audio: &[f32]) -> Array2<f32> {
        const WINDOW_SAMPLES: usize = MAX_FRAMES * HOP_LENGTH;
        if audio.len() >= WINDOW_SAMPLES {
            return self.features(&audio[audio.len() - WINDOW_SAMPLES..], MAX_FRAMES);
        }
        let mut clip = mem::take(&mut self.clip);
        clip.clear();
        clip.resize(WINDOW_SAMPLES - audio.len(), 0.0);
        clip.extend_from_slice(audio);
        let features = self.features(&clip, MAX_FRAMES);
        self.clip = clip;
        features
    }

    fn features(&mut self, audio: &[f32], num_frames: usize) -> Array2<f32> {
        let count = audio.len() as f64;
        let mean = (audio.iter().map(|&x| f64::from(x)).sum::<f64>() / count) as f32;
        let variance = (audio
            .iter()
            .map(|&x| f64::from((x - mean).powi(2)))
            .sum::<f64>()
            / count) as f32;
        let scale = (variance + 1e-7).sqrt();

        // Center each FFT window on a hop boundary. Reflect padding excludes the
        // endpoints, just like NumPy's reflect mode, including for short clips.
        let last = audio.len() - 1;
        let period = 2 * last.max(1);
        self.padded.clear();
        self.padded.extend((0..audio.len() + N_FFT).map(|i| {
            let distance = i.abs_diff(N_FFT / 2) % period;
            let sample = audio[distance.min(period - distance).min(last)];
            f64::from((sample - mean) / scale)
        }));

        let mut power = [0.0; N_FFT / 2 + 1];
        let mut log_mel = Array2::zeros((N_MELS, num_frames));
        let mut peak = f32::NEG_INFINITY;
        for frame in 0..num_frames {
            let start = frame * HOP_LENGTH;
            for ((bin, &weight), &sample) in self
                .spectrum
                .iter_mut()
                .zip(&self.hann)
                .zip(&self.padded[start..])
            {
                *bin = Complex::new(sample * weight, 0.0);
            }
            self.fft
                .process_with_scratch(&mut self.spectrum, &mut self.fft_scratch);
            for (p, bin) in power.iter_mut().zip(&self.spectrum) {
                *p = bin.norm_sqr();
            }
            for (mel, weights) in self.filterbank.iter().enumerate() {
                let energy: f64 = weights.iter().map(|&(i, w)| power[i] * w).sum();
                let value = energy.max(1e-10).log10() as f32;
                peak = peak.max(value);
                log_mel[[mel, frame]] = value;
            }
        }
        log_mel.mapv_inplace(|value| (value.max(peak - 8.0) + 4.0) / 4.0);
        log_mel
    }
}

impl Default for MelSpectrogram {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_hann_window_properties() {
        let w = hann_window(N_FFT);
        assert_eq!(w.len(), N_FFT);
        // Hann window starts and ends near 0
        assert!(w[0].abs() < 1e-6);
        // Middle should be near 1.0
        assert!((w[N_FFT / 2] - 1.0).abs() < 0.01);
    }

    #[test]
    fn test_mel_filterbank_shape() {
        let fb = mel_filterbank();
        assert_eq!(fb.len(), N_MELS);
        assert!(fb.iter().all(|filter| !filter.is_empty()));
    }

    #[test]
    fn test_mel_filterbank_non_negative() {
        let fb = mel_filterbank();
        for filter in &fb {
            for &(bin, val) in filter {
                assert!(bin <= N_FFT / 2);
                assert!(val >= 0.0, "Mel filter values must be non-negative");
            }
        }
    }

    #[test]
    fn test_hz_mel_roundtrip() {
        let hz = 1000.0;
        let mel = hz_to_mel(hz);
        let back = mel_to_hz(mel);
        assert!((hz - back).abs() < 0.1);
    }

    #[test]
    fn test_compute_silence() {
        let mut mel = MelSpectrogram::new();
        let silence = vec![0.0f32; 16000]; // 1 second
        let result = mel.compute(&silence);
        assert_eq!(result.dim().0, N_MELS);
        assert!(result.dim().1 > 0);
    }

    #[test]
    fn test_compute_sine_wave() {
        let mut mel = MelSpectrogram::new();
        // 440Hz sine wave, 1 second
        let audio: Vec<f32> = (0..16000)
            .map(|i| (2.0 * std::f32::consts::PI * 440.0 * i as f32 / 16000.0).sin())
            .collect();
        let result = mel.compute(&audio);
        assert_eq!(result.dim().0, N_MELS);
        assert!(result.dim().1 > 0);
    }

    #[test]
    fn test_compute_padded_dimensions() {
        let mut mel = MelSpectrogram::new();
        // 8 seconds of audio at 16kHz
        let audio = vec![0.0f32; 16000 * 8];
        let result = mel.compute_padded(&audio);
        assert_eq!(result.dim(), (N_MELS, MAX_FRAMES));
    }

    #[test]
    fn test_compute_padded_short_audio() {
        let mut mel = MelSpectrogram::new();
        // Very short audio
        let audio = vec![0.0f32; 1600]; // 100ms
        let result = mel.compute_padded(&audio);
        assert_eq!(result.dim(), (N_MELS, MAX_FRAMES));
        assert!(result.iter().all(|&v| v == -1.5));
    }

    #[test]
    fn smart_turn_matches_pipecat_1_18_whisper_features() {
        let audio: Vec<_> = (0..2400).map(|i| ((i % 41) as f32 - 17.0) / 32.0).collect();
        let mut extractor = MelSpectrogram::new();
        let features = extractor.compute_padded(&audio);
        // Produced with 1.18.0's compute_whisper_log_mel_features on the same
        // waveform left-padded to 128000 samples. Check silence, onset and end.
        for (mel, frame, expected) in [
            (0, 0, 0.856562),
            (15, 400, 0.01649147),
            (6, 784, 1.0127838),
            (0, 785, 1.6298434),
            (9, 785, 1.8847617),
            (14, 786, 0.9369245),
            (24, 795, 0.81478727),
            (49, 794, 1.387512),
            (79, 799, 1.2755911),
        ] {
            let actual = features[[mel, frame]];
            assert!(
                (actual - expected).abs() < 1e-5,
                "mel {mel}, frame {frame}: {actual}"
            );
        }
        let mut extended = vec![1.0; 123];
        extended.resize(123 + 128000 - audio.len(), 0.0);
        extended.extend(audio);
        assert_eq!(extractor.compute_padded(&extended), features);
    }

    #[test]
    fn test_compute_empty_audio() {
        let mut mel = MelSpectrogram::new();
        let result = mel.compute(&[]);
        assert_eq!(result.dim(), (N_MELS, 0));
    }
}
