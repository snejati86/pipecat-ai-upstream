// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! Sample-rate conversion.
//!
//! The crate has three converters. They implement different algorithms for
//! different jobs and are not interchangeable:
//!
//! - [`SincAudioResampler`] and [`SincStreamAudioResampler`] convert mono
//!   PCM16 between any two rates and reproduce Pipecat 1.18's resampler
//!   sample for sample. Use them for audio that is played, recorded or sent
//!   to a peer.
//! - [`AudioResampler`] converts `f32` samples to the fixed
//!   [`TARGET_SAMPLE_RATE`] with rubato. It only feeds the speech models
//!   (Silero VAD, Smart Turn), normally through [`ModelInput`], which also
//!   decodes and downmixes the PCM16 frames.
//! - [`resample_linear`](crate::audio::codec::resample_linear) interpolates
//!   linearly for the telephony codecs, where cost matters more than quality.
//!
//! All of them report failures as [`ResampleError`].

mod sinc;
pub use sinc::{SincAudioResampler, SincStreamAudioResampler};

use std::ops::RangeInclusive;
use std::sync::{Mutex, PoisonError};

use rubato::{
    Resampler, SincFixedIn, SincInterpolationParameters, SincInterpolationType, WindowFunction,
};

use crate::audio::utils::mono_samples;

/// Sample rate expected by the speech models (Silero VAD, Smart Turn).
pub const TARGET_SAMPLE_RATE: u32 = 16_000;

/// Input rates [`AudioResampler`] accepts, in Hz.
pub const SUPPORTED_INPUT_RATES: RangeInclusive<u32> = 1_000..=384_000;

/// Invalid PCM input or a sample rate pair that cannot be converted.
#[derive(Debug, thiserror::Error)]
pub enum ResampleError {
    #[error("sample rates must be positive")]
    InvalidRate,
    #[error("sample rate {0} Hz is outside the supported range")]
    UnsupportedRate(u32),
    #[error("audio must have at least one channel")]
    NoChannels,
    #[error("mono PCM16 data must contain whole samples")]
    IncompleteSample,
    #[error("the sample rate ratio requires too large a filter")]
    FilterTooLarge,
    #[error("a streaming resampler cannot change its sample rate pair")]
    RateChanged,
    #[error("resampler construction failed: {0}")]
    Construction(#[from] rubato::ResamplerConstructionError),
    #[error("resampling failed: {0}")]
    Processing(#[from] rubato::ResampleError),
}

/// Streaming `f32` mono resampler to [`TARGET_SAMPLE_RATE`].
///
/// Input is consumed in 10 ms chunks; samples that do not fill a chunk wait
/// for the next call.
///
/// rubato's `SincFixedIn` is `Send` but not `Sync`. The `Mutex` makes this
/// type `Sync`, as processors require, and is only ever reached through
/// `&mut self`, so it is never locked.
pub struct AudioResampler {
    inner: Mutex<SincFixedIn<f32>>,
    /// Input samples waiting for a full chunk.
    pending: Vec<f32>,
    /// Output of one converted chunk.
    converted: Vec<f32>,
    input_rate: u32,
}

impl AudioResampler {
    /// Create a resampler from `input_rate` Hz to [`TARGET_SAMPLE_RATE`] Hz.
    ///
    /// # Errors
    /// [`ResampleError::InvalidRate`] for a zero rate and
    /// [`ResampleError::UnsupportedRate`] for one outside
    /// [`SUPPORTED_INPUT_RATES`].
    pub fn new(input_rate: u32) -> Result<Self, ResampleError> {
        if input_rate == 0 {
            return Err(ResampleError::InvalidRate);
        }
        if !SUPPORTED_INPUT_RATES.contains(&input_rate) {
            return Err(ResampleError::UnsupportedRate(input_rate));
        }

        let ratio = f64::from(TARGET_SAMPLE_RATE) / f64::from(input_rate);
        let params = SincInterpolationParameters {
            sinc_len: 256,
            f_cutoff: 0.95,
            interpolation: SincInterpolationType::Linear,
            oversampling_factor: 256,
            window: WindowFunction::BlackmanHarris2,
        };
        // 10 ms of input. The supported range keeps this above zero.
        let chunk_size = input_rate as usize / 100;
        let resampler = SincFixedIn::new(ratio, 2.0, params, chunk_size, 1)?;

        Ok(Self {
            converted: vec![0.0; resampler.output_frames_max()],
            inner: Mutex::new(resampler),
            pending: Vec::new(),
            input_rate,
        })
    }

    /// Check if resampling is needed for the given input rate.
    pub fn needs_resampling(input_rate: u32) -> bool {
        input_rate != TARGET_SAMPLE_RATE && input_rate > 0
    }

    /// Resample `samples` and return the converted audio.
    pub fn resample(&mut self, samples: &[f32]) -> Result<Vec<f32>, ResampleError> {
        let mut output = Vec::new();
        self.resample_into(samples, &mut output)?;
        Ok(output)
    }

    /// Resample `samples`, appending the converted audio to `output`.
    ///
    /// A chunk that fails to convert is dropped; chunks converted before it
    /// are already in `output`.
    pub fn resample_into(
        &mut self,
        samples: &[f32],
        output: &mut impl Extend<f32>,
    ) -> Result<(), ResampleError> {
        let resampler = self.inner.get_mut().unwrap_or_else(PoisonError::into_inner);
        self.pending.extend_from_slice(samples);

        let chunk_len = resampler.input_frames_next();
        let mut consumed = 0;
        let mut result = Ok(());
        for chunk in self.pending.chunks_exact(chunk_len) {
            consumed += chunk_len;
            match resampler.process_into_buffer(&[chunk], &mut [&mut self.converted[..]], None) {
                Ok((_, written)) => output.extend(self.converted[..written].iter().copied()),
                Err(err) => {
                    result = Err(err.into());
                    break;
                }
            }
        }
        self.pending.drain(..consumed);
        result
    }

    /// The input sample rate this resampler was configured for.
    pub fn input_rate(&self) -> u32 {
        self.input_rate
    }
}

/// Turns PCM16 audio frames into the mono `f32` stream at
/// [`TARGET_SAMPLE_RATE`] that the speech models consume.
///
/// Interleaved channels are averaged, samples are scaled to `[-1.0, 1.0)`
/// and other sample rates are resampled. A change of input rate starts a
/// new resampler.
#[derive(Default)]
pub struct ModelInput {
    resampler: Option<AudioResampler>,
    /// Decoded samples of the frame being resampled.
    decoded: Vec<f32>,
}

impl ModelInput {
    pub fn new() -> Self {
        Self::default()
    }

    /// Convert one frame of interleaved PCM16 little-endian audio and append
    /// the result to `output`. A trailing partial sample frame is ignored.
    ///
    /// # Errors
    /// Fails without touching `output` when the frame has no channels or a
    /// sample rate that cannot be converted.
    pub fn push(
        &mut self,
        pcm: &[u8],
        sample_rate: u32,
        num_channels: u32,
        output: &mut impl Extend<f32>,
    ) -> Result<(), ResampleError> {
        if num_channels == 0 {
            return Err(ResampleError::NoChannels);
        }
        if sample_rate == 0 {
            return Err(ResampleError::InvalidRate);
        }
        let samples =
            mono_samples(pcm, num_channels as usize).map(|sample| f32::from(sample) / 32768.0);

        if !AudioResampler::needs_resampling(sample_rate) {
            self.resampler = None;
            output.extend(samples);
            return Ok(());
        }

        let resampler = match &mut self.resampler {
            Some(resampler) if resampler.input_rate() == sample_rate => resampler,
            stale => stale.insert(AudioResampler::new(sample_rate)?),
        };
        self.decoded.clear();
        self.decoded.extend(samples);
        resampler.resample_into(&self.decoded, output)
    }

    /// Forget input buffered for the resampler, as between unrelated streams.
    pub fn reset(&mut self) {
        self.resampler = None;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pcm(samples: &[i16]) -> Vec<u8> {
        samples.iter().flat_map(|s| s.to_le_bytes()).collect()
    }

    fn convert(pcm: &[u8], rate: u32, channels: u32) -> Result<Vec<f32>, ResampleError> {
        let mut output = Vec::new();
        ModelInput::new().push(pcm, rate, channels, &mut output)?;
        Ok(output)
    }

    fn sine(len: usize, rate: f32) -> Vec<f32> {
        (0..len)
            .map(|i| (std::f32::consts::TAU * 440.0 * i as f32 / rate).sin())
            .collect()
    }

    #[test]
    fn test_pcm16_to_f32_basic() {
        // Silence (0x0000)
        let result = convert(&[0u8, 0, 0, 0], TARGET_SAMPLE_RATE, 1).unwrap();
        assert_eq!(result, [0.0, 0.0]);
    }

    #[test]
    fn test_pcm16_to_f32_max_positive() {
        // Max positive: 0x7FFF = 32767
        let result = convert(&[0xFF, 0x7F], TARGET_SAMPLE_RATE, 1).unwrap();
        assert!((result[0] - (32767.0 / 32768.0)).abs() < 1e-5);
        assert_eq!(
            convert(&pcm(&[i16::MIN]), TARGET_SAMPLE_RATE, 1).unwrap(),
            [-1.0]
        );
    }

    #[test]
    fn test_pcm16_to_f32_odd_bytes() {
        // Odd byte count — last byte ignored
        let result = convert(&[0u8, 0, 0], TARGET_SAMPLE_RATE, 1).unwrap();
        assert_eq!(result.len(), 1);
    }

    #[test]
    fn model_input_averages_interleaved_channels() {
        let stereo = pcm(&[16384, 0, -8192, -8192, 100]);
        assert_eq!(
            convert(&stereo, TARGET_SAMPLE_RATE, 2).unwrap(),
            [0.25, -0.25]
        );
    }

    #[test]
    fn model_input_resamples_stereo_at_the_frame_rate() {
        // One second of 8 kHz stereo is one second of audio, not two.
        let stereo: Vec<u8> = sine(8000, 8000.0)
            .iter()
            .flat_map(|&s| [(s * 16000.0) as i16; 2])
            .flat_map(i16::to_le_bytes)
            .collect();
        let output = convert(&stereo, 8000, 2).unwrap();
        assert!(
            (14000..18000).contains(&output.len()),
            "expected ~16000 samples, got {}",
            output.len()
        );
    }

    #[test]
    fn model_input_rejects_unusable_frames_without_output() {
        let audio = pcm(&[1; 320]);
        let mut input = ModelInput::new();
        let mut output = Vec::new();
        assert!(matches!(
            input.push(&audio, 0, 1, &mut output),
            Err(ResampleError::InvalidRate)
        ));
        assert!(matches!(
            input.push(&audio, 16000, 0, &mut output),
            Err(ResampleError::NoChannels)
        ));
        for rate in [1, 99, 999, 384_001, u32::MAX] {
            assert!(matches!(
                input.push(&audio, rate, 1, &mut output),
                Err(ResampleError::UnsupportedRate(r)) if r == rate
            ));
        }
        assert!(output.is_empty());
        // The converter still works for the next valid frame.
        input.push(&audio, 16000, 1, &mut output).unwrap();
        assert_eq!(output.len(), 320);
    }

    #[test]
    fn model_input_follows_a_change_of_sample_rate() {
        let mut input = ModelInput::new();
        let mut output = Vec::new();
        input.push(&pcm(&[0; 800]), 8000, 1, &mut output).unwrap();
        let from_8k = output.len();
        assert!(from_8k > 0);
        input.push(&pcm(&[0; 4800]), 48000, 1, &mut output).unwrap();
        // 100 ms at 48 kHz is 1600 samples at 16 kHz, less the filter delay.
        let from_48k = output.len() - from_8k;
        assert!((1200..=1700).contains(&from_48k), "{from_48k}");
    }

    #[test]
    fn test_needs_resampling() {
        assert!(AudioResampler::needs_resampling(8000));
        assert!(AudioResampler::needs_resampling(48000));
        assert!(!AudioResampler::needs_resampling(16000));
        assert!(!AudioResampler::needs_resampling(0));
    }

    #[test]
    fn resampler_rejects_zero_and_absurd_rates() {
        assert!(matches!(
            AudioResampler::new(0),
            Err(ResampleError::InvalidRate)
        ));
        assert!(matches!(
            AudioResampler::new(50),
            Err(ResampleError::UnsupportedRate(50))
        ));
        assert!(matches!(
            AudioResampler::new(u32::MAX),
            Err(ResampleError::UnsupportedRate(u32::MAX))
        ));
        assert_eq!(AudioResampler::new(8000).unwrap().input_rate(), 8000);
    }

    #[test]
    fn test_resampler_8k_to_16k() {
        let mut resampler = AudioResampler::new(8000).unwrap();
        // Generate 8000 samples of 8 kHz sine wave (1 second)
        let output = resampler.resample(&sine(8000, 8000.0)).unwrap();
        // Output should be approximately 16000 samples (2x upsampling)
        // Allow ±10% tolerance due to windowing/buffering
        assert!(
            output.len() > 14000 && output.len() < 18000,
            "expected ~16000 samples, got {}",
            output.len()
        );
    }

    #[test]
    fn test_resampler_incremental() {
        let mut resampler = AudioResampler::new(8000).unwrap();
        let mut total_output = 0;
        // Feed in small chunks (160 samples = 20ms at 8kHz)
        for _ in 0..50 {
            let chunk: Vec<f32> = vec![0.0; 160];
            let out = resampler.resample(&chunk).unwrap();
            total_output += out.len();
        }
        // 50 * 160 = 8000 input samples -> ~16000 output samples
        assert!(
            total_output > 14000 && total_output < 18000,
            "expected ~16000 samples, got {total_output}"
        );
    }

    /// Chunking the input differently must not change a single sample, and
    /// the stream must equal rubato fed one 10 ms chunk at a time.
    #[test]
    fn resampler_output_is_independent_of_input_chunking() {
        let input = sine(24_000 + 77, 24_000.0);

        let params = SincInterpolationParameters {
            sinc_len: 256,
            f_cutoff: 0.95,
            interpolation: SincInterpolationType::Linear,
            oversampling_factor: 256,
            window: WindowFunction::BlackmanHarris2,
        };
        let mut reference = SincFixedIn::<f32>::new(16_000.0 / 24_000.0, 2.0, params, 240, 1)
            .expect("valid parameters");
        let expected: Vec<f32> = input
            .chunks_exact(240)
            .flat_map(|chunk| reference.process(&[chunk], None).unwrap().remove(0))
            .collect();

        let mut whole = AudioResampler::new(24_000).unwrap();
        assert_eq!(whole.resample(&input).unwrap(), expected);

        let mut pieces = AudioResampler::new(24_000).unwrap();
        let mut output = Vec::new();
        for piece in input.chunks(173) {
            pieces.resample_into(piece, &mut output).unwrap();
        }
        assert_eq!(output, expected);
        assert_eq!(pieces.pending.len(), 77);
    }
}
