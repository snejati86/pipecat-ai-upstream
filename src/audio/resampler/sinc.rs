// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! PCM16 mono resampling compatible with Pipecat 1.18 and pipecat-resampler 0.2.

use std::f64::consts::PI;
use std::fmt;

/// Invalid PCM input or a sample rate pair that cannot be converted.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ResampleError {
    InvalidRate,
    IncompleteSample,
    FilterTooLarge,
    RateChanged,
}

impl fmt::Display for ResampleError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::InvalidRate => "sample rates must be positive",
            Self::IncompleteSample => "mono PCM16 data must contain whole samples",
            Self::FilterTooLarge => "the sample rate ratio requires too large a filter",
            Self::RateChanged => "a streaming resampler cannot change its sample rate pair",
        })
    }
}
impl std::error::Error for ResampleError {}

fn validate(audio: &[u8], input_rate: u32, output_rate: u32) -> Result<(), ResampleError> {
    if input_rate == 0 || output_rate == 0 {
        Err(ResampleError::InvalidRate)
    } else if input_rate != output_rate && !audio.len().is_multiple_of(2) {
        Err(ResampleError::IncompleteSample)
    } else {
        Ok(())
    }
}

fn gcd(mut a: u32, mut b: u32) -> u32 {
    while b != 0 {
        (a, b) = (b, a % b);
    }
    a
}

fn bessel_i0(x: f64) -> f64 {
    let mut sum = 1.0;
    let mut term = 1.0;
    for k in 1..500 {
        term *= (x * x / 4.0) / f64::from(k * k);
        sum += term;
        if term < sum * 1e-17 {
            break;
        }
    }
    sum
}

struct Filter {
    rates: (u32, u32),
    up: usize,
    down: usize,
    width: usize,
    center: usize,
    phases: Vec<f32>,
}

impl Filter {
    fn new(input_rate: u32, output_rate: u32) -> Result<Self, ResampleError> {
        let divisor = gcd(input_rate, output_rate);
        let up = (output_rate / divisor) as usize;
        let down = (input_rate / divisor) as usize;
        // Kaiser low-pass design at the common upsampled rate. The transition
        // covers the final 10% of the lower Nyquist band at 90 dB attenuation.
        let nyquist = 0.5 / up.max(down) as f64;
        let transition = 0.1 * nyquist;
        let estimate = ((90.0 - 7.95) / (2.285 * 2.0 * PI * transition) + 1.0).ceil();
        if estimate + up as f64 > (1 << 22) as f64 {
            return Err(ResampleError::FilterTooLarge);
        }
        let taps = estimate as usize | 1;
        let center = (taps - 1) / 2;
        let width = taps.div_ceil(up);
        let beta = 0.1102 * (90.0 - 8.7);
        let window_scale = bessel_i0(beta);
        let cutoff = nyquist - transition / 2.0;
        let impulse: Vec<_> = (0..taps)
            .map(|k| {
                let offset = k as f64 - center as f64;
                let angle = PI * 2.0 * cutoff * offset;
                let sinc = if k == center {
                    1.0
                } else {
                    angle.sin() / angle
                };
                let window = (1.0 - (offset / center as f64).powi(2)).max(0.0).sqrt();
                sinc * bessel_i0(beta * window) / window_scale
            })
            .collect();
        let gain = up as f64 / impulse.iter().sum::<f64>();
        // Store each phase in input time order so each dot product reads
        // consecutive coefficients and consecutive PCM samples.
        let mut phases = vec![0.0; up * width];
        for (k, coefficient) in impulse.into_iter().enumerate() {
            phases[(k % up) * width + (width - 1 - k / up)] = (coefficient * gain) as f32;
        }
        Ok(Self {
            rates: (input_rate, output_rate),
            up,
            down,
            width,
            center,
            phases,
        })
    }

    /// `input` starts with width - 1 samples of history. The offset is
    /// measured at the upsampled rate from the first new sample.
    fn render(&self, input: &[i16], offset: usize, count: usize) -> Vec<u8> {
        let mut output = Vec::with_capacity(count * 2);
        let mut start = offset / self.up;
        let mut phase = offset % self.up;
        let step = self.down / self.up;
        let remainder = self.down % self.up;
        for _ in 0..count {
            let taps = &self.phases[phase * self.width..(phase + 1) * self.width];
            let window = &input[start..start + self.width];
            let sum: f32 = taps
                .iter()
                .zip(window)
                .map(|(w, &v)| w * f32::from(v))
                .sum();
            output.extend_from_slice(&(sum.round_ties_even() as i16).to_le_bytes());
            start += step;
            phase += remainder;
            if phase >= self.up {
                phase -= self.up;
                start += 1;
            }
        }
        output
    }
}

fn pcm16(audio: &[u8]) -> impl Iterator<Item = i16> + '_ {
    audio
        .as_chunks::<2>()
        .0
        .iter()
        .copied()
        .map(i16::from_le_bytes)
}

/// Resample complete, independent mono PCM16 LE clips, aligned to the first
/// input sample. The output length is rounded to the nearest sample.
#[derive(Default)]
pub struct SincAudioResampler {
    filter: Option<Filter>,
}

impl SincAudioResampler {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn resample(
        &mut self,
        audio: &[u8],
        input_rate: u32,
        output_rate: u32,
    ) -> Result<Vec<u8>, ResampleError> {
        validate(audio, input_rate, output_rate)?;
        if input_rate == output_rate {
            return Ok(audio.to_vec());
        }
        if self.filter.as_ref().map(|f| f.rates) != Some((input_rate, output_rate)) {
            self.filter = Some(Filter::new(input_rate, output_rate)?);
        }
        let f = self.filter.as_ref().unwrap();
        let frames = audio.len() / 2;
        let count =
            ((frames as u128 * f.up as u128 + (f.down / 2) as u128) / f.down as u128) as usize;
        let mut input = vec![0; f.width - 1];
        input.extend(pcm16(audio));
        input.resize(input.len() + f.width, 0);
        Ok(f.render(&input, f.center, count))
    }
}

/// Resample continuous mono PCM16 LE audio. Fractional samples carry across
/// chunks and output keeps pace from the first call. Flush a finished stream
/// to emit its filter delay, or reset an interrupted stream to discard it.
#[derive(Default)]
pub struct SincStreamAudioResampler {
    filter: Option<Filter>,
    history: Vec<i16>,
    offset: usize,
    pending: bool,
}

impl SincStreamAudioResampler {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn resample(
        &mut self,
        audio: &[u8],
        input_rate: u32,
        output_rate: u32,
    ) -> Result<Vec<u8>, ResampleError> {
        validate(audio, input_rate, output_rate)?;
        if input_rate == output_rate {
            return Ok(audio.to_vec());
        }
        match &self.filter {
            Some(f) if f.rates != (input_rate, output_rate) => {
                return Err(ResampleError::RateChanged)
            }
            None => {
                let f = Filter::new(input_rate, output_rate)?;
                self.history.resize(f.width - 1, 0);
                self.filter = Some(f);
            }
            _ => {}
        }
        if audio.is_empty() {
            return Ok(Vec::new());
        }
        self.history.extend(pcm16(audio));
        self.pending = true;
        Ok(self.process(audio.len() / 2))
    }

    fn process(&mut self, frames: usize) -> Vec<u8> {
        let f = self.filter.as_ref().unwrap();
        let time = frames as u128 * f.up as u128;
        let count = time
            .saturating_sub(self.offset as u128)
            .div_ceil(f.down as u128);
        let output = f.render(&self.history, self.offset, count as usize);
        self.offset = (self.offset as u128 + count * f.down as u128 - time) as usize;
        self.history.copy_within(frames.., 0);
        self.history.truncate(f.width - 1);
        output
    }

    pub fn flush(&mut self) -> Vec<u8> {
        if !self.pending {
            return Vec::new();
        }
        let f = self.filter.as_ref().unwrap();
        let delay = f.center.div_ceil(f.up);
        self.history.resize(self.history.len() + delay, 0);
        let output = self.process(delay);
        self.reset();
        output
    }

    pub fn reset(&mut self) {
        self.history.fill(0);
        self.offset = 0;
        self.pending = false;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn signal() -> Vec<u8> {
        (0..336)
            .flat_map(|i| (((i % 13) - 6) * 4200_i16).to_le_bytes())
            .collect()
    }

    // pipecat-resampler 0.2.0 scalar/SIMD reductions can differ by one PCM unit.
    fn check_samples(audio: &[u8], expected: &[i16]) {
        assert_eq!(audio.len(), expected.len() * 2);
        for (sample, &reference) in pcm16(audio).zip(expected) {
            assert!(sample.abs_diff(reference) <= 1, "{sample} != {reference}");
        }
    }

    #[test]
    fn one_shot_matches_pipecat_118() {
        let audio = signal();
        let mut file = SincAudioResampler::new();
        for (input, output, frames, first, last) in [
            (
                8000,
                16000,
                672,
                [-25143, -26812, -20966],
                [17531, 17115, 8723],
            ),
            (
                44100,
                16000,
                122,
                [-16134, -15740, -919],
                [-15708, 326, 10295],
            ),
            (
                24000,
                8000,
                112,
                [-17795, -12120, -2318],
                [-22276, -1390, 7542],
            ),
        ] {
            let converted = file.resample(&audio, input, output).unwrap();
            assert_eq!(converted.len(), frames * 2);
            check_samples(&converted[..6], &first);
            check_samples(&converted[converted.len() - 6..], &last);
        }
        assert_eq!(file.resample(&audio[..2], 16000, 8000).unwrap().len(), 2);
    }

    #[test]
    fn stream_paces_chunks_and_flushes_like_pipecat_118() {
        let audio = signal();
        let mut stream = SincStreamAudioResampler::new();
        let empty = stream.flush();
        assert!(empty.is_empty());
        let first = stream.resample(&audio[..74], 44100, 16000).unwrap();
        let next = stream.resample(&audio[74..], 44100, 16000).unwrap();
        assert_eq!((first.len() / 2, next.len() / 2), (14, 108));
        let tail = stream.flush();
        assert_eq!(tail.len() / 2, 58);
        check_samples(
            &tail[tail.len() - 10..],
            &[-5793, -18400, -1188, 8917, 7777],
        );
        assert!(stream.flush().is_empty());
        let whole = stream.resample(&audio, 44100, 16000).unwrap();
        assert_eq!(whole, [first, next].concat());
        stream.reset();
        assert!(stream.flush().is_empty());
        assert_eq!(stream.resample(&audio, 44100, 16000).unwrap(), whole);
    }

    #[test]
    fn identity_and_invalid_input_preserve_stream() {
        let mut resampler = SincStreamAudioResampler::new();
        assert_eq!(resampler.resample(&[1], 48000, 48000).unwrap(), [1]);
        assert!(resampler.flush().is_empty());
        assert_eq!(
            resampler.resample(&[], 0, 16000),
            Err(ResampleError::InvalidRate)
        );
        assert_eq!(
            resampler.resample(&[1], 8000, 16000),
            Err(ResampleError::IncompleteSample)
        );
        assert_eq!(
            resampler.resample(&[], 44099, 48000),
            Err(ResampleError::FilterTooLarge)
        );
        resampler.resample(&[1, 0], 8000, 16000).unwrap();
        assert_eq!(
            resampler.resample(&[], 44100, 16000),
            Err(ResampleError::RateChanged)
        );
        assert_eq!(resampler.flush().len() / 2, 116);
    }
}
