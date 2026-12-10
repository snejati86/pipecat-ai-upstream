// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! G.711 companding and linear resampling for 16-bit little-endian PCM.
//!
//! The mu-law and A-law encoders are bit-exact with the Pipecat 1.18.0 wire
//! format: a 16-bit sample is reduced to G.711's 14-bit (mu-law) or 13-bit
//! (A-law) input with an arithmetic shift, so negative samples round down.

use std::borrow::Cow;

const ULAW_ENDS: [u16; 8] = [0x3f, 0x7f, 0xff, 0x1ff, 0x3ff, 0x7ff, 0xfff, 0x1fff];
const ALAW_ENDS: [u16; 8] = [0x1f, 0x3f, 0x7f, 0xff, 0x1ff, 0x3ff, 0x7ff, 0xfff];
/// Bias added to the magnitude of a 16-bit mu-law sample.
const ULAW_BIAS: i16 = 0x84;

/// Encode one 16-bit linear sample as mu-law.
pub fn linear_to_ulaw(sample: i16) -> u8 {
    let sample = sample >> 2;
    let magnitude = sample.unsigned_abs() + 0x21;
    let segment = ULAW_ENDS.partition_point(|&end| end < magnitude);
    let code = if segment == 8 {
        0x7f
    } else {
        ((segment as u8) << 4) | ((magnitude >> (segment + 1)) as u8 & 0x0f)
    };
    code ^ if sample < 0 { 0x7f } else { 0xff }
}

/// Decode one mu-law byte to a 16-bit linear sample.
pub fn ulaw_to_linear(byte: u8) -> i16 {
    let code = !byte;
    let exponent = (code >> 4) & 0x07;
    let mantissa = i16::from(code & 0x0f);
    let magnitude = (((mantissa << 1) | 0x21) << (exponent + 2)) - ULAW_BIAS;
    if code & 0x80 == 0 {
        magnitude
    } else {
        -magnitude
    }
}

/// Encode one 16-bit linear sample as A-law.
pub fn linear_to_alaw(sample: i16) -> u8 {
    let sample = sample >> 3;
    let magnitude = if sample < 0 { -sample - 1 } else { sample } as u16;
    let segment = ALAW_ENDS.partition_point(|&end| end < magnitude);
    let code = ((segment as u8) << 4) | ((magnitude >> segment.max(1)) as u8 & 0x0f);
    code ^ if sample < 0 { 0x55 } else { 0xd5 }
}

/// Decode one A-law byte to a 16-bit linear sample.
pub fn alaw_to_linear(byte: u8) -> i16 {
    let code = byte ^ 0x55;
    let segment = (code >> 4) & 7;
    let bias = if segment == 0 { 8 } else { 0x108 };
    let magnitude = ((i16::from(code & 0x0f) << 4) + bias) << segment.saturating_sub(1);
    if code & 0x80 == 0 {
        -magnitude
    } else {
        magnitude
    }
}

fn encode_pcm(pcm: &[u8], encode: fn(i16) -> u8) -> Option<Vec<u8>> {
    let (samples, remainder) = pcm.as_chunks::<2>();
    remainder.is_empty().then(|| {
        samples
            .iter()
            .map(|&sample| encode(i16::from_le_bytes(sample)))
            .collect()
    })
}

fn decode_pcm(encoded: &[u8], decode: fn(u8) -> i16) -> Vec<u8> {
    encoded
        .iter()
        .flat_map(|&byte| decode(byte).to_le_bytes())
        .collect()
}

/// Encode PCM16 little-endian audio as mu-law. Returns `None` for an incomplete sample.
pub fn pcm_to_ulaw(pcm: &[u8]) -> Option<Vec<u8>> {
    encode_pcm(pcm, linear_to_ulaw)
}

/// Decode mu-law audio to PCM16 little-endian at the same sample rate.
pub fn ulaw_to_pcm(ulaw: &[u8]) -> Vec<u8> {
    decode_pcm(ulaw, ulaw_to_linear)
}

/// Encode PCM16 little-endian audio as A-law. Returns `None` for an incomplete sample.
pub fn pcm_to_alaw(pcm: &[u8]) -> Option<Vec<u8>> {
    encode_pcm(pcm, linear_to_alaw)
}

/// Decode A-law audio to PCM16 little-endian at the same sample rate.
pub fn alaw_to_pcm(alaw: &[u8]) -> Vec<u8> {
    decode_pcm(alaw, alaw_to_linear)
}

/// Resample PCM16 little-endian mono audio by linear interpolation.
///
/// The result holds whole samples only: a trailing odd byte is dropped. Input
/// is borrowed when no conversion is needed (equal rates, or fewer than two
/// samples to interpolate between). A rate of zero carries no audio, so the
/// result is empty.
pub fn resample_linear(pcm: &[u8], from_rate: u32, to_rate: u32) -> Cow<'_, [u8]> {
    let (samples, _) = pcm.as_chunks::<2>();
    if from_rate == 0 || to_rate == 0 {
        return Cow::Borrowed(&[]);
    }
    if from_rate == to_rate || samples.len() < 2 {
        return Cow::Borrowed(samples.as_flattened());
    }

    let sample = |index: usize| samples.get(index).copied().map(i16::from_le_bytes);
    let last = i16::from_le_bytes(samples[samples.len() - 1]);
    let ratio = f64::from(from_rate) / f64::from(to_rate);
    let output_len = (samples.len() as f64 / ratio).ceil() as usize;

    let resampled = (0..output_len)
        .flat_map(|i| {
            let position = i as f64 * ratio;
            let index = position as usize;
            let value = match (sample(index), sample(index + 1)) {
                (Some(a), Some(b)) => {
                    let (a, b) = (f64::from(a), f64::from(b));
                    (a + (position - index as f64) * (b - a)) as i16
                }
                _ => last,
            };
            value.to_le_bytes()
        })
        .collect();
    Cow::Owned(resampled)
}

/// Standard WAV file header size (44 bytes).
pub const WAV_HEADER_SIZE: usize = 44;

/// Strip a standard 44-byte WAV header from audio data.
///
/// Validates the RIFF/WAVE magic bytes before stripping. Returns the
/// original data unchanged if it doesn't look like a WAV file.
pub fn strip_wav_header(data: &[u8]) -> &[u8] {
    if data.len() >= WAV_HEADER_SIZE && &data[0..4] == b"RIFF" && &data[8..12] == b"WAVE" {
        &data[WAV_HEADER_SIZE..]
    } else {
        data
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pcm(samples: &[i16]) -> Vec<u8> {
        samples.iter().flat_map(|s| s.to_le_bytes()).collect()
    }

    fn samples(pcm: &[u8]) -> Vec<i16> {
        pcm.as_chunks::<2>()
            .0
            .iter()
            .map(|&s| i16::from_le_bytes(s))
            .collect()
    }

    fn resampled(input: &[i16], from_rate: u32, to_rate: u32) -> Vec<i16> {
        samples(&resample_linear(&pcm(input), from_rate, to_rate))
    }

    #[test]
    fn encoding_matches_python_at_sample_boundaries() {
        // Generated with Pipecat 1.18.0's pipecat.audio.g711.
        let samples = [
            -32768i16, -32500, -10000, -255, -132, -128, -5, -4, -3, -2, -1, 0, 1, 2, 3, 4, 5, 127,
            128, 132, 254, 255, 10000, 32500, 32767,
        ];
        let pcm: Vec<u8> = samples.into_iter().flat_map(i16::to_le_bytes).collect();
        assert_eq!(
            pcm_to_ulaw(&pcm).unwrap(),
            [
                0, 0, 28, 103, 111, 111, 126, 126, 126, 126, 126, 255, 255, 255, 255, 254, 254,
                239, 239, 239, 231, 231, 156, 128, 128
            ]
        );
        assert_eq!(
            pcm_to_alaw(&pcm).unwrap(),
            [
                42, 42, 54, 90, 93, 82, 85, 85, 85, 85, 85, 213, 213, 213, 213, 213, 213, 210, 221,
                221, 218, 218, 182, 170, 170
            ]
        );
        assert_eq!(
            alaw_to_pcm(&[42, 85, 213, 170]),
            [0, 130, 248, 255, 8, 0, 0, 126]
        );
        assert_eq!(
            ulaw_to_pcm(&[0, 126, 255, 128]),
            [132, 130, 248, 255, 0, 0, 124, 125]
        );
        assert_eq!(pcm_to_alaw(&[0]), None);
        assert_eq!(pcm_to_ulaw(&[0]), None);
    }

    #[test]
    fn ulaw_silence_is_0xff_and_decodes_to_zero() {
        assert_eq!(linear_to_ulaw(0), 0xFF);
        assert_eq!(ulaw_to_linear(0xFF), 0);
        assert_eq!(pcm_to_ulaw(&[0, 0, 0, 0]).unwrap(), [0xFF, 0xFF]);
        assert_eq!(ulaw_to_pcm(&[0xFF, 0xFF]), [0, 0, 0, 0]);
    }

    #[test]
    fn companding_round_trips_every_sample_within_its_quantization_step() {
        for sample in i16::MIN..=i16::MAX {
            for (name, decoded) in [
                ("ulaw", ulaw_to_linear(linear_to_ulaw(sample))),
                ("alaw", alaw_to_linear(linear_to_alaw(sample))),
            ] {
                let error = (i32::from(sample) - i32::from(decoded)).unsigned_abs();
                // The widest G.711 segment quantizes in steps of 1024.
                let tolerance = 16 + i32::from(sample).unsigned_abs() / 16;
                assert!(
                    error <= tolerance,
                    "{name}: sample={sample} decoded={decoded} error={error}"
                );
                assert!(
                    sample.signum() * decoded.signum() >= 0,
                    "{name}: sample={sample} decoded={decoded} changed sign"
                );
            }
        }
    }

    #[test]
    fn ulaw_is_symmetric_and_clips_at_full_scale() {
        assert_eq!(
            ulaw_to_linear(linear_to_ulaw(5000)),
            -ulaw_to_linear(linear_to_ulaw(-5000))
        );
        assert!(ulaw_to_linear(linear_to_ulaw(i16::MAX)) > 30000);
        assert!(ulaw_to_linear(linear_to_ulaw(-i16::MAX)) < -30000);
    }

    #[test]
    fn the_most_negative_sample_encodes_without_overflow() {
        assert_eq!(linear_to_ulaw(i16::MIN), 0x00);
        assert_eq!(linear_to_alaw(i16::MIN), 0x2a);
        let pcm = pcm(&[i16::MIN, i16::MIN]);
        assert_eq!(pcm_to_ulaw(&pcm).unwrap(), [0, 0]);
        assert_eq!(pcm_to_alaw(&pcm).unwrap(), [0x2a, 0x2a]);
        assert!(ulaw_to_linear(0x00) < -30000);
    }

    #[test]
    fn companded_buffers_hold_one_byte_per_sample() {
        let input = pcm(&[0, 100, -100, 1000, -1000, 10000, -10000]);
        let ulaw = pcm_to_ulaw(&input).unwrap();
        assert_eq!(ulaw.len(), 7);
        assert_eq!(ulaw_to_pcm(&ulaw).len(), input.len());
        let alaw = pcm_to_alaw(&input).unwrap();
        assert_eq!(alaw.len(), 7);
        assert_eq!(alaw_to_pcm(&alaw).len(), input.len());
    }

    #[test]
    fn resampling_at_the_same_rate_borrows_the_input() {
        let data = [0u8, 1, 2, 3];
        let result = resample_linear(&data, 8000, 8000);
        assert!(matches!(result, Cow::Borrowed(_)));
        assert_eq!(&*result, &data);
    }

    #[test]
    fn upsampling_interpolates_between_neighbours() {
        assert_eq!(
            resampled(&[100, 200], 8000, 24000),
            [100, 133, 166, 200, 200, 200]
        );
        assert_eq!(
            resampled(&[0, 1000, -1000], 8000, 16000),
            [0, 500, 1000, 0, -1000, -1000]
        );
    }

    #[test]
    fn downsampling_keeps_every_nth_sample() {
        assert_eq!(
            resampled(&[100, 200, 300, 400, 500, 600], 24000, 8000),
            [100, 400]
        );
        assert_eq!(resampled(&[1, 2, 3, 4, 5], 16000, 8000), [1, 3, 5]);
    }

    #[test]
    fn resampling_a_zero_rate_yields_no_audio() {
        let data = pcm(&[1, 2, 3, 4]);
        assert!(resample_linear(&data, 0, 8000).is_empty());
        assert!(resample_linear(&data, 8000, 0).is_empty());
        assert!(resample_linear(&data, 0, 0).is_empty());
    }

    #[test]
    fn resampling_empty_input_yields_no_audio() {
        assert!(resample_linear(&[], 8000, 16000).is_empty());
        assert!(resample_linear(&[], 8000, 8000).is_empty());
        assert!(resample_linear(&[7], 8000, 16000).is_empty());
    }

    #[test]
    fn resampling_drops_a_trailing_odd_byte() {
        let mut data = pcm(&[10, 20, 30]);
        data.push(0x7f);
        assert_eq!(samples(&resample_linear(&data, 8000, 8000)), [10, 20, 30]);
        assert_eq!(
            samples(&resample_linear(&data, 8000, 16000)),
            [10, 15, 20, 25, 30, 30]
        );
        assert_eq!(samples(&resample_linear(&data, 16000, 8000)), [10, 30]);
    }

    #[test]
    fn resampling_a_single_sample_returns_it() {
        let data = pcm(&[1234]);
        assert_eq!(samples(&resample_linear(&data, 8000, 16000)), [1234]);
    }

    #[test]
    fn resampling_handles_extreme_samples() {
        let data = pcm(&[i16::MIN, i16::MAX, i16::MIN, i16::MIN]);
        assert_eq!(
            samples(&resample_linear(&data, 8000, 16000)),
            [
                i16::MIN,
                0,
                i16::MAX,
                0,
                i16::MIN,
                i16::MIN,
                i16::MIN,
                i16::MIN
            ]
        );
        assert_eq!(
            samples(&resample_linear(&data, 16000, 8000)),
            [i16::MIN, i16::MIN]
        );
    }

    #[test]
    fn test_strip_wav_header_valid() {
        let mut data = vec![0u8; 100];
        data[0..4].copy_from_slice(b"RIFF");
        data[8..12].copy_from_slice(b"WAVE");
        let stripped = strip_wav_header(&data);
        assert_eq!(stripped.len(), 100 - WAV_HEADER_SIZE);
    }

    #[test]
    fn test_strip_wav_header_not_wav() {
        let data = vec![0u8; 100];
        let stripped = strip_wav_header(&data);
        assert_eq!(stripped.len(), 100); // returned unchanged
    }

    #[test]
    fn test_strip_wav_header_too_short() {
        let data = vec![0u8; 10];
        let stripped = strip_wav_header(&data);
        assert_eq!(stripped.len(), 10);
    }
}
