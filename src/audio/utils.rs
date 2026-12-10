// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! Audio utility functions for Pipecat.
//!
//! Provides common audio processing utilities including volume calculation
//! and format helpers for PCM16 audio data used throughout the pipeline.

/// Threshold below which audio samples are considered silence.
///
/// Normal speech typically produces amplitude values between +/-500 to +/-5000
/// depending on loudness and microphone gain. This threshold is set well below
/// typical speech levels to reliably detect silence.
pub const SPEAKING_THRESHOLD: i16 = 20;

/// Decode PCM16 little-endian samples. A trailing odd byte is ignored.
pub fn pcm16_samples(audio: &[u8]) -> impl ExactSizeIterator<Item = i16> + '_ {
    audio
        .as_chunks::<2>()
        .0
        .iter()
        .copied()
        .map(i16::from_le_bytes)
}

/// Average each interleaved PCM16 little-endian frame into one mono sample.
/// A trailing partial frame is discarded. Zero channels yield no samples.
pub fn mono_samples(audio: &[u8], num_channels: usize) -> impl Iterator<Item = i16> + '_ {
    let audio: &[u8] = if num_channels == 0 { &[] } else { audio };
    audio
        .chunks_exact(num_channels.saturating_mul(2).max(2))
        .map(move |frame| {
            let sum: i64 = pcm16_samples(frame).map(i64::from).sum();
            (sum / num_channels as i64) as i16
        })
}

/// Root mean square of the PCM16 samples in `audio`, in sample units.
/// `None` when `audio` holds no complete sample.
fn rms(audio: &[u8]) -> Option<f64> {
    let samples = pcm16_samples(audio);
    let count = samples.len();
    if count == 0 {
        return None;
    }
    let sum_squares = samples.fold(0.0, |sum, sample| {
        let sample = f64::from(sample);
        sum + sample * sample
    });
    Some((sum_squares / count as f64).sqrt())
}

/// Calculate the RMS (Root Mean Square) volume of PCM16 audio data.
///
/// Interprets the byte slice as little-endian 16-bit signed integer samples,
/// computes the RMS value, and normalizes the result to the range [0.0, 1.0]
/// where 0.0 is silence and 1.0 is maximum amplitude.
pub fn calculate_rms(audio: &[u8]) -> f64 {
    rms(audio).map_or(0.0, |rms| (rms / f64::from(i16::MAX)).clamp(0.0, 1.0))
}

/// Calculate the volume of PCM16 audio data in decibels relative to full
/// scale (dBFS). Silence and empty input return [`f64::NEG_INFINITY`].
pub fn calculate_volume_db(audio: &[u8]) -> f64 {
    match rms(audio) {
        Some(rms) if rms >= 1.0 => 20.0 * (rms / f64::from(i16::MAX)).log10(),
        _ => f64::NEG_INFINITY,
    }
}

/// Apply exponential smoothing to a value.
///
/// Exponential smoothing reduces noise in time-series data by giving more
/// weight to recent values while still considering historical data.
///
/// # Arguments
///
/// * `value` - The new value to incorporate.
/// * `prev_value` - The previous smoothed value.
/// * `factor` - Smoothing factor between 0.0 and 1.0. Higher values give
///   more weight to the new value.
///
/// # Returns
///
/// The exponentially smoothed value.
pub fn exp_smoothing(value: f64, prev_value: f64, factor: f64) -> f64 {
    prev_value + factor * (value - prev_value)
}

/// Determine if PCM16 audio contains only silence: no sample's absolute
/// amplitude exceeds [`SPEAKING_THRESHOLD`]. Empty input is silence.
pub fn is_silence(pcm_bytes: &[u8]) -> bool {
    pcm16_samples(pcm_bytes).all(|sample| sample.saturating_abs() <= SPEAKING_THRESHOLD)
}

/// Average interleaved PCM16 little-endian channels into mono.
/// A trailing partial frame is discarded. Zero channels yield empty output.
pub fn mix_channels(audio: &[u8], num_channels: usize) -> Vec<u8> {
    mono_samples(audio, num_channels)
        .flat_map(i16::to_le_bytes)
        .collect()
}

/// Repeat each mono PCM16 little-endian sample across interleaved channels.
/// Discards an incomplete final sample. Zero channels yield empty output.
pub fn repeat_channels(audio: &[u8], num_channels: usize) -> Vec<u8> {
    let mut output = Vec::new();
    let samples = audio.as_chunks::<2>().0;
    let Some(capacity) = samples
        .len()
        .checked_mul(num_channels)
        .and_then(|n| n.checked_mul(2))
    else {
        return output;
    };
    if capacity == 0 || output.try_reserve_exact(capacity).is_err() {
        return output;
    }
    for &sample in samples {
        for _ in 0..num_channels {
            output.extend_from_slice(&sample);
        }
    }
    output
}

/// Wrap raw PCM16 little-endian samples in a RIFF/WAVE container.
/// Drops any trailing partial sample frame and returns `None` when the
/// channel count, sample rate or data size cannot fit in the WAV header.
pub fn pcm_to_wav(pcm: &[u8], sample_rate: u32, num_channels: u16) -> Option<Vec<u8>> {
    let block_align = num_channels.checked_mul(2).filter(|&size| size > 0)?;
    let byte_rate = sample_rate
        .checked_mul(u32::from(block_align))
        .filter(|&rate| rate > 0)?;
    let length = pcm.len() - pcm.len() % usize::from(block_align);
    let data_size = u32::try_from(length).ok()?;
    let file_size = 36u32.checked_add(data_size)?;

    let mut wav = Vec::with_capacity(44 + length);
    wav.extend_from_slice(b"RIFF");
    wav.extend_from_slice(&file_size.to_le_bytes());
    wav.extend_from_slice(b"WAVEfmt ");
    wav.extend_from_slice(&16u32.to_le_bytes());
    wav.extend_from_slice(&1u16.to_le_bytes());
    wav.extend_from_slice(&num_channels.to_le_bytes());
    wav.extend_from_slice(&sample_rate.to_le_bytes());
    wav.extend_from_slice(&byte_rate.to_le_bytes());
    wav.extend_from_slice(&block_align.to_le_bytes());
    wav.extend_from_slice(&16u16.to_le_bytes());
    wav.extend_from_slice(b"data");
    wav.extend_from_slice(&data_size.to_le_bytes());
    wav.extend_from_slice(&pcm[..length]);
    Some(wav)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Helper: create PCM16 bytes from a slice of i16 samples.
    fn samples_to_bytes(samples: &[i16]) -> Vec<u8> {
        samples.iter().flat_map(|s| s.to_le_bytes()).collect()
    }

    #[test]
    fn channel_transforms_drop_partial_pcm_frames() {
        let mut stereo = samples_to_bytes(&[10, -3, -5, 2, 400]);
        stereo.push(1);
        assert_eq!(mix_channels(&stereo, 2), samples_to_bytes(&[3, -1]));
        assert_eq!(mix_channels(&stereo, 1), stereo[..10]);
        assert_eq!(
            repeat_channels(&[1, 0, 2, 0, 3], 2),
            [1, 0, 1, 0, 2, 0, 2, 0]
        );
    }

    #[test]
    fn sample_iterators_decode_whole_samples_and_frames() {
        let stereo = samples_to_bytes(&[10, -3, -5, 2, 400]);
        assert_eq!(mono_samples(&stereo, 2).collect::<Vec<_>>(), [3, -1]);
        assert_eq!(
            mono_samples(&stereo, 1).collect::<Vec<_>>(),
            [10, -3, -5, 2, 400]
        );
        assert_eq!(mono_samples(&stereo, 0).count(), 0);
        assert_eq!(mono_samples(&stereo, usize::MAX).count(), 0);
        assert_eq!(pcm16_samples(&[1, 0, 2]).collect::<Vec<_>>(), [1]);
    }

    #[test]
    fn pcm_wav_header_only_counts_complete_frames() {
        let stereo = [1, 0, 2, 0, 3, 0, 4];
        let wav = pcm_to_wav(&stereo, 16_000, 2).unwrap();
        assert_eq!(&wav[..4], b"RIFF");
        assert_eq!(&wav[4..8], &40u32.to_le_bytes());
        assert_eq!(&wav[22..24], &2u16.to_le_bytes());
        assert_eq!(&wav[28..32], &64_000u32.to_le_bytes());
        assert_eq!(&wav[40..44], &4u32.to_le_bytes());
        assert_eq!(&wav[44..], &stereo[..4]);
        assert_eq!(pcm_to_wav(&stereo, 16_000, 0), None);
    }

    #[test]
    fn test_calculate_rms_silence() {
        let silence = samples_to_bytes(&[0, 0, 0, 0]);
        let rms = calculate_rms(&silence);
        assert!((rms - 0.0).abs() < f64::EPSILON);
    }

    #[test]
    fn test_calculate_rms_max_amplitude() {
        // A constant signal at max amplitude should give ~1.0.
        let loud = samples_to_bytes(&[i16::MAX, i16::MAX, i16::MAX, i16::MAX]);
        let rms = calculate_rms(&loud);
        assert!((rms - 1.0).abs() < 0.001);
    }

    #[test]
    fn test_calculate_rms_empty() {
        let rms = calculate_rms(&[]);
        assert!((rms - 0.0).abs() < f64::EPSILON);
    }

    #[test]
    fn rms_and_volume_match_their_definitions() {
        // sqrt((3^2 + 4^2) / 2) = sqrt(12.5), with a dangling byte ignored.
        let mut audio = samples_to_bytes(&[3, -4]);
        audio.push(0x7f);
        let expected = 12.5f64.sqrt() / f64::from(i16::MAX);
        assert_eq!(calculate_rms(&audio), expected);
        assert_eq!(calculate_volume_db(&audio), 20.0 * expected.log10());
        assert_eq!(calculate_rms(&samples_to_bytes(&[i16::MIN; 3])), 1.0);
    }

    #[test]
    fn test_calculate_volume_db_silence() {
        let silence = samples_to_bytes(&[0, 0, 0, 0]);
        let db = calculate_volume_db(&silence);
        assert!(db.is_infinite() && db.is_sign_negative());
    }

    #[test]
    fn test_calculate_volume_db_max_amplitude() {
        let loud = samples_to_bytes(&[i16::MAX, i16::MAX, i16::MAX, i16::MAX]);
        let db = calculate_volume_db(&loud);
        // Should be near 0 dBFS.
        assert!(db > -1.0);
    }

    #[test]
    fn test_calculate_volume_db_empty() {
        let db = calculate_volume_db(&[]);
        assert!(db.is_infinite() && db.is_sign_negative());
    }

    #[test]
    fn test_exp_smoothing() {
        let result = exp_smoothing(1.0, 0.0, 0.2);
        assert!((result - 0.2).abs() < f64::EPSILON);

        let result2 = exp_smoothing(1.0, 0.5, 0.5);
        assert!((result2 - 0.75).abs() < f64::EPSILON);
    }

    #[test]
    fn test_is_silence_with_silence() {
        let silence = samples_to_bytes(&[0, 0, 0, 0]);
        assert!(is_silence(&silence));
    }

    #[test]
    fn test_is_silence_with_low_volume() {
        let low = samples_to_bytes(&[10, -10, 5, -5]);
        assert!(is_silence(&low));
    }

    #[test]
    fn test_is_silence_with_speech() {
        let speech = samples_to_bytes(&[500, -500, 1000, -1000]);
        assert!(!is_silence(&speech));
    }

    #[test]
    fn test_is_silence_boundaries() {
        assert!(is_silence(&samples_to_bytes(&[SPEAKING_THRESHOLD])));
        assert!(!is_silence(&samples_to_bytes(&[
            0,
            -SPEAKING_THRESHOLD - 1
        ])));
        assert!(!is_silence(&samples_to_bytes(&[i16::MIN])));
    }

    #[test]
    fn test_is_silence_empty() {
        assert!(is_silence(&[]));
    }
}
