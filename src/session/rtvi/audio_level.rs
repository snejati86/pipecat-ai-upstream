// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use std::{collections::VecDeque, f64::consts::PI, time::Duration};

use tokio::time::Instant;

use crate::frames::AudioRawData;

/// Enable user and bot loudness events for an RTVI session. The default
/// reports neither source. Enabled sources report at most once per period.
#[derive(Debug, Clone, Copy)]
pub struct RtviAudioLevelOptions {
    pub user: bool,
    pub bot: bool,
    pub period: Duration,
}

impl Default for RtviAudioLevelOptions {
    fn default() -> Self {
        Self {
            user: false,
            bot: false,
            period: Duration::from_millis(150),
        }
    }
}

pub(super) struct AudioLevelReporter {
    period: Duration,
    last_report: Option<Instant>,
    sample_rate: u32,
    window: VecDeque<i16>,
}

impl AudioLevelReporter {
    pub fn new(period: Duration) -> Self {
        Self {
            period,
            last_report: None,
            sample_rate: 0,
            window: VecDeque::new(),
        }
    }

    pub fn update(&mut self, audio: &AudioRawData, now: Instant, ready: bool) -> Option<f64> {
        if !(4_000..=192_000).contains(&audio.sample_rate) {
            self.window.clear();
            return None;
        }
        if audio.sample_rate != self.sample_rate {
            self.sample_rate = audio.sample_rate;
            self.window.clear();
        }
        // BS.1770 uses 400 ms gating blocks. Round up to a whole sample.
        let size = (self.sample_rate as usize * 2).div_ceil(5);
        let samples = audio.audio.as_chunks::<2>().0;
        let samples = &samples[samples.len().saturating_sub(size)..];
        let excess = (self.window.len() + samples.len()).saturating_sub(size);
        self.window.drain(..excess);
        self.window
            .extend(samples.iter().copied().map(i16::from_le_bytes));
        if !ready
            || self
                .last_report
                .is_some_and(|last| now - last < self.period)
        {
            return None;
        }
        self.last_report = Some(now);
        Some(if self.window.len() == size {
            measure(self.window.iter().copied(), size, self.sample_rate)
        } else {
            0.0
        })
    }
}

struct Biquad {
    numerator: [f64; 3],
    feedback: [f64; 2],
    state: [f64; 2],
}

impl Biquad {
    fn new(numerator: [f64; 3], feedback: [f64; 2]) -> Self {
        Self {
            numerator,
            feedback,
            state: [0.0; 2],
        }
    }

    fn apply(&mut self, sample: f64) -> f64 {
        let result = self.numerator[0] * sample + self.state[0];
        self.state[0] = self.numerator[1] * sample - self.feedback[0] * result + self.state[1];
        self.state[1] = self.numerator[2] * sample - self.feedback[1] * result;
        result
    }
}

fn measure(samples: impl Iterator<Item = i16>, len: usize, sample_rate: u32) -> f64 {
    let rate = f64::from(sample_rate);
    // BS.1770's two K-weighting filters. Derive their coefficients at the
    // actual rate so 8 kHz telephony and 48 kHz WebRTC use the same scale.
    let k = (PI * 1_681.974_450_955_533 / rate).tan();
    let k2 = k * k;
    let kq = k / 0.707_175_236_955_419_6;
    let a = 1.0 + kq + k2;
    let high = 10_f64.powf(3.999_843_853_973_347 / 20.0);
    let mid = high.powf(0.499_666_774_154_541_6);
    let mut shelf = Biquad::new(
        [
            (high + mid * kq + k2) / a,
            2.0 * (k2 - high) / a,
            (high - mid * kq + k2) / a,
        ],
        [2.0 * (k2 - 1.0) / a, (1.0 - kq + k2) / a],
    );
    let k = (PI * 38.135_470_876_024_44 / rate).tan();
    let k2 = k * k;
    let kq = k / 0.500_327_037_323_877_3;
    let a = 1.0 + kq + k2;
    let mut high_pass = Biquad::new(
        [1.0, -2.0, 1.0],
        [2.0 * (k2 - 1.0) / a, (1.0 - kq + k2) / a],
    );
    let energy: f64 = samples
        .map(|sample| {
            let weighted = high_pass.apply(shelf.apply(f64::from(sample) / 32_768.0));
            weighted * weighted
        })
        .sum();
    let loudness = -0.691 + 10.0 * (energy / len as f64).log10();
    if loudness <= -70.0 {
        return 0.0;
    }
    // The upstream meter uses the midpoint of 0.1 LU histogram bins.
    let quantized = ((loudness * 10.0).floor() + 0.5) / 10.0;
    ((quantized + 110.0) / 100.0).clamp(0.0, 1.0)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tone(rate: u32, samples: usize) -> AudioRawData {
        let bytes = (0..samples)
            .flat_map(|i| {
                ((8192.0 * (2.0 * PI * 440.0 * i as f64 / f64::from(rate)).sin()).round() as i16)
                    .to_le_bytes()
            })
            .collect();
        AudioRawData::new(bytes, rate, 1)
    }

    #[test]
    fn measures_complete_windows_at_telephony_and_webrtc_rates() {
        let start = Instant::now();
        let mut level = AudioLevelReporter::new(Duration::from_millis(150));
        let estimate = level.update(&tone(8_000, 3_200), start, true).unwrap();
        assert!((estimate - 0.9445).abs() < 1e-8);
        assert_eq!(
            level.update(&tone(48_000, 100), start + Duration::from_millis(10), true),
            None
        );
        assert_eq!(
            level.update(&tone(48_000, 100), start + Duration::from_millis(150), true),
            Some(0.0)
        );
        let estimate = level
            .update(
                &tone(48_000, 19_200),
                start + Duration::from_millis(300),
                true,
            )
            .unwrap();
        assert!((estimate - 0.9425).abs() < 1e-8);
        let silence = AudioRawData::new(vec![0; 38_400], 48_000, 1);
        assert_eq!(
            level.update(&silence, start + Duration::from_millis(450), true),
            Some(0.0)
        );
    }

    #[test]
    fn a_trailing_half_sample_is_ignored() {
        let start = Instant::now();
        let mut odd = tone(8_000, 3_200);
        odd.audio.push(0x7f);
        let mut level = AudioLevelReporter::new(Duration::ZERO);
        let estimate = level.update(&odd, start, true).unwrap();
        assert!((estimate - 0.9445).abs() < 1e-8);

        // Inputs too short for a measurement report silence.
        for len in [0, 1, 3] {
            let short = AudioRawData::new(vec![0x7f; len], 16_000, 1);
            assert_eq!(level.update(&short, start, true), Some(0.0));
        }
        let unsupported = AudioRawData::new(vec![0x7f; 5], 1, 1);
        assert_eq!(level.update(&unsupported, start, true), None);
    }
}
