// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use crate::frames::FrameEnum;

pub(super) struct OutputVolume {
    volume: f32,
    gain: f32,
}

impl OutputVolume {
    pub(super) fn new(volume: f32) -> Self {
        Self {
            volume: Self::valid(volume).unwrap_or(1.0),
            gain: 1.0,
        }
    }

    fn valid(factor: f32) -> Option<f32> {
        (factor.is_finite() && factor >= 0.0).then_some(factor)
    }

    // Consume the volume controls in order with the output they affect.
    pub(super) fn process(&mut self, mut frame: FrameEnum) -> Option<FrameEnum> {
        match &mut frame {
            FrameEnum::Volume(change) => {
                if let Some(volume) = Self::valid(change.volume) {
                    self.volume = volume;
                }
                return None;
            }
            FrameEnum::VolumeGain(change) => {
                if let Some(gain) = Self::valid(change.gain) {
                    self.gain = gain;
                }
                return None;
            }
            FrameEnum::OutputAudioRaw(audio) => self.scale(&mut audio.audio.audio),
            FrameEnum::TTSAudioRaw(audio) => self.scale(&mut audio.audio.audio),
            _ => {}
        }
        Some(frame)
    }

    fn scale(&self, audio: &mut [u8]) {
        let factor = f64::from(self.volume) * f64::from(self.gain);
        if factor != 1.0 {
            for sample in audio.as_chunks_mut::<2>().0 {
                let scaled = f64::from(i16::from_le_bytes(*sample)) * factor;
                *sample = (scaled as i16).to_le_bytes();
            }
        }
    }
}
