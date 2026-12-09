// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use std::collections::VecDeque;

use crate::audio::resampler::{ResampleError, SincStreamAudioResampler};
use crate::frames::InputAudioRawFrame;

use super::TRACK_RATE;

const CHUNK_SAMPLES: usize = TRACK_RATE as usize / 100; // 10 ms at the native track rate
const MAX_WAIT_SAMPLES: usize = 5 * CHUNK_SAMPLES;

/// Sum participant PCM in arrival order, clipping after each addition like Pipecat's mix_audio.
#[derive(Default)]
struct RoomMixer {
    sources: Vec<(String, VecDeque<i16>)>,
}

impl RoomMixer {
    fn add(&mut self, participant: &str, pcm: &[u8]) -> Vec<Vec<u8>> {
        let samples = pcm
            .as_chunks::<2>()
            .0
            .iter()
            .copied()
            .map(i16::from_le_bytes);
        if let Some((_, buffer)) = self.sources.iter_mut().find(|(id, _)| id == participant) {
            buffer.extend(samples);
        } else {
            self.sources
                .push((participant.to_owned(), samples.collect()));
        }
        let mut chunks = Vec::new();
        loop {
            if self.sources.iter().any(|(_, b)| b.len() < CHUNK_SAMPLES) {
                if self.sources.iter().all(|(_, b)| b.len() < MAX_WAIT_SAMPLES) {
                    break;
                }
                self.sources.retain(|(_, b)| !b.is_empty());
            }
            let mut mix = [0_i16; CHUNK_SAMPLES];
            for (_, buffer) in &mut self.sources {
                for (out, value) in mix
                    .iter_mut()
                    .zip(buffer.drain(..buffer.len().min(CHUNK_SAMPLES)))
                {
                    *out = out.saturating_add(value);
                }
            }
            chunks.push(mix.into_iter().flat_map(i16::to_le_bytes).collect());
        }
        chunks
    }

    fn remove(&mut self, participant: &str) {
        self.sources.retain(|(id, _)| id != participant);
    }
}

/// Mix at the SDK rate and use one continuous resampler for the room's output timeline.
#[derive(Default)]
pub(super) struct MixedInput {
    mixer: RoomMixer,
    resampler: SincStreamAudioResampler,
    pub(super) ready: VecDeque<InputAudioRawFrame>,
}

impl MixedInput {
    pub(super) fn push(
        &mut self,
        participant: &str,
        pcm: &[u8],
        rate: u32,
    ) -> Result<(), ResampleError> {
        for chunk in self.mixer.add(participant, pcm) {
            let data = if rate == TRACK_RATE {
                chunk
            } else {
                self.resampler.resample(&chunk, TRACK_RATE, rate)?
            };
            if !data.is_empty() {
                self.ready.push_back(InputAudioRawFrame::new(data, rate, 1));
            }
        }
        Ok(())
    }

    pub(super) fn remove(&mut self, participant: &str) {
        self.mixer.remove(participant);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pcm(sample: i16, count: usize) -> Vec<u8> {
        sample.to_le_bytes().repeat(count)
    }

    #[test]
    fn partial_inputs_mix_in_arrival_order_and_clip_at_each_addition() {
        let mut mixer = RoomMixer::default();
        let half = CHUNK_SAMPLES / 2;
        for (id, value) in [("a", 30_000), ("b", 10_000), ("c", -20_000)] {
            assert!(mixer.add(id, &pcm(value, half)).is_empty());
        }
        for (id, value) in [("a", 30_000), ("b", 10_000)] {
            assert!(mixer.add(id, &pcm(value, half)).is_empty());
        }
        assert_eq!(
            mixer.add("c", &pcm(-20_000, half)),
            [pcm(12_767, CHUNK_SAMPLES)]
        );
    }

    #[test]
    fn timeout_zero_pads_a_partial_contributor() {
        let mut mixer = RoomMixer::default();
        let half = CHUNK_SAMPLES / 2;
        assert!(mixer.add("b", &pcm(-100, half)).is_empty());
        let mut first = pcm(900, half);
        first.extend(pcm(1_000, half));
        assert_eq!(mixer.add("a", &pcm(1_000, MAX_WAIT_SAMPLES)), [first]);
        let mut remaining = vec![pcm(1_000, CHUNK_SAMPLES); 4];
        remaining.push(pcm(0, CHUNK_SAMPLES));
        assert_eq!(mixer.add("a", &pcm(0, CHUNK_SAMPLES)), remaining);
    }

    #[test]
    fn idle_peer_is_removed_after_fifty_ms_and_can_rejoin() {
        let mut mixer = RoomMixer::default();
        assert!(mixer.add("b", &[]).is_empty());
        let chunk = pcm(100, CHUNK_SAMPLES);
        assert!(mixer.add("a", &chunk.repeat(4)).is_empty());
        assert_eq!(mixer.add("a", &chunk), vec![chunk.clone(); 5]);
        assert!(mixer.add("b", &chunk).is_empty());
        assert_eq!(mixer.add("a", &chunk), [pcm(200, CHUNK_SAMPLES)]);
        mixer.remove("b");
        assert_eq!(mixer.add("a", &chunk), [chunk]);
    }
}
