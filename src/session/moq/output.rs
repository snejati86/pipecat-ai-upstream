// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use crate::frames::{AudioRawData, FrameEnum, FrameFields, OutputAudioRawFrame, TTSAudioRawFrame};
use crate::pipeline::{DirectedFrame, PriorityReceiver};
use crate::processors::FrameDirection;
use crate::session::driver::SessionOutput;
use crate::utils::id::obj_id;

/// Hand a paced transport its output PCM in 20 ms pieces so that terminal
/// pipeline controls, in particular an interruption, are seen between writes
/// and not after a complete utterance. Only the active input frame is split.
/// Separately queued data stays in its FIFO.
pub(super) struct PacketOutput {
    input: PriorityReceiver,
    active: Option<AudioCursor>,
}

impl PacketOutput {
    pub(super) fn new(input: PriorityReceiver) -> Self {
        Self {
            input,
            active: None,
        }
    }
}

impl SessionOutput for PacketOutput {
    async fn recv(&mut self) -> Option<DirectedFrame> {
        if let Some(cursor) = &self.active {
            // Do not consume normal data while there is a source frame in progress.
            tokio::select! {
                biased;
                Some(control) = self.input.recv_priority() => {
                    if matches!(control.frame, FrameEnum::Interruption(_)) && cursor.interruptible {
                        self.active = None;
                    }
                    return Some(control);
                }
                _ = std::future::ready(()) => {}
            }
        } else {
            let mut directed = self.input.recv().await?;
            let Some(cursor) = AudioCursor::take(&mut directed) else {
                return Some(directed);
            };
            self.active = Some(cursor);
        }

        let cursor = self.active.as_mut().expect("active source PCM");
        let packet = cursor.packet();
        if cursor.position == cursor.data.len() {
            self.active = None;
        }
        Some(packet)
    }
}

enum AudioType {
    Output,
    Tts { context_id: Option<String> },
}

struct AudioCursor {
    data: Vec<u8>,
    fields: FrameFields,
    kind: AudioType,
    direction: FrameDirection,
    interruptible: bool,
    rate: u32,
    channels: u32,
    stride: usize,
    bytes_per_packet: usize,
    position: usize,
}

impl AudioCursor {
    fn take(directed: &mut DirectedFrame) -> Option<Self> {
        let (pcm, interruptible) = match &mut directed.frame {
            FrameEnum::OutputAudioRaw(f) => (&mut f.audio, f.interruptible),
            FrameEnum::TTSAudioRaw(f) => (&mut f.audio, f.interruptible),
            _ => return None,
        };
        let rate = pcm.sample_rate;
        let channels = pcm.num_channels;
        let stride = (channels as usize).checked_mul(2)?;
        let bytes_per_packet = stride.checked_mul(rate.div_ceil(50) as usize)?;
        // The transport's normal writer diagnoses malformed PCM. Keep it whole
        // so a valid-looking prefix cannot reach the wire before that error.
        if bytes_per_packet == 0
            || pcm.audio.len() <= bytes_per_packet
            || !pcm.audio.len().is_multiple_of(stride)
        {
            return None;
        }
        let data = std::mem::take(&mut pcm.audio);
        let kind = match &mut directed.frame {
            FrameEnum::TTSAudioRaw(f) => AudioType::Tts {
                context_id: f.context_id.take(),
            },
            _ => AudioType::Output,
        };
        Some(Self {
            data,
            fields: directed.frame.fields().clone(),
            kind,
            direction: directed.direction,
            interruptible,
            rate,
            channels,
            stride,
            bytes_per_packet,
            position: 0,
        })
    }

    fn packet(&mut self) -> DirectedFrame {
        let start = self.position;
        self.position = start
            .saturating_add(self.bytes_per_packet)
            .min(self.data.len());
        let audio = AudioRawData::new(
            self.data[start..self.position].to_vec(),
            self.rate,
            self.channels,
        );
        let mut fields = self.fields.clone();
        if start != 0 {
            fields.id = obj_id();
            let offset_ns = (start / self.stride) as u128 * 1_000_000_000 / u128::from(self.rate);
            fields.pts = fields
                .pts
                .map(|pts| pts.saturating_add(offset_ns.try_into().unwrap_or(u64::MAX)));
        }
        let frame = match &self.kind {
            AudioType::Output => OutputAudioRawFrame {
                fields,
                interruptible: self.interruptible,
                audio,
            }
            .into(),
            AudioType::Tts { context_id } => TTSAudioRawFrame {
                fields,
                interruptible: self.interruptible,
                audio,
                context_id: context_id.clone(),
            }
            .into(),
        };
        DirectedFrame {
            frame,
            direction: self.direction,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::frames::{Frame, InterruptionFrame, UserStartedSpeakingFrame};
    use crate::pipeline::ChannelPipeline;

    #[test]
    fn slices_stereo_on_sample_boundaries_and_keeps_tts_context_and_pts() {
        let rate = 11_025;
        let original: Vec<u8> = (0_u8..=255).cycle().take(500 * 4).collect();
        let mut tts = TTSAudioRawFrame::new(original.clone(), rate, 2);
        let id = tts.id();
        tts.context_id = Some("first utterance".into());
        tts.interruptible = false;
        tts.set_pts(Some(2_000_000_000));
        tts.set_transport_destination(Some("speaker".into()));
        tts.metadata_mut().insert("clip".into(), 9.into());
        let mut directed = DirectedFrame {
            frame: tts.into(),
            direction: FrameDirection::Downstream,
        };
        let mut audio = AudioCursor::take(&mut directed).unwrap();
        let mut received = Vec::new();
        let mut ids = Vec::new();
        for (offset, samples) in [(0, 221_u32), (221, 221), (442, 58)] {
            let FrameEnum::TTSAudioRaw(f) = audio.packet().frame else {
                panic!("TTS frame expected")
            };
            ids.push(f.id());
            assert_eq!(f.context_id.as_deref(), Some("first utterance"));
            assert_eq!(
                f.pts(),
                Some(2_000_000_000 + offset * 1_000_000_000 / u64::from(rate))
            );
            assert_eq!(f.transport_destination(), Some("speaker"));
            assert_eq!(f.metadata()["clip"], 9);
            assert!(!f.interruptible);
            assert_eq!(
                (
                    f.audio.sample_rate,
                    f.audio.num_channels,
                    f.audio.num_frames
                ),
                (rate, 2, samples)
            );
            received.extend(f.audio.audio);
        }
        assert_eq!(ids[0], id);
        assert!(ids[1] != ids[0] && ids[2] != ids[1]);
        assert_eq!(received, original);
    }

    #[test]
    fn short_or_invalid_pcm_is_passed_to_the_existing_writer_whole() {
        for (len, rate, channels) in [
            (7, 8000, 2),
            (641, 8000, 2),
            (1000, 0, 1),
            (1000, 48000, 0),
            (1920, 48000, 1),
            (0, 48000, 1),
        ] {
            let mut directed = DirectedFrame {
                frame: OutputAudioRawFrame::new(vec![11; len], rate, channels).into(),
                direction: FrameDirection::Downstream,
            };
            assert!(AudioCursor::take(&mut directed).is_none());
            let FrameEnum::OutputAudioRaw(pcm) = directed.frame else {
                unreachable!()
            };
            assert_eq!(pcm.audio.audio, vec![11; len]);
        }
    }

    #[tokio::test]
    async fn cut_affects_only_the_active_interruptible_cursor() {
        for interruptible in [true, false] {
            let mut pipeline = ChannelPipeline::new(vec![]);
            let mut output = PacketOutput::new(pipeline.take_output().unwrap());
            let mut long = OutputAudioRawFrame::new(vec![1; 481 * 2], 8000, 1);
            long.interruptible = interruptible;
            pipeline.send(long.into()).await;
            let first = output.recv().await.unwrap();
            assert!(
                matches!(first.frame, FrameEnum::OutputAudioRaw(f) if f.audio.num_frames == 160)
            );
            // Data already enqueued at the terminal edge retains its FIFO place.
            let fresh = OutputAudioRawFrame::new(vec![2, 0], 8000, 1);
            let fresh_id = fresh.id();
            pipeline.send(fresh.into()).await;
            pipeline.send(UserStartedSpeakingFrame::new().into()).await;
            pipeline.send(InterruptionFrame::new().into()).await;
            assert!(matches!(
                output.recv().await.unwrap().frame,
                FrameEnum::UserStartedSpeaking(_)
            ));
            assert!(matches!(
                output.recv().await.unwrap().frame,
                FrameEnum::Interruption(_)
            ));
            if !interruptible {
                for samples in [160, 160, 1] {
                    assert!(
                        matches!(output.recv().await.unwrap().frame, FrameEnum::OutputAudioRaw(f) if !f.interruptible && f.audio.num_frames == samples)
                    );
                }
            }
            assert_eq!(output.recv().await.unwrap().frame.id(), fresh_id);
            pipeline.shutdown().await;
        }
    }
}
