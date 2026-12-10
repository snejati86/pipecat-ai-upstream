// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use std::borrow::Cow;
use std::sync::Arc;
use std::time::Duration;

use moq_audio::{encode, Layout};
use tokio::sync::Mutex;
use tokio::time::{sleep_until, Instant};
use webrtc::error::Error;
use webrtc::media::Sample;
use webrtc::track::track_local::track_local_static_sample::TrackLocalStaticSample;

use super::codec::Codec;
use crate::audio::codec::pcm_to_ulaw;
use crate::audio::resampler::SincStreamAudioResampler;
use crate::audio::utils::mix_channels;
use crate::frames::AudioRawData;

const PACKET_TIME: Duration = Duration::from_millis(20);

struct Opus {
    encoder: encode::Encoder,
    pending: Vec<f32>,
}

impl Opus {
    fn new() -> Result<Self, Error> {
        let input = encode::Input::new(48_000, Layout::Mono);
        let settings = encode::Settings::from_input(encode::Codec::Opus, &input);
        let encoder = encode::Encoder::new(&settings).map_err(|e| Error::new(e.to_string()))?;
        let pending = Vec::with_capacity(encoder.frame_size());
        Ok(Self { encoder, pending })
    }
}

pub(super) struct Playback {
    codec: Codec,
    opus: Option<Opus>,
    source_rate: Option<u32>,
    resampler: SincStreamAudioResampler,
    next_packet: Instant,
    flush_at: Option<Instant>,
    timer_running: bool,
}

impl Playback {
    pub(super) fn new(codec: Codec) -> Result<Self, Error> {
        Ok(Self {
            codec,
            opus: match codec {
                Codec::Opus => Some(Opus::new()?),
                Codec::Pcmu => None,
            },
            source_rate: None,
            resampler: SincStreamAudioResampler::new(),
            next_packet: Instant::now(),
            flush_at: None,
            timer_running: false,
        })
    }

    pub(super) async fn write(
        state: &Arc<Mutex<Self>>,
        track: &Arc<TrackLocalStaticSample>,
        audio: &AudioRawData,
    ) -> Result<(), Error> {
        let mut playback = state.lock().await;
        playback.write_audio(track, audio).await?;
        let partial = playback
            .opus
            .as_ref()
            .is_some_and(|opus| !opus.pending.is_empty());
        playback.flush_at = partial.then(|| Instant::now() + PACKET_TIME);
        // Raw output may consist of a single short clip without TTSStopped.
        // Keep one timer per peer and let neighboring chunks fill the packet.
        if partial && !playback.timer_running {
            playback.timer_running = true;
            let state = state.clone();
            let track = track.clone();
            tokio::spawn(async move {
                loop {
                    let mut playback = state.lock().await;
                    match playback.flush_at {
                        Some(at) if at > Instant::now() => {
                            drop(playback);
                            sleep_until(at).await;
                        }
                        Some(_) => {
                            if let Err(err) = playback.flush(&track).await {
                                tracing::debug!(%err, "partial WebRTC packet could not be sent");
                            }
                            playback.timer_running = false;
                            break;
                        }
                        None => {
                            playback.timer_running = false;
                            break;
                        }
                    }
                }
            });
        }
        Ok(())
    }

    async fn write_audio(
        &mut self,
        track: &TrackLocalStaticSample,
        audio: &AudioRawData,
    ) -> Result<(), Error> {
        let channels = audio.num_channels as usize;
        let stride = channels.saturating_mul(2);
        if stride == 0 || audio.sample_rate == 0 || !audio.audio.len().is_multiple_of(stride) {
            return Err(Error::new("invalid interleaved PCM16 format".into()));
        }
        if self.source_rate != Some(audio.sample_rate) {
            let tail = self.resampler.flush();
            self.write_pcm(track, &tail).await?;
            self.resampler = SincStreamAudioResampler::new();
            self.source_rate = Some(audio.sample_rate);
        }
        let quantum = (audio.sample_rate.div_ceil(50) as usize).saturating_mul(stride);
        for chunk in audio.audio.chunks(quantum) {
            let mono = if channels == 1 {
                Cow::Borrowed(chunk)
            } else {
                Cow::Owned(mix_channels(chunk, channels))
            };
            let pcm = if audio.sample_rate == self.codec.rate() {
                mono
            } else {
                Cow::Owned(
                    self.resampler
                        .resample(&mono, audio.sample_rate, self.codec.rate())
                        .map_err(|err| Error::new(err.to_string()))?,
                )
            };
            self.write_pcm(track, &pcm).await?;
        }
        Ok(())
    }

    async fn write_pcm(&mut self, track: &TrackLocalStaticSample, pcm: &[u8]) -> Result<(), Error> {
        if let Some(opus) = &mut self.opus {
            for &bytes in pcm.as_chunks::<2>().0 {
                opus.pending
                    .push(f32::from(i16::from_le_bytes(bytes)) / 32768.0);
                if opus.pending.len() == opus.encoder.frame_size() {
                    let encoded = opus
                        .encoder
                        .encode(&opus.pending)
                        .map_err(|e| Error::new(e.to_string()))?;
                    opus.pending.clear();
                    send(
                        track,
                        &mut self.next_packet,
                        Sample {
                            data: encoded.payload,
                            duration: PACKET_TIME,
                            ..Default::default()
                        },
                    )
                    .await?;
                }
            }
        } else {
            let coded =
                pcm_to_ulaw(pcm).ok_or_else(|| Error::new("incomplete PCM sample".into()))?;
            for packet in coded.chunks(160) {
                send(
                    track,
                    &mut self.next_packet,
                    Sample {
                        data: packet.to_vec().into(),
                        duration: Duration::from_micros(125 * packet.len() as u64),
                        ..Default::default()
                    },
                )
                .await?;
            }
        }
        Ok(())
    }

    pub(super) async fn flush(&mut self, track: &TrackLocalStaticSample) -> Result<(), Error> {
        self.flush_at = None;
        let tail = self.resampler.flush();
        self.write_pcm(track, &tail).await?;
        if let Some(opus) = &mut self.opus {
            let old = std::mem::replace(opus, Opus::new()?);
            let final_packets = old
                .encoder
                .finish(&old.pending)
                .map_err(|e| Error::new(e.to_string()))?;
            for packet in final_packets.into_packets() {
                send(
                    track,
                    &mut self.next_packet,
                    Sample {
                        data: packet.payload,
                        duration: PACKET_TIME,
                        ..Default::default()
                    },
                )
                .await?;
            }
        }
        Ok(())
    }

    pub(super) fn interrupt(&mut self) -> Result<(), Error> {
        self.flush_at = None;
        self.resampler.reset();
        if self.opus.is_some() {
            self.opus = Some(Opus::new()?);
        }
        Ok(())
    }
}

async fn send(
    track: &TrackLocalStaticSample,
    next: &mut Instant,
    sample: Sample,
) -> Result<(), Error> {
    *next = (*next).max(Instant::now());
    sleep_until(*next).await;
    track.write_sample(&sample).await?;
    *next += sample.duration;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use webrtc::api::media_engine::MIME_TYPE_OPUS;
    use webrtc::rtp_transceiver::rtp_codec::RTCRtpCodecCapability;

    #[tokio::test]
    async fn a_short_clip_flushes_without_a_tts_control_frame() {
        let track = Arc::new(TrackLocalStaticSample::new(
            RTCRtpCodecCapability {
                mime_type: MIME_TYPE_OPUS.into(),
                clock_rate: 48_000,
                channels: 2,
                ..Default::default()
            },
            "audio".into(),
            "test".into(),
        ));
        let state = Arc::new(Mutex::new(Playback::new(Codec::Opus).unwrap()));
        let clip = AudioRawData::new(vec![0; 480], 48_000, 1);
        Playback::write(&state, &track, &clip).await.unwrap();
        assert_eq!(state.lock().await.opus.as_ref().unwrap().pending.len(), 240);
        tokio::time::timeout(Duration::from_secs(2), async {
            while state.lock().await.timer_running {
                tokio::time::sleep(PACKET_TIME).await;
            }
        })
        .await
        .expect("a final partial Opus packet should be drained");
        assert!(state.lock().await.opus.as_ref().unwrap().pending.is_empty());
    }
}
