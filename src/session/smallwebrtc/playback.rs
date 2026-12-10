// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use std::borrow::Cow;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use moq_audio::{encode, Layout};
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use tokio::time::{sleep_until, Instant};
use webrtc::media::Sample;
use webrtc::track::track_local::track_local_static_sample::TrackLocalStaticSample;

use super::codec::Codec;
use super::SmallWebRtcError as Error;
use crate::audio::codec::pcm_to_ulaw;
use crate::audio::resampler::SincStreamAudioResampler;
use crate::audio::utils::mix_channels;
use crate::frames::AudioRawData;

const PACKET_TIME: Duration = Duration::from_millis(20);

/// Destination of encoded audio packets.
pub(super) trait PacketSink: Send + Sync + 'static {
    fn write(&self, sample: Sample) -> impl Future<Output = Result<(), webrtc::Error>> + Send;
}

impl PacketSink for Arc<TrackLocalStaticSample> {
    async fn write(&self, sample: Sample) -> Result<(), webrtc::Error> {
        self.write_sample(&sample).await
    }
}

struct Opus {
    encoder: encode::Encoder,
    pending: Vec<f32>,
}

impl Opus {
    fn new() -> Result<Self, Error> {
        let input = encode::Input::new(48_000, Layout::Mono);
        let settings = encode::Settings::from_input(encode::Codec::Opus, &input);
        let encoder = encode::Encoder::new(&settings)?;
        let pending = Vec::with_capacity(encoder.frame_size());
        Ok(Self { encoder, pending })
    }
}

enum Operation {
    /// PCM stamped with the interruption count it was queued under. Audio
    /// that must survive an interruption carries no stamp.
    Write {
        audio: AudioRawData,
        cut: Option<u64>,
    },
    Flush,
}

struct Command {
    operation: Operation,
    done: oneshot::Sender<Result<(), Error>>,
}

/// Paced playback on one peer connection. Encoder state, the packet clock and
/// the timer that completes a trailing partial packet belong to one task that
/// ends with this handle.
pub(super) struct AudioOutput {
    commands: mpsc::Sender<Command>,
    cuts: watch::Sender<u64>,
    task: JoinHandle<()>,
}

impl AudioOutput {
    pub(super) fn new(codec: Codec, sink: impl PacketSink) -> Result<Self, Error> {
        let playback = Playback::new(codec, sink)?;
        let (commands, queued) = mpsc::channel(1);
        let (cuts, cut) = watch::channel(0);
        Ok(Self {
            commands,
            cuts,
            task: tokio::spawn(playback.run(queued, cut)),
        })
    }

    /// Play PCM at the packet rate. Returns once it has been sent or cut.
    pub(super) async fn write(
        &self,
        audio: AudioRawData,
        interruptible: bool,
    ) -> Result<(), Error> {
        let cut = interruptible.then(|| *self.cuts.borrow());
        self.perform(Operation::Write { audio, cut }).await
    }

    /// Send what remains of the current utterance, including a partial packet.
    pub(super) async fn flush(&self) -> Result<(), Error> {
        self.perform(Operation::Flush).await
    }

    /// Stop interruptible audio that is playing or queued and discard its codec state.
    pub(super) fn interrupt(&self) {
        self.cuts.send_modify(|cut| *cut = cut.wrapping_add(1));
    }

    async fn perform(&self, operation: Operation) -> Result<(), Error> {
        const STOPPED: Error = Error::MediaStopped("audio playback");
        let (done, result) = oneshot::channel();
        self.commands
            .send(Command { operation, done })
            .await
            .map_err(|_| STOPPED)?;
        result.await.map_err(|_| STOPPED)?
    }
}

impl Drop for AudioOutput {
    fn drop(&mut self) {
        self.task.abort();
    }
}

struct Playback<S> {
    sink: S,
    codec: Codec,
    opus: Option<Opus>,
    source_rate: Option<u32>,
    resampler: SincStreamAudioResampler,
    next_packet: Instant,
    flush_at: Option<Instant>,
}

impl<S: PacketSink> Playback<S> {
    fn new(codec: Codec, sink: S) -> Result<Self, Error> {
        Ok(Self {
            sink,
            codec,
            opus: match codec {
                Codec::Opus => Some(Opus::new()?),
                Codec::Pcmu => None,
            },
            source_rate: None,
            resampler: SincStreamAudioResampler::new(),
            next_packet: Instant::now(),
            flush_at: None,
        })
    }

    async fn run(mut self, mut commands: mpsc::Receiver<Command>, mut cuts: watch::Receiver<u64>) {
        loop {
            let flush_at = self.flush_at;
            tokio::select! {
                biased;
                changed = cuts.changed() => {
                    if changed.is_err() {
                        break;
                    }
                    self.interrupt();
                }
                command = commands.recv() => {
                    let Some(Command { operation, mut done }) = command else {
                        break;
                    };
                    let interruptible = match operation {
                        Operation::Write { cut: Some(cut), .. } if cut != *cuts.borrow() => {
                            let _ = done.send(Ok(()));
                            continue;
                        }
                        Operation::Write { cut, .. } => cut.is_some(),
                        Operation::Flush => false,
                    };
                    let result = tokio::select! {
                        biased;
                        // The caller moved to another peer connection.
                        _ = done.closed() => continue,
                        _ = cuts.changed(), if interruptible => {
                            self.interrupt();
                            Ok(())
                        }
                        result = self.perform(operation) => result,
                    };
                    let _ = done.send(result);
                }
                // Raw output may be a single short clip without TTSStopped.
                // Neighboring chunks get one packet time to fill the packet.
                _ = sleep_until(flush_at.unwrap_or_else(Instant::now)), if flush_at.is_some() => {
                    if let Err(err) = self.flush().await {
                        tracing::debug!(%err, "partial WebRTC packet could not be sent");
                    }
                }
            }
        }
    }

    async fn perform(&mut self, operation: Operation) -> Result<(), Error> {
        match operation {
            Operation::Write { audio, .. } => {
                self.write(&audio).await?;
                let partial = self
                    .opus
                    .as_ref()
                    .is_some_and(|opus| !opus.pending.is_empty());
                self.flush_at = partial.then(|| Instant::now() + PACKET_TIME);
                Ok(())
            }
            Operation::Flush => self.flush().await,
        }
    }

    async fn write(&mut self, audio: &AudioRawData) -> Result<(), Error> {
        let channels = audio.num_channels as usize;
        let stride = channels.saturating_mul(2);
        if stride == 0 || audio.sample_rate == 0 {
            return Err(Error::InvalidFrame("invalid interleaved PCM16 format"));
        }
        let (frames, partial) = audio
            .audio
            .as_slice()
            .split_at(audio.audio.len() / stride * stride);
        if !partial.is_empty() {
            tracing::debug!(
                bytes = partial.len(),
                "dropping an incomplete trailing PCM16 frame"
            );
        }
        if self.source_rate != Some(audio.sample_rate) {
            let tail = self.resampler.flush();
            self.write_pcm(&tail).await?;
            self.resampler = SincStreamAudioResampler::new();
            self.source_rate = Some(audio.sample_rate);
        }
        let quantum = (audio.sample_rate.div_ceil(50) as usize).saturating_mul(stride);
        for chunk in frames.chunks(quantum) {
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
                        .resample(&mono, audio.sample_rate, self.codec.rate())?,
                )
            };
            self.write_pcm(&pcm).await?;
        }
        Ok(())
    }

    async fn write_pcm(&mut self, pcm: &[u8]) -> Result<(), Error> {
        if let Some(opus) = &mut self.opus {
            for &bytes in pcm.as_chunks::<2>().0 {
                opus.pending
                    .push(f32::from(i16::from_le_bytes(bytes)) / 32768.0);
                if opus.pending.len() == opus.encoder.frame_size() {
                    let encoded = opus.encoder.encode(&opus.pending)?;
                    opus.pending.clear();
                    send(
                        &self.sink,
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
            let coded = pcm_to_ulaw(pcm).ok_or(Error::InvalidFrame("incomplete PCM sample"))?;
            for packet in coded.chunks(160) {
                send(
                    &self.sink,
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

    async fn flush(&mut self) -> Result<(), Error> {
        self.flush_at = None;
        let tail = self.resampler.flush();
        self.write_pcm(&tail).await?;
        if let Some(opus) = &mut self.opus {
            let old = std::mem::replace(opus, Opus::new()?);
            let final_packets = old.encoder.finish(&old.pending)?;
            for packet in final_packets.into_packets() {
                send(
                    &self.sink,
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

    fn interrupt(&mut self) {
        self.flush_at = None;
        self.resampler.reset();
        if let Some(opus) = &mut self.opus {
            match Opus::new() {
                Ok(fresh) => *opus = fresh,
                Err(err) => {
                    // The stale encoder still produces valid packets.
                    opus.pending.clear();
                    tracing::warn!(%err, "Opus encoder could not be reset after an interruption");
                }
            }
        }
    }
}

async fn send(sink: &impl PacketSink, next: &mut Instant, sample: Sample) -> Result<(), Error> {
    *next = (*next).max(Instant::now());
    sleep_until(*next).await;
    let duration = sample.duration;
    sink.write(sample).await?;
    *next += duration;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Packets(mpsc::UnboundedSender<Instant>);

    impl PacketSink for Packets {
        async fn write(&self, _: Sample) -> Result<(), webrtc::Error> {
            let _ = self.0.send(Instant::now());
            Ok(())
        }
    }

    fn output(codec: Codec) -> (AudioOutput, mpsc::UnboundedReceiver<Instant>) {
        let (packets, sent) = mpsc::unbounded_channel();
        (AudioOutput::new(codec, Packets(packets)).unwrap(), sent)
    }

    #[tokio::test]
    async fn a_short_clip_flushes_without_a_tts_control_frame() {
        let (output, mut sent) = output(Codec::Opus);
        let clip = AudioRawData::new(vec![0; 480], 48_000, 1);
        output.write(clip, true).await.unwrap();
        assert!(sent.try_recv().is_err(), "half a packet is held back");
        tokio::time::timeout(Duration::from_secs(2), sent.recv())
            .await
            .expect("a final partial Opus packet should be drained")
            .unwrap();
    }

    #[tokio::test]
    async fn an_interruption_stops_queued_seconds_of_audio_within_a_packet_time() {
        for codec in [Codec::Opus, Codec::Pcmu] {
            let (output, mut sent) = output(codec);
            let output = Arc::new(output);
            let speech = AudioRawData::new(vec![0; 5 * 16_000 * 2], 16_000, 1);
            let playing = tokio::spawn({
                let output = output.clone();
                async move { output.write(speech, true).await }
            });
            // A later frame of the same utterance is already waiting.
            let queued = tokio::spawn({
                let output = output.clone();
                async move {
                    let rest = AudioRawData::new(vec![0; 16_000 * 2], 16_000, 1);
                    output.write(rest, true).await
                }
            });
            tokio::time::sleep(Duration::from_millis(300)).await;
            let cut = Instant::now();
            output.interrupt();
            tokio::time::timeout(Duration::from_millis(200), async {
                playing.await.unwrap().unwrap();
                queued.await.unwrap().unwrap();
            })
            .await
            .expect("interrupted writes return without playing out");
            tokio::time::sleep(Duration::from_millis(200)).await;
            let mut before = 0;
            while let Ok(at) = sent.try_recv() {
                assert!(
                    at <= cut + PACKET_TIME * 2,
                    "a packet left {:?} after the interruption",
                    at - cut
                );
                before += 1;
            }
            assert!((5..=20).contains(&before), "{before} packets in 300 ms");

            // Audio that follows the interruption plays.
            let reply = AudioRawData::new(vec![0; 16_000 / 10 * 2], 16_000, 1);
            output.write(reply, true).await.unwrap();
            output.flush().await.unwrap();
            assert!(sent.try_recv().is_ok());
        }
    }

    #[tokio::test]
    async fn uninterruptible_audio_plays_through_an_interruption() {
        let (output, mut sent) = output(Codec::Pcmu);
        let notice = AudioRawData::new(vec![0; 8000 / 5 * 2], 8000, 1);
        output.interrupt();
        let (played, ()) = tokio::join!(output.write(notice, false), async {
            tokio::time::sleep(Duration::from_millis(40)).await;
            output.interrupt();
        });
        played.unwrap();
        let mut packets = 0;
        while sent.try_recv().is_ok() {
            packets += 1;
        }
        assert_eq!(packets, 10);
    }

    #[tokio::test]
    async fn an_incomplete_trailing_sample_is_dropped() {
        let (output, mut sent) = output(Codec::Pcmu);
        // 20 ms of stereo at 8 kHz and three bytes of a further frame.
        let clip = AudioRawData::new(vec![0; 160 * 4 + 3], 8000, 2);
        output.write(clip, true).await.unwrap();
        assert!(sent.try_recv().is_ok());
        assert!(sent.try_recv().is_err());
        let invalid = AudioRawData::new(vec![0; 320], 8000, 0);
        assert!(matches!(
            output.write(invalid, true).await,
            Err(Error::InvalidFrame(_))
        ));
    }
}
