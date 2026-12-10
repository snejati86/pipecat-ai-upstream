// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use std::borrow::Cow;
use std::collections::VecDeque;
use std::time::Duration;

use futures_util::{stream, Stream, TryStreamExt};
use moq_audio::{decode, encode, Format, Layout};
use moq_mux::catalog::hang::Extra;
use tokio::time::{sleep_until, Instant};

use super::MoqError;
use crate::audio::resampler::SincStreamAudioResampler;
use crate::audio::utils::mix_channels;
use crate::frames::{AudioRawData, FrameEnum, InputAudioRawFrame};

const RATE: u32 = 48_000;
const PACKET_SAMPLES: usize = 960;

// Only PCM scheduled past the current playout estimate can survive a cut.
struct ProtectedPcm {
    start: Instant,
    bytes: Vec<u8>,
}

impl ProtectedPcm {
    fn end(&self) -> Instant {
        self.start + sample_duration((self.bytes.len() / 2) as u64)
    }

    fn unplayed(self, now: Instant) -> Option<Vec<u8>> {
        if self.end() <= now {
            return None;
        }
        let elapsed = now.saturating_duration_since(self.start);
        let played = elapsed.as_nanos() * u128::from(RATE) / 1_000_000_000;
        let offset = (played as usize) * 2;
        Some(self.bytes[offset..].to_vec())
    }
}

fn sample_duration(samples: u64) -> Duration {
    Duration::from_secs(samples / u64::from(RATE))
        + Duration::from_nanos(samples % u64::from(RATE) * 1_000_000_000 / u64::from(RATE))
}

/// Publish PCM as a mono Opus rendition in the local Hang catalog.
pub(super) struct AudioOutput {
    encoder: encode::Producer<Extra>,
    resampler: SincStreamAudioResampler,
    source_rate: Option<u32>,
    clock_start: Instant,
    epoch: Instant,
    samples: u64,
    pts_base: Duration,
    active: bool,
    new_utterance: bool,
    source_interruptible: bool,
    protected: VecDeque<ProtectedPcm>,
}

impl AudioOutput {
    pub(super) fn new(
        broadcast: &mut moq_net::broadcast::Producer,
        catalog: moq_mux::catalog::Producer<Extra>,
        track: &str,
    ) -> Result<Self, MoqError> {
        let mut input = encode::Input::new(RATE, Layout::Mono);
        input.format = Format::S16;
        let mut options = encode::Options::default();
        options.track = Some(track.into());
        options.settings = encode::Settings::from_input(encode::Codec::Opus, &input);
        let start = Instant::now();
        Ok(Self {
            encoder: encode::Producer::new(broadcast, catalog, input, &options)?,
            resampler: SincStreamAudioResampler::new(),
            source_rate: None,
            clock_start: start,
            epoch: start,
            samples: 0,
            pts_base: Duration::ZERO,
            active: false,
            new_utterance: false,
            source_interruptible: true,
            protected: VecDeque::new(),
        })
    }

    // Derive every deadline from the sample count. Rounding each short input
    // frame's duration individually would accumulate drift at 48 kHz.
    fn deadline(&self) -> Instant {
        self.epoch + sample_duration(self.samples)
    }

    fn opus_tail_padding(&self) -> Vec<u8> {
        let partial = (self.samples % PACKET_SAMPLES as u64) as usize;
        let padding = (PACKET_SAMPLES - partial) % PACKET_SAMPLES + PACKET_SAMPLES;
        vec![0; padding * 2]
    }

    fn reanchor(&mut self, now: Instant) {
        // Reset the playout estimate at the cut; the encoded presentation
        // timeline must never move backwards over already published samples.
        self.pts_base = (self.pts_base + sample_duration(self.samples)).max(now - self.clock_start);
        self.epoch = now;
        self.samples = 0;
        self.encoder.reset_epoch();
        self.resampler = SincStreamAudioResampler::new();
        self.source_rate = None;
        self.new_utterance = false;
    }

    fn encode(&mut self, pcm: &[u8], interruptible: bool) -> Result<(), MoqError> {
        let start = self.deadline();
        let micros = (self.pts_base + sample_duration(self.samples)).as_micros();
        let stamp = u64::try_from(micros)
            .ok()
            .and_then(|micros| moq_net::Timestamp::from_micros(micros).ok())
            .ok_or(MoqError::TimestampRange)?;
        self.encoder
            .write(&moq_audio::Frame::new(pcm.to_vec().into(), stamp))?;
        self.samples += (pcm.len() / 2) as u64;
        self.active = true;
        let now = Instant::now();
        while self
            .protected
            .front()
            .is_some_and(|chunk| chunk.end() <= now)
        {
            self.protected.pop_front();
        }
        if !interruptible && !pcm.is_empty() {
            self.protected.push_back(ProtectedPcm {
                start,
                bytes: pcm.to_vec(),
            });
        }
        Ok(())
    }

    async fn paced(&mut self, pcm: &[u8], interruptible: bool) -> Result<(), MoqError> {
        for packet in pcm.chunks(PACKET_SAMPLES * 2) {
            sleep_until(self.deadline()).await;
            self.encode(packet, interruptible)?;
        }
        Ok(())
    }

    pub(super) async fn write(
        &mut self,
        pcm: &AudioRawData,
        interruptible: bool,
    ) -> Result<(), MoqError> {
        let stride = (pcm.num_channels as usize).saturating_mul(2);
        if stride == 0 || pcm.sample_rate == 0 || !pcm.audio.len().is_multiple_of(stride) {
            return Err(MoqError::InvalidFrame(
                "expected complete, interleaved PCM16 samples",
            ));
        }
        if pcm.audio.is_empty() {
            return Ok(());
        }
        let now = Instant::now();
        if (!self.active && self.source_rate.is_none())
            || self.new_utterance
            || now > self.deadline() + Duration::from_millis(100)
        {
            self.reanchor(now);
        }
        if self.source_rate != Some(pcm.sample_rate) || self.source_interruptible != interruptible {
            // Attribute the conversion filter's tail to the source that generated it.
            let tail = self.resampler.flush();
            self.paced(&tail, self.source_interruptible).await?;
            self.resampler = SincStreamAudioResampler::new();
            self.source_rate = Some(pcm.sample_rate);
            self.source_interruptible = interruptible;
        }

        // Pace in small quanta even if a TTS service handed us a whole utterance.
        let input_chunk = (pcm.sample_rate.div_ceil(50) as usize).saturating_mul(stride);
        for chunk in pcm.audio.chunks(input_chunk) {
            let mono = if pcm.num_channels == 1 {
                Cow::Borrowed(chunk)
            } else {
                Cow::Owned(mix_channels(chunk, pcm.num_channels as usize))
            };
            if pcm.sample_rate == RATE {
                self.paced(&mono, interruptible).await?;
            } else {
                let converted = self.resampler.resample(&mono, pcm.sample_rate, RATE)?;
                self.paced(&converted, interruptible).await?;
            }
        }
        Ok(())
    }

    /// End an utterance without closing the published track. A final padded
    /// packet drains the Opus lookahead before starting the next speech epoch.
    pub(super) async fn flush(&mut self) -> Result<(), MoqError> {
        if self.source_rate.is_some() {
            let tail = self.resampler.flush();
            self.paced(&tail, self.source_interruptible).await?;
            self.paced(&self.opus_tail_padding(), true).await?;
            self.encoder.reset_epoch();
            self.source_rate = None;
            self.new_utterance = true;
        }
        Ok(())
    }

    pub(super) fn interrupt(&mut self) -> Result<(), MoqError> {
        self.cut_at(Instant::now())
    }

    fn cut_at(&mut self, now: Instant) -> Result<(), MoqError> {
        if !self.active {
            if self.source_interruptible {
                self.resampler.reset();
                self.source_rate = None;
            }
            return Ok(());
        }
        let mut remaining: Vec<_> = self
            .protected
            .drain(..)
            .filter_map(|chunk| chunk.unplayed(now))
            .collect();
        // The converter's filter delay has not reached the encoder and cannot
        // have played, even when every committed packet's deadline has passed.
        if !self.source_interruptible {
            let tail = self.resampler.flush();
            if !tail.is_empty() {
                remaining.push(tail);
            }
        }

        self.reanchor(now);
        // reset_epoch reaches subscribers with the next encoded Opus packet.
        // Commit silence and protected replay synchronously so no new speech
        // can land between the discontinuity and the surviving announcement.
        self.encode(&[0; PACKET_SAMPLES * 2], true)?;
        if !remaining.is_empty() {
            for pcm in remaining {
                self.encode(&pcm, false)?;
            }
            // A trimmed suffix may leave both a partial input packet and audio
            // in Opus lookahead. Publish all protected samples without waiting
            // for the next speech frame. The padding itself is interruptible.
            self.encode(&self.opus_tail_padding(), true)?;
        }
        Ok(())
    }

    /// Flush PCM still held by the converter or Opus packetizer on a local End.
    pub(super) async fn flush_for_drain(&mut self, now: Instant) -> Result<(), MoqError> {
        let Some(rate) = self.source_rate else {
            return Ok(());
        };
        let deadline = self.deadline();
        if now >= deadline {
            if rate == RATE && self.samples.is_multiple_of(PACKET_SAMPLES as u64) {
                return Ok(());
            }
            // The residual samples can first reach the client now. Move only
            // their scheduling and PTS clocks, keeping the packet and filter state.
            let idle = now - deadline;
            self.epoch += idle;
            self.pts_base += idle;
        }
        self.flush().await
    }

    /// Estimated outstanding playout and a short client jitter-buffer margin.
    /// This clock is the sender's schedule, independent of client playback acknowledgment.
    pub(super) fn drain_delay(&self, now: Instant) -> Option<Duration> {
        if !self.active || self.deadline() <= now {
            return None;
        }
        Some((self.deadline() - now).min(Duration::from_secs(2)) + Duration::from_millis(300))
    }

    pub(super) fn finish(&mut self) -> Result<(), MoqError> {
        let tail = self.resampler.flush();
        for packet in tail.chunks(PACKET_SAMPLES * 2) {
            self.encode(packet, self.source_interruptible)?;
        }
        self.encoder.finish()?;
        Ok(())
    }
}

/// Follow the remote Hang catalog until it advertises an Opus rendition.
pub(super) async fn open_audio(
    origin: &moq_net::origin::Consumer,
    broadcast: &moq_net::broadcast::Consumer,
    rate: u32,
) -> Result<decode::Consumer, MoqError> {
    if rate == 0 {
        return Err(MoqError::Config("pipeline sample rate must be positive"));
    }
    let track = broadcast
        .track(hang::catalog::Catalog::DEFAULT_NAME)?
        .subscribe(hang::catalog::Catalog::default_subscription())
        .await?;
    let mut catalog = moq_mux::catalog::hang::Consumer::<Extra>::from(track);
    while let Some(update) = catalog.next().await? {
        let Some((name, config)) = update
            .audio
            .renditions
            .iter()
            .find(|(_, config)| config.codec == hang::catalog::AudioCodec::Opus)
        else {
            continue;
        };
        let source = match config
            .broadcast
            .as_ref()
            .filter(|reference| !reference.is_empty())
        {
            Some(reference) => {
                moq_mux::Source::new(origin.clone(), &broadcast.info().path)
                    .resolve(Some(reference))
                    .await?
            }
            None => broadcast.clone(),
        };
        let mut options = decode::Options::default();
        options.output.format = Format::S16;
        options.output.layout = Some(Layout::Mono);
        options.output.sample_rate = Some(rate);
        options.max_age = Duration::from_millis(500);
        return Ok(decode::Consumer::new(&source, config, name, options).await?);
    }
    Err(MoqError::NoOpusRendition)
}

pub(super) fn incoming_audio<'a>(
    origin: &'a moq_net::origin::Consumer,
    remote: &'a moq_net::broadcast::Consumer,
    rate: u32,
) -> impl Stream<Item = Result<FrameEnum, MoqError>> + 'a {
    stream::once(async move {
        let reader = open_audio(origin, remote, rate).await?;
        Ok::<_, MoqError>(stream::try_unfold(reader, move |mut reader| async move {
            let Some(frame) = reader.read().await? else {
                return Ok(None);
            };
            let frame = InputAudioRawFrame::new(frame.data.to_vec(), rate, 1);
            Ok(Some((frame.into(), reader)))
        }))
    })
    .try_flatten()
}

#[cfg(test)]
mod playback_tests {
    use super::*;
    use crate::session::moq::{MoqSessionParams, Origin, SessionTracks};

    #[tokio::test]
    async fn graceful_flush_preserves_expired_conversion_and_opus_tails() -> Result<(), MoqError> {
        for (rate, input_samples, expected_packets) in [
            (RATE, PACKET_SAMPLES / 2, 2),
            (RATE / 2, PACKET_SAMPLES / 2, 3),
            (RATE, PACKET_SAMPLES, 1),
        ] {
            let publication = Origin::new();
            let mut tracks =
                SessionTracks::publish(&publication, &MoqSessionParams::default(), RATE)?;
            let audio = &mut tracks.audio;
            let pcm = AudioRawData::new(vec![42; input_samples * 2], rate, 1);
            audio.write(&pcm, true).await?;
            let idle = Duration::from_millis(50);
            let end = audio.deadline() + idle;
            let previous_pts = audio.pts_base;
            assert!(audio.drain_delay(end).is_none());

            audio.flush_for_drain(end).await?;

            assert_eq!(audio.samples, expected_packets * PACKET_SAMPLES as u64);
            if expected_packets == 1 {
                assert_eq!(audio.pts_base, previous_pts);
                assert!(audio.drain_delay(end).is_none());
            } else {
                assert_eq!(audio.pts_base, previous_pts + idle);
                assert!(audio.source_rate.is_none());
                let delay = audio.drain_delay(end).expect("newly flushed audio");
                assert!(delay > Duration::from_millis(300));
                assert!(delay <= Duration::from_millis(340));
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn cut_preserves_unpublished_conversion_tail_after_playout_deadline(
    ) -> Result<(), MoqError> {
        let pcm = AudioRawData::new(vec![42; 960], 24_000, 1);
        let mut converter = SincStreamAudioResampler::new();
        converter.resample(&pcm.audio, pcm.sample_rate, RATE)?;
        let expected_tail = converter.flush();
        assert!(expected_tail.iter().any(|&byte| byte != 0));

        for interruptible in [false, true] {
            let publication = Origin::new();
            let mut tracks =
                SessionTracks::publish(&publication, &MoqSessionParams::default(), RATE)?;
            let audio = &mut tracks.audio;
            audio.write(&pcm, interruptible).await?;
            // Simulate an expired source on a fresh track for each case. Keep
            // replay deadlines clear of real elapsed time during the assertions.
            let cut = audio.deadline().max(Instant::now()) + Duration::from_secs(3600);
            audio.cut_at(cut)?;
            if interruptible {
                assert!(audio.protected.is_empty());
            } else {
                assert_eq!(audio.protected.len(), 1);
                let tail = &audio.protected[0];
                assert_eq!(tail.start, cut + Duration::from_millis(20));
                assert_eq!(tail.bytes, expected_tail);
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn cut_replays_only_unplayed_protected_pcm_at_monotonic_pts() -> Result<(), MoqError> {
        let publication = Origin::new();
        let mut tracks = SessionTracks::publish(&publication, &MoqSessionParams::default(), RATE)?;
        let audio = &mut tracks.audio;
        let base = Instant::now() + Duration::from_secs(3600);
        audio.cut_at(base)?;
        assert!(!audio.active);
        assert!(audio.drain_delay(base).is_none());
        audio.reanchor(base);
        let samples = (0..960_i16).flat_map(i16::to_le_bytes).collect::<Vec<_>>();
        audio.encode(&vec![8; 2 * PACKET_SAMPLES], false)?;
        audio.encode(&samples, false)?;
        audio.encode(&vec![5; 2 * PACKET_SAMPLES], true)?;
        let cutoff = base + Duration::from_millis(25);
        audio.cut_at(cutoff)?;
        assert_eq!(audio.protected.len(), 1);
        let tail = audio.protected.front().unwrap();
        assert_eq!(tail.start, cutoff + Duration::from_millis(20));
        assert_eq!(tail.bytes, samples[240 * 2..]);
        assert_eq!(
            audio.pts_base,
            base - audio.clock_start + Duration::from_millis(60)
        );
        // Carrier, padded replay and the packet that drains Opus lookahead.
        assert_eq!(audio.drain_delay(cutoff), Some(Duration::from_millis(360)));
        assert!(audio
            .drain_delay(cutoff + Duration::from_millis(60))
            .is_none());
        // A second cut halfway into the replay must not replay the first 10ms again.
        audio.cut_at(cutoff + Duration::from_millis(30))?;
        assert_eq!(audio.protected.front().unwrap().bytes, samples[720 * 2..]);
        audio.cut_at(base + Duration::from_secs(1))?;
        assert!(
            audio.protected.is_empty(),
            "expired audio must not be replayed"
        );
        Ok(())
    }
}
