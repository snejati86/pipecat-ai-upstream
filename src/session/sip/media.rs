// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! Connected, bidirectional G.711 RTP media for a negotiated IPv4 SIP call.

use std::io;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use futures_util::{pin_mut, sink, stream, StreamExt};
use rtp::{header::Header, packet::Packet};
use tokio::net::UdpSocket;
use tokio::sync::mpsc;
use tokio::time::{interval, MissedTickBehavior};
use tokio_util::sync::CancellationToken;
use webrtc_util::marshal::Marshal;

use super::telephone_event::EventPacer;
use super::{AudioFormat, SipError, TelephoneEvents};
use crate::frames::{
    AudioRawData, ClientConnectedFrame, FrameEnum, InputAudioRawFrame, InputDTMFFrame, KeypadEntry,
};
use crate::processors::Processor;
use crate::session::{driver, SessionParams};

const RATE: u32 = 8_000;
const SAMPLES: usize = 160;

enum Output {
    Audio(AudioRawData, bool),
    Interrupt,
    Digit(KeypadEntry),
}

/// A bounded piece of an output frame. A provider may supply many seconds of
/// PCM in one frame; encode no more than 100 ms at a time. The channel holds
/// at most four such pieces plus the one being packetized.
struct Block {
    audio: Vec<u8>,
    offset: usize,
    generation: Option<u64>,
}

impl Block {
    fn obsolete(&self, generation: u64) -> bool {
        self.generation.is_some_and(|id| id != generation)
    }
}

fn output(frame: FrameEnum) -> Option<Output> {
    match frame {
        FrameEnum::OutputAudioRaw(f) => Some(Output::Audio(f.audio, f.interruptible)),
        FrameEnum::TTSAudioRaw(f) => Some(Output::Audio(f.audio, f.interruptible)),
        FrameEnum::Interruption(_) => Some(Output::Interrupt),
        FrameEnum::OutputDTMF(f) => Some(Output::Digit(f.button)),
        _ => None,
    }
}

async fn enqueue(
    out: Output,
    audio_format: AudioFormat,
    tx: &mpsc::Sender<Block>,
    generation: &AtomicU64,
    digits: Option<(TelephoneEvents, &mpsc::Sender<u8>)>,
) -> Result<(), SipError> {
    let (pcm, interruptible) = match out {
        Output::Digit(button) => {
            if let Some((format, tx)) = digits {
                if let Some(event) = format.event_for(button) {
                    tx.send(event)
                        .await
                        .map_err(|_| SipError::Closed("SIP telephone-event sender stopped"))?;
                }
            }
            return Ok(());
        }
        Output::Interrupt => {
            generation.fetch_add(1, Ordering::AcqRel);
            return Ok(());
        }
        Output::Audio(pcm, interruptible) => (pcm, interruptible),
    };
    if pcm.sample_rate != RATE || pcm.num_channels != 1 {
        return Err(SipError::InvalidFrame(
            "SIP G.711 output requires 8 kHz mono PCM16",
        ));
    }
    let (samples, partial) = pcm.audio.as_chunks::<2>();
    if !partial.is_empty() {
        tracing::debug!("dropping an incomplete trailing PCM16 sample");
    }
    let generation = interruptible.then(|| generation.load(Ordering::Acquire));
    for samples in samples.chunks(5 * SAMPLES) {
        let audio = audio_format
            .encode(samples.as_flattened())
            .ok_or(SipError::InvalidFrame("incomplete PCM16 sample"))?;
        tx.send(Block {
            audio,
            offset: 0,
            generation,
        })
        .await
        .map_err(|_| SipError::Closed("SIP RTP sender stopped"))?;
    }
    Ok(())
}

fn packet_audio(
    rx: &mut mpsc::Receiver<Block>,
    current: &mut Option<Block>,
    generation: u64,
    audio_format: AudioFormat,
) -> [u8; SAMPLES] {
    let mut payload = [audio_format.silence(); SAMPLES];
    let mut filled = 0;
    while filled < SAMPLES {
        if current.is_none() {
            *current = rx.try_recv().ok();
        }
        let Some(block) = current else {
            break;
        };
        if block.obsolete(generation) {
            *current = None;
            continue;
        }
        let count = (SAMPLES - filled).min(block.audio.len() - block.offset);
        payload[filled..filled + count]
            .copy_from_slice(&block.audio[block.offset..block.offset + count]);
        block.offset += count;
        filled += count;
        if block.offset == block.audio.len() {
            *current = None;
        }
    }
    payload
}

/// G.711 and telephone-event share an SSRC and one sequence space.
struct RtpSender<'a> {
    secure: Option<super::srtp::SrtpSender>,
    socket: &'a UdpSocket,
    ssrc: u32,
    sequence: u16,
}

impl RtpSender<'_> {
    async fn send(
        &mut self,
        payload_type: u8,
        timestamp: u32,
        marker: bool,
        payload: Vec<u8>,
    ) -> Result<(), SipError> {
        let packet = Packet {
            header: Header {
                version: 2,
                payload_type,
                marker,
                sequence_number: self.sequence,
                timestamp,
                ssrc: self.ssrc,
                ..Default::default()
            },
            payload: payload.into(),
        };
        let payload = packet.marshal().map_err(io::Error::other)?;
        let payload = match self.secure.as_mut() {
            Some(sender) => sender.encrypt(&payload)?.into(),
            None => payload,
        };
        if let Err(error) = self.socket.send(&payload).await {
            // A peer can release its UDP port before its SIP BYE arrives.
            // An ICMP port-unreachable reports packet loss, not dialog closure.
            if error.kind() != io::ErrorKind::ConnectionRefused {
                return Err(error.into());
            }
        }
        self.sequence = self.sequence.wrapping_add(1);
        Ok(())
    }
}

async fn pace(
    socket: &UdpSocket,
    audio_format: AudioFormat,
    mut rx: mpsc::Receiver<Block>,
    generation: &AtomicU64,
    mut digits: Option<EventPacer>,
    secure: Option<super::srtp::SrtpSender>,
) -> Result<(), SipError> {
    let mut ticks = interval(Duration::from_millis(20));
    ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut current = None;
    let mut sender = RtpSender {
        secure,
        socket,
        ssrc: rand::random(),
        sequence: rand::random(),
    };
    let mut timestamp = rand::random::<u32>();
    let mut first = true;
    loop {
        ticks.tick().await;
        if rx.is_closed()
            && rx.is_empty()
            && current.is_none()
            && digits.as_ref().is_none_or(EventPacer::drained)
        {
            return Ok(());
        }
        let samples = packet_audio(
            &mut rx,
            &mut current,
            generation.load(Ordering::Acquire),
            audio_format,
        );
        sender
            .send(
                audio_format.payload_type(),
                timestamp,
                first,
                samples.to_vec(),
            )
            .await?;
        if let Some(pacer) = &mut digits {
            if let Some(report) = pacer.next(timestamp, SAMPLES as u16) {
                sender
                    .send(
                        pacer.payload_type,
                        report.timestamp,
                        report.marker,
                        report.payload.to_vec(),
                    )
                    .await?;
            }
        }
        first = false;
        timestamp = timestamp.wrapping_add(SAMPLES as u32);
    }
}

#[derive(Default)]
struct RtpInput {
    secure: Option<super::srtp::SrtpReceiver>,
    audio_format: AudioFormat,
    previous_audio: Option<(u32, u16)>,
    events: Option<TelephoneEvents>,
    // SSRC, event start timestamp, and keypad events delivered at that instant.
    previous_event: Option<(u32, u32, u16)>,
}

impl RtpInput {
    fn receive(&mut self, wire: &[u8]) -> Option<FrameEnum> {
        if let Some(receiver) = &mut self.secure {
            let clear = receiver.decrypt(wire).ok()?;
            return self.decode(&clear);
        }
        self.decode(wire)
    }

    fn decode(&mut self, data: &[u8]) -> Option<FrameEnum> {
        if data.len() < 12 || data[0] >> 6 != 2 {
            return None;
        }
        let payload_type = data[1] & 0x7f;
        if payload_type != self.audio_format.payload_type()
            && self
                .events
                .is_none_or(|events| events.payload_type != payload_type)
        {
            return None;
        }
        let seq = u16::from_be_bytes([data[2], data[3]]);
        let ssrc = u32::from_be_bytes(data[8..12].try_into().ok()?);
        // CSRCs and header extensions are opaque to the audio pipeline. Skip the
        // declared extent of each before interpreting any bytes as G.711 samples.
        let mut payload = data.get(12 + 4 * usize::from(data[0] & 0xf)..)?;
        if data[0] & 0x10 != 0 {
            let words = u16::from_be_bytes(payload.get(2..4)?.try_into().ok()?);
            payload = payload.get(4 + 4 * usize::from(words)..)?;
        }
        if data[0] & 0x20 != 0 {
            let count = usize::from(*payload.last()?);
            if count == 0 {
                return None;
            }
            payload = payload.get(..payload.len().checked_sub(count)?)?;
        }
        if payload.is_empty() {
            return None;
        }
        if payload_type != self.audio_format.payload_type() {
            let [event, _, _, _] = *payload else {
                return None;
            };
            let key = self.events?.keypad(event)?;
            let timestamp = u32::from_be_bytes(data[4..8].try_into().ok()?);
            let bit = 1 << event;
            let mut delivered = 0;
            if let Some((previous_ssrc, previous_time, keys)) = self.previous_event {
                if previous_ssrc == ssrc {
                    let delta = timestamp.wrapping_sub(previous_time);
                    if delta >= 0x8000_0000 || (delta == 0 && keys & bit != 0) {
                        return None;
                    }
                    if delta == 0 {
                        delivered = keys;
                    }
                }
            }
            self.previous_event = Some((ssrc, timestamp, delivered | bit));
            return Some(InputDTMFFrame::new(key).into());
        }
        if let Some((last_ssrc, last_seq)) = self.previous_audio {
            let advance = seq.wrapping_sub(last_seq);
            if last_ssrc == ssrc && (advance == 0 || advance >= 0x8000) {
                return None;
            }
        }
        self.previous_audio = Some((ssrc, seq));
        Some(InputAudioRawFrame::new(self.audio_format.decode(payload), RATE, 1).into())
    }
}

pub(super) async fn run(
    ports: super::MediaPorts,
    processors: Vec<Box<dyn Processor>>,
    params: SessionParams,
    stop: CancellationToken,
    transfers: mpsc::Sender<super::transfer::TransferCommand>,
) -> Result<(), SipError> {
    let socket = &ports.rtp;
    let audio_format = ports.audio;
    let events = ports.events;
    let (receiver, sender) = ports.secure.map(|(_, media)| media.split()).unzip();
    let media_stop = stop.child_token();
    let reader = stream::try_unfold(
        (
            vec![0; 65_535],
            RtpInput {
                secure: receiver,
                audio_format,
                events,
                ..Default::default()
            },
        ),
        move |(mut buffer, mut input)| async move {
            loop {
                let n = match socket.recv(&mut buffer).await {
                    Ok(n) => n,
                    Err(error) if error.kind() == io::ErrorKind::ConnectionRefused => continue,
                    Err(error) => return Err(SipError::Io(error)),
                };
                if let Some(frame) = input.receive(&buffer[..n]) {
                    return Ok(Some((frame, (buffer, input))));
                }
            }
        },
    )
    .take_until(media_stop.cancelled());
    let (tx, rx) = mpsc::channel(4);
    let generation = Arc::new(AtomicU64::new(0));
    let (digit_tx, digit_rx) = mpsc::channel(4);
    let writer = sink::unfold(
        (tx, digit_tx, generation.clone()),
        |(tx, digit_tx, generation), out| async move {
            enqueue(
                out,
                audio_format,
                &tx,
                &generation,
                events.map(|format| (format, &digit_tx)),
            )
            .await?;
            Ok((tx, digit_tx, generation))
        },
    );
    let encode = |frame| match frame {
        FrameEnum::Extension(extension) => {
            super::transfer::TransferCommand::enqueue(extension, &transfers);
            None
        }
        other => output(other),
    };
    // The pacer stays within 100 ms of the pipeline, and the driver hands it
    // 20 ms pieces, so an interruption reaches it during a long output frame.
    let session = driver::run_with_outcome(
        processors,
        params,
        None,
        (ClientConnectedFrame::new().into(), reader),
        encode,
        |_| None,
        (writer, crate::session::packet_output::PacketOutput::new),
    );
    let digits = events.map(|format| EventPacer::new(format.payload_type, digit_rx));
    let pacer = pace(socket, audio_format, rx, &generation, digits, sender);
    pin_mut!(session, pacer);
    tokio::select! {
        result = &mut session => {
            result?;
            // Flush audio already queued by a locally completed pipeline.
            // A remote hangup ends media immediately.
            tokio::select! {
                _ = stop.cancelled() => Ok(()),
                result = pacer => result,
            }
        }
        result = &mut pacer => {
            media_stop.cancel();
            let shutdown = session.await.map(|_| ());
            result.and(shutdown)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const PCMU: AudioFormat = AudioFormat::Pcmu(0);
    const SILENCE: u8 = 0xff;
    use webrtc_util::marshal::Unmarshal;

    fn pcm(samples: &[u8]) -> AudioRawData {
        AudioRawData::new(PCMU.decode(samples), RATE, 1)
    }

    #[test]
    fn receives_only_new_pcmu_payloads_and_handles_wraparound() {
        // The header includes a CSRC, one extension word and two padding bytes.
        let mut datagram = [
            0xb1, 0x80, 0xff, 0xff, 0, 0, 0, 0, 1, 2, 3, 4, 0, 0, 0, 1, 0xab, 0xcd, 0, 1, 9, 8, 7,
            6, 0x80, 0xff, 0, 2,
        ];
        let mut input = RtpInput::default();
        let Some(FrameEnum::InputAudioRaw(frame)) = input.decode(&datagram) else {
            panic!("expected decoded input");
        };
        assert_eq!(
            (frame.audio.sample_rate, frame.audio.num_channels),
            (RATE, 1)
        );
        assert_eq!(frame.audio.audio, [0x7c, 0x7d, 0, 0]);
        assert!(input.decode(&datagram).is_none());
        datagram[2..4].copy_from_slice(&0u16.to_be_bytes());
        assert!(input.decode(&datagram).is_some());
        datagram[2..4].copy_from_slice(&65534u16.to_be_bytes());
        assert!(input.decode(&datagram).is_none());
        datagram[8..12].copy_from_slice(&42u32.to_be_bytes());
        assert!(input.decode(&datagram).is_some());
        for (index, value) in [(0, 0x40), (1, 8), (19, 3), (27, 0), (27, 250)] {
            let mut rejected = datagram;
            rejected[index] = value;
            let mut source = RtpInput::default();
            assert!(source.decode(&rejected).is_none());
            assert_eq!(source.previous_audio, None);
        }
        assert!(RtpInput::default().decode(&datagram[..10]).is_none());
    }

    #[tokio::test]
    async fn interruption_drops_partial_and_queued_speech_and_preserves_protected_audio() {
        let (tx, mut rx) = mpsc::channel(4);
        let generation = AtomicU64::new(0);
        let mut current = None;
        for (samples, interruptible) in [
            (vec![0x80; 200], true),
            (vec![0x81; 160], true),
            (vec![0x82; 2], false),
        ] {
            enqueue(
                Output::Audio(pcm(&samples), interruptible),
                PCMU,
                &tx,
                &generation,
                None,
            )
            .await
            .unwrap();
        }
        assert_eq!(
            packet_audio(&mut rx, &mut current, 0, PCMU),
            [0x80; SAMPLES]
        );
        enqueue(Output::Interrupt, PCMU, &tx, &generation, None)
            .await
            .unwrap();
        enqueue(
            Output::Audio(pcm(&[0x83]), true),
            PCMU,
            &tx,
            &generation,
            None,
        )
        .await
        .unwrap();
        let packet = packet_audio(
            &mut rx,
            &mut current,
            generation.load(Ordering::Acquire),
            PCMU,
        );
        assert_eq!(packet[..3], [0x82, 0x82, 0x83]);
        assert!(packet[3..].iter().all(|&b| b == SILENCE));
    }

    #[tokio::test]
    async fn an_incomplete_trailing_sample_is_dropped_and_other_formats_are_refused() {
        let (tx, mut rx) = mpsc::channel(4);
        let generation = AtomicU64::new(0);
        let mut odd = pcm(&[0x90, 0x91]);
        odd.audio.push(0x7f);
        enqueue(Output::Audio(odd, true), PCMU, &tx, &generation, None)
            .await
            .unwrap();
        assert_eq!(rx.try_recv().unwrap().audio, [0x90, 0x91]);
        assert!(rx.try_recv().is_err());

        let wideband = AudioRawData::new(vec![0; 640], 16_000, 1);
        let refused = enqueue(Output::Audio(wideband, true), PCMU, &tx, &generation, None).await;
        assert!(matches!(refused, Err(SipError::InvalidFrame(_))));
    }

    /// Emits one four-second output frame on connection, interrupts it and ends the call.
    struct LongSpeech {
        id: u64,
        name: &'static str,
        cut: tokio::sync::watch::Sender<Option<tokio::time::Instant>>,
    }

    crate::impl_processor!(LongSpeech);

    #[async_trait::async_trait]
    impl Processor for LongSpeech {
        fn name(&self) -> &str {
            self.name
        }

        fn id(&self) -> u64 {
            self.id
        }

        async fn process(
            &mut self,
            frame: FrameEnum,
            direction: crate::processors::FrameDirection,
            ctx: &crate::processors::ProcessorContext,
        ) {
            if matches!(frame, FrameEnum::ClientConnected(_)) {
                let speech = crate::frames::OutputAudioRawFrame::new(
                    PCMU.decode(&vec![0x80; RATE as usize * 4]),
                    RATE,
                    1,
                );
                ctx.send_downstream(speech.into());
                let downstream = ctx.downstream_sender();
                let cut = self.cut.clone();
                tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_millis(600)).await;
                    cut.send_replace(Some(tokio::time::Instant::now()));
                    let _ = downstream.send(crate::frames::InterruptionFrame::new().into());
                    tokio::time::sleep(Duration::from_millis(1200)).await;
                    let _ = downstream.send(crate::frames::EndFrame::new().into());
                });
            }
            ctx.send(frame, direction);
        }
    }

    #[tokio::test]
    async fn interruption_preempts_a_long_single_frame() {
        use std::net::{Ipv4Addr, SocketAddr};

        let peer = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let SocketAddr::V4(remote) = peer.local_addr().unwrap() else {
            unreachable!()
        };
        let ports = crate::session::sip::MediaPorts::bind(
            Ipv4Addr::LOCALHOST,
            Some(remote),
            PCMU,
            None,
            crate::session::sip::OfferedSecurity::Clear,
        )
        .await
        .unwrap();
        peer.connect(ports.rtp.local_addr().unwrap()).await.unwrap();
        let (cut, cut_at) = tokio::sync::watch::channel(None);
        let processors: Vec<Box<dyn Processor>> = vec![Box::new(LongSpeech {
            id: crate::utils::id::obj_id(),
            name: "LongSpeech",
            cut,
        })];
        let params = SessionParams {
            enable_mute: false,
            ..Default::default()
        };
        let (transfers, _commands) = mpsc::channel(1);
        let session = run(
            ports,
            processors,
            params,
            CancellationToken::new(),
            transfers,
        );
        let mut voiced = Vec::new();
        let listen = async {
            let mut buffer = [0; 512];
            loop {
                let size = peer.recv(&mut buffer).await.unwrap();
                let packet = Packet::unmarshal(&mut &buffer[..size]).unwrap();
                if packet.payload.iter().any(|&b| b != SILENCE) {
                    voiced.push(tokio::time::Instant::now());
                }
            }
        };
        tokio::time::timeout(Duration::from_secs(15), async {
            tokio::select! {
                result = session => result.unwrap(),
                () = listen => {}
            }
        })
        .await
        .expect("the session ends with the pipeline");
        let cut_at = cut_at.borrow().expect("the pipeline was interrupted");
        let before = voiced.iter().filter(|at| **at < cut_at).count();
        assert!(
            before >= 10,
            "only {before} voiced packets preceded the cut"
        );
        let overrun = voiced.last().unwrap().saturating_duration_since(cut_at);
        assert!(
            overrun < Duration::from_millis(300),
            "speech continued for {overrun:?} after the interruption"
        );
    }

    #[tokio::test]
    async fn sender_drains_both_g711_formats_and_pads_on_the_negotiated_rtp_clock() {
        for format in [PCMU, AudioFormat::Pcma(8), AudioFormat::Pcma(115)] {
            check_sender(format).await;
        }
    }

    async fn check_sender(format: AudioFormat) {
        let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let peer = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        socket.connect(peer.local_addr().unwrap()).await.unwrap();
        let (tx, rx) = mpsc::channel(4);
        let generation = AtomicU64::new(0);
        let sender = pace(&socket, format, rx, &generation, None, None);
        let receiver = async {
            let mut buffer = [0; 512];
            let size = peer.recv(&mut buffer).await.unwrap();
            let initial = Packet::unmarshal(&mut &buffer[..size]).unwrap();
            assert!(initial.header.marker);
            assert_eq!(initial.header.payload_type, format.payload_type());
            assert_eq!(&initial.payload[..], &[format.silence(); SAMPLES]);
            enqueue(
                Output::Audio(
                    AudioRawData::new(format.decode(&[0x80; SAMPLES + 1]), RATE, 1),
                    true,
                ),
                format,
                &tx,
                &generation,
                None,
            )
            .await
            .unwrap();
            drop(tx);
            let mut previous = initial.header;
            let mut audio_packets = 0;
            while audio_packets < 2 {
                let size = peer.recv(&mut buffer).await.unwrap();
                let next = Packet::unmarshal(&mut &buffer[..size]).unwrap();
                assert_eq!(next.header.ssrc, previous.ssrc);
                assert_eq!(
                    next.header.sequence_number,
                    previous.sequence_number.wrapping_add(1)
                );
                assert_eq!(
                    next.header.timestamp,
                    previous.timestamp.wrapping_add(SAMPLES as u32)
                );
                assert!(!next.header.marker);
                assert_eq!(next.payload.len(), SAMPLES);
                previous = next.header;
                if audio_packets == 0 && next.payload.iter().all(|&b| b == format.silence()) {
                    continue;
                }
                assert_eq!(next.payload[0], 0x80);
                audio_packets += 1;
                let tail = if audio_packets == 1 {
                    0x80
                } else {
                    format.silence()
                };
                assert!(next.payload[1..].iter().all(|&v| v == tail));
            }
        };
        tokio::time::timeout(Duration::from_secs(3), async {
            let (result, ()) = tokio::join!(sender, receiver);
            result.unwrap();
        })
        .await
        .unwrap();
    }
}
