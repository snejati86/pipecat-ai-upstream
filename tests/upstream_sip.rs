// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

#![cfg(feature = "sip")]

use std::f64::consts::TAU;
use std::future::Future;
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use pipecat::audio::codec::{pcm_to_ulaw, ulaw_to_pcm};
use pipecat::frames::{KeypadEntry, OutputDTMFFrame};
use pipecat::prelude::*;
use pipecat::session::sip::{run_registered_sip_session, run_sip_session, SipRegistration};
use tokio::net::UdpSocket;
use tokio::time::{interval, timeout, MissedTickBehavior};
use tokio_util::sync::CancellationToken;

const RATE: usize = 8000;
const WINDOW: usize = RATE / 10;
const PACKET_SAMPLES: usize = RATE / 50;

fn tone(frequency: f64, offset: usize, samples: usize) -> Vec<u8> {
    (offset..offset + samples)
        .flat_map(|sample| {
            let phase = TAU * frequency * sample as f64 / RATE as f64;
            ((phase.sin() * 12000.0) as i16).to_le_bytes()
        })
        .collect()
}

// Require most of the signal energy at the expected frequency, independent of
// packet alignment and initial phase. Check nonoverlapping 100 ms intervals.
fn matching_windows(buffer: &mut Vec<i16>, pcm: &[u8], frequency: f64) -> usize {
    let (samples, remainder) = pcm.as_chunks::<2>();
    assert!(remainder.is_empty(), "incomplete PCM16 sample");
    buffer.extend(samples.iter().copied().map(i16::from_le_bytes));
    let mut matches = 0;
    for window in buffer.as_chunks::<WINDOW>().0 {
        let (mut real, mut imaginary, mut energy) = (0.0, 0.0, 0.0);
        for (i, &sample) in window.iter().enumerate() {
            let value = f64::from(sample);
            let phase = TAU * frequency * i as f64 / RATE as f64;
            real += value * phase.cos();
            imaginary += value * phase.sin();
            energy += value * value;
        }
        let target_energy = 2.0 * (real * real + imaginary * imaginary) / WINDOW as f64;
        if energy > 500.0_f64.powi(2) * WINDOW as f64 && target_energy > 0.65 * energy {
            matches += 1;
        }
    }
    buffer.drain(..(buffer.len() / WINDOW * WINDOW));
    matches
}

#[derive(Clone, Copy)]
enum Hangup {
    Caller,
    Pipeline,
}

struct ToneProcessor {
    digits: Arc<std::sync::Mutex<String>>,
    hangup: Hangup,
    id: u64,
    name: &'static str,
    verified: Arc<AtomicUsize>,
    input: Vec<i16>,
    output_samples: usize,
}

impl_processor!(ToneProcessor);

#[async_trait]
impl Processor for ToneProcessor {
    fn name(&self) -> &str {
        self.name
    }

    fn id(&self) -> u64 {
        self.id
    }

    async fn process(
        &mut self,
        frame: FrameEnum,
        direction: FrameDirection,
        ctx: &ProcessorContext,
    ) {
        match frame {
            FrameEnum::InputAudioRaw(frame) => {
                assert_eq!(
                    (frame.audio.sample_rate, frame.audio.num_channels),
                    (8000, 1)
                );
                let count = matching_windows(&mut self.input, &frame.audio.audio, 440.0);
                let previous = self.verified.fetch_add(count, Ordering::Relaxed);
                if matches!(self.hangup, Hangup::Pipeline) && previous + count >= 3 {
                    if previous < 3 {
                        ctx.send_downstream(EndFrame::new().into());
                    }
                    return;
                }
                // The peer keeps transmitting until it hears the 880 Hz
                // response. Start that response after validating inbound PCM.
                if previous + count < 3 {
                    return;
                }
                let samples = frame.audio.num_frames as usize;
                let response = tone(880.0, self.output_samples, samples);
                self.output_samples += samples;
                ctx.send_downstream(OutputAudioRawFrame::new(response, RATE as u32, 1).into());
            }
            FrameEnum::InputDTMF(digit) => {
                self.digits
                    .lock()
                    .unwrap()
                    .push_str(&digit.button.to_string());
                let reply = match digit.button {
                    KeypadEntry::Five => Some(KeypadEntry::Star),
                    KeypadEntry::Pound => Some(KeypadEntry::Nine),
                    _ => None,
                };
                if let Some(key) = reply {
                    ctx.send_downstream(OutputDTMFFrame::new(key).into());
                }
            }
            other => ctx.send(other, direction),
        }
    }
}

async fn socket() -> UdpSocket {
    UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap()
}

async fn exercise_call<F>(
    deadline: Duration,
    hangup: Hangup,
    expected_digits: &str,
    caller: impl FnOnce(SocketAddr) -> F,
) where
    F: Future<Output = ()>,
{
    let signaling = socket().await;
    let address = signaling.local_addr().unwrap();
    let verified = Arc::new(AtomicUsize::default());
    let digits = Arc::new(std::sync::Mutex::new(String::new()));
    let processor = ToneProcessor {
        digits: digits.clone(),
        hangup,
        id: obj_id(),
        name: "SIP tone processor",
        verified: verified.clone(),
        input: Vec::new(),
        output_samples: 0,
    };
    let params = SessionParams {
        pipeline_sample_rate: RATE as u32,
        enable_mute: false,
        ..SessionParams::default()
    };
    let session = run_sip_session(
        signaling,
        Ipv4Addr::LOCALHOST,
        vec![Box::new(processor)],
        params,
    );
    timeout(deadline, async {
        let (server, ()) = tokio::join!(session, caller(address));
        server.expect("SIP session should finish after BYE");
    })
    .await
    .expect("SIP call did not complete before deadline");
    assert_eq!(digits.lock().unwrap().as_str(), expected_digits);
    assert!(
        verified.load(Ordering::Relaxed) >= 3,
        "Rust pipeline did not receive 300 ms of 440 Hz PCM"
    );
}

struct Caller {
    signaling: UdpSocket,
    server: SocketAddr,
    local: SocketAddr,
    to: String,
    target: String,
    supports_replaces: bool,
}

impl Caller {
    async fn new(server: SocketAddr) -> Self {
        let signaling = socket().await;
        let local = signaling.local_addr().unwrap();
        let target = format!("sip:rust@{server}");
        Self {
            signaling,
            server,
            local,
            to: format!("<{target}>"),
            target,
            supports_replaces: false,
        }
    }

    async fn send(&self, method: &str, seq: u32, body: &str) {
        let content_type = if body.is_empty() {
            ""
        } else {
            "Content-Type: application/sdp\r\n"
        };
        self.send_with_headers(method, seq, content_type, body)
            .await;
    }

    async fn send_with_headers(&self, method: &str, seq: u32, headers: &str, body: &str) {
        let local = self.local;
        let options = if method == "INVITE" && self.supports_replaces {
            "Supported: replaces\r\n"
        } else {
            ""
        };
        let message = format!(
            "{method} {} SIP/2.0\r\nVia: SIP/2.0/UDP {local};branch=z9hG4bK-{method}-{seq};rport\r\n\
             Max-Forwards: 70\r\nFrom: <sip:caller@{local}>;tag=caller-tag\r\nTo: {}\r\n\
             Call-ID: sip-test@{local}\r\nCSeq: {seq} {method}\r\nContact: <sip:caller@{local}>\r\n\
             {options}{headers}Content-Length: {}\r\n\r\n{body}",
            self.target, self.to, body.len()
        );
        self.signaling
            .send_to(message.as_bytes(), self.server)
            .await
            .unwrap();
    }

    async fn establish(&mut self) -> UdpSocket {
        self.establish_with(|port| offer(port, "RTP/AVP")).await.0
    }

    async fn establish_with(
        &mut self,
        build_offer: impl FnOnce(u16) -> String,
    ) -> (UdpSocket, String) {
        self.establish_with_audio("0", build_offer).await
    }

    async fn establish_with_audio(
        &mut self,
        expected_payload: &str,
        build_offer: impl FnOnce(u16) -> String,
    ) -> (UdpSocket, String) {
        let media = socket().await;
        self.send(
            "INVITE",
            1,
            &build_offer(media.local_addr().unwrap().port()),
        )
        .await;
        let answer = self.final_response("1 INVITE", 200).await;
        self.to = header(&answer, "To").unwrap().to_owned();
        assert!(self.to.contains(";tag="), "missing dialog tag");
        let contact = header(&answer, "Contact").unwrap();
        self.target = contact
            .trim_start_matches('<')
            .split('>')
            .next()
            .unwrap()
            .to_owned();
        let (_, sdp) = answer.split_once("\r\n\r\n").unwrap();
        assert!(sdp.lines().any(|line| line == "c=IN IP4 127.0.0.1"));
        let audio = sdp
            .lines()
            .find_map(|line| line.strip_prefix("m=audio "))
            .unwrap();
        let mut fields = audio.split_whitespace();
        let rtp_port: u16 = fields.next().unwrap().parse().unwrap();
        assert_eq!(fields.next(), Some("RTP/AVP"));
        assert_eq!(fields.next(), Some(expected_payload));
        self.send("ACK", 1, "").await;
        media
            .connect((Ipv4Addr::LOCALHOST, rtp_port))
            .await
            .unwrap();
        (media, answer)
    }

    async fn acknowledge_bye(&self) {
        let mut buffer = [0; 8192];
        loop {
            let (used, source) = self.signaling.recv_from(&mut buffer).await.unwrap();
            assert_eq!(source, self.server);
            let request = std::str::from_utf8(&buffer[..used]).unwrap();
            if !request.starts_with("BYE ") {
                continue;
            }
            assert_eq!(
                request.lines().next().unwrap(),
                format!("BYE sip:caller@{} SIP/2.0", self.local)
            );
            assert_eq!(
                header(request, "Call-ID").unwrap(),
                format!("sip-test@{}", self.local)
            );
            assert!(header(request, "CSeq").unwrap().ends_with(" BYE"));
            assert!(header(request, "To").unwrap().contains(";tag=caller-tag"));
            assert_eq!(header(request, "From").unwrap(), self.to);
            let mut reply = String::from("SIP/2.0 200 OK\r\n");
            for name in ["Via", "From", "To", "Call-ID", "CSeq"] {
                reply.push_str(&format!("{name}: {}\r\n", header(request, name).unwrap()));
            }
            reply.push_str("Content-Length: 0\r\n\r\n");
            self.signaling
                .send_to(reply.as_bytes(), source)
                .await
                .unwrap();
            return;
        }
    }

    async fn final_response(&self, seq: &str, expected_code: u16) -> String {
        let mut buffer = [0; 8192];
        loop {
            let (used, source) = self.signaling.recv_from(&mut buffer).await.unwrap();
            assert_eq!(source, self.server);
            let reply = std::str::from_utf8(&buffer[..used]).unwrap();
            if header(reply, "CSeq") != Some(seq) {
                continue;
            }
            let status: u16 = reply.split_whitespace().nth(1).unwrap().parse().unwrap();
            if status >= 200 {
                assert_eq!(status, expected_code, "{reply}");
                return reply.to_owned();
            }
        }
    }
}

fn header<'a>(message: &'a str, name: &str) -> Option<&'a str> {
    message
        .lines()
        .take_while(|line| !line.is_empty())
        .find_map(|line| {
            let (key, value) = line.split_once(':')?;
            key.eq_ignore_ascii_case(name).then(|| value.trim())
        })
}

fn offer(port: u16, profile: &str) -> String {
    format!(
        "v=0\r\no=caller 1 1 IN IP4 127.0.0.1\r\ns=Pipecat SIP test\r\n\
         c=IN IP4 127.0.0.1\r\nt=0 0\r\nm=audio {port} {profile} 0\r\n\
         a=rtpmap:0 PCMU/8000\r\na=sendrecv\r\na=ptime:20\r\n"
    )
}

#[tokio::test]
async fn negotiated_dynamic_pcma_uses_offered_payload_and_alaw_silence() {
    let signaling = socket().await;
    let address = signaling.local_addr().unwrap();
    let session = run_sip_session(
        signaling,
        Ipv4Addr::LOCALHOST,
        vec![],
        SessionParams::default(),
    );
    let peer = async {
        let mut caller = Caller::new(address).await;
        let (media, answer) = caller
            .establish_with_audio("113", |port| {
                offer(port, "RTP/AVP")
                    .replace("RTP/AVP 0", "RTP/AVP 113 0")
                    .replace("a=rtpmap:0", "a=rtpmap:113 pcma/8000/1\r\na=rtpmap:0")
            })
            .await;
        assert!(answer.lines().any(|line| line == "a=rtpmap:113 PCMA/8000"));
        assert!(!answer.contains("PCMU"));
        let mut packet = [0; 512];
        let n = media.recv(&mut packet).await.unwrap();
        assert_eq!(n, 172);
        assert_eq!(packet[1] & 0x7f, 113);
        assert_eq!(&packet[12..n], &[0xd5; 160]);
        caller.send("BYE", 2, "").await;
        caller.final_response("2 BYE", 200).await;
    };
    let (result, ()) = timeout(Duration::from_secs(5), async {
        tokio::join!(session, peer)
    })
    .await
    .unwrap();
    result.unwrap();
}

#[tokio::test]
async fn secure_only_offer_gets_488() {
    let signaling = socket().await;
    let caller = Caller::new(signaling.local_addr().unwrap()).await;
    let media = socket().await;
    let session = run_sip_session(
        signaling,
        Ipv4Addr::LOCALHOST,
        Vec::new(),
        SessionParams::default(),
    );
    let rejection = async {
        caller
            .send(
                "INVITE",
                1,
                &offer(media.local_addr().unwrap().port(), "RTP/SAVP"),
            )
            .await;
        caller.final_response("1 INVITE", 488).await
    };
    tokio::pin!(rejection);
    // A single-call listener may return after rejecting, or keep serving.
    // In either case the peer must receive the negative final response.
    timeout(Duration::from_secs(5), async {
        tokio::select! {
            _ = &mut rejection => {}
            _ = session => { rejection.await; }
        }
    })
    .await
    .expect("secure-only offer did not receive 488");
}

async fn send_tone_packet(media: &UdpSocket, seq: u16) -> std::io::Result<usize> {
    let offset = usize::from(seq) * PACKET_SAMPLES;
    let mut packet = vec![0x80, if seq == 0 { 0x80 } else { 0 }];
    packet.extend_from_slice(&seq.to_be_bytes());
    packet.extend_from_slice(&(offset as u32).to_be_bytes());
    packet.extend_from_slice(&0x1234_5678_u32.to_be_bytes());
    packet.extend(pcm_to_ulaw(&tone(440.0, offset, PACKET_SAMPLES)).unwrap());
    media.send(&packet).await
}

fn decode_pcmu_rtp(packet: &[u8]) -> Vec<u8> {
    assert!(packet.len() >= 12, "truncated RTP header");
    assert_eq!(packet[0] >> 6, 2);
    assert_eq!(packet[1] & 0x7f, 0, "expected static PCMU payload");
    let mut start = 12 + 4 * usize::from(packet[0] & 0xf);
    if packet[0] & 0x10 != 0 {
        let words = u16::from_be_bytes(packet[start + 2..start + 4].try_into().unwrap());
        start += 4 + 4 * usize::from(words);
    }
    let padding = if packet[0] & 0x20 != 0 {
        usize::from(packet[packet.len() - 1])
    } else {
        0
    };
    ulaw_to_pcm(&packet[start..packet.len() - padding])
}

async fn exchange_rtp(media: &UdpSocket, caller: &Caller) {
    let mut ticks = interval(Duration::from_millis(20));
    ticks.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut packet = [0; 2048];
    let mut buffer = Vec::new();
    let mut matches = 0;
    let mut seq = 0u16;
    let mut duplicate_ack_sent = false;
    let exchange = async {
        while matches < 3 || seq < 20 {
            tokio::select! {
                _ = ticks.tick() => {
                    send_tone_packet(media, seq).await.unwrap();
                    seq = seq.wrapping_add(1);
                }
                received = media.recv(&mut packet) => {
                    let used = received.unwrap();
                    let pcm = decode_pcmu_rtp(&packet[..used]);
                    matches += matching_windows(&mut buffer, &pcm, 880.0);
                    if matches > 0 && !duplicate_ack_sent {
                        // Media proves the initial ACK already confirmed the dialog.
                        caller.send("ACK", 1, "").await;
                        duplicate_ack_sent = true;
                    }
                }
            }
        }
    };
    if timeout(Duration::from_secs(7), exchange).await.is_err() {
        panic!(
            "RTP media deadline after sending {seq} packets and verifying {matches} return windows"
        );
    }
}

#[tokio::test]
async fn pcmu_call_exchanges_distinct_tones_and_hangs_up() {
    exercise_call(
        Duration::from_secs(20),
        Hangup::Caller,
        "",
        |server| async move {
            let mut caller = Caller::new(server).await;
            let media = timeout(Duration::from_secs(5), caller.establish())
                .await
                .expect("INVITE/200/ACK negotiation timed out");
            exchange_rtp(&media, &caller).await;
            // The peer may release RTP before sending its signaling BYE.
            drop(media);
            let mut signaling = [0; 2048];
            assert!(
                timeout(
                    Duration::from_millis(120),
                    caller.signaling.recv_from(&mut signaling),
                )
                .await
                .is_err(),
                "closing the peer RTP port ended the confirmed SIP dialog"
            );
            caller.send("BYE", 2, "").await;
            timeout(Duration::from_secs(3), caller.final_response("2 BYE", 200))
                .await
                .expect("caller BYE did not receive 200");
        },
    )
    .await;
}

#[tokio::test]
async fn pipeline_end_hangs_up_established_call() {
    exercise_call(
        Duration::from_secs(10),
        Hangup::Pipeline,
        "",
        |server| async move {
            let mut caller = Caller::new(server).await;
            let media = caller.establish().await;
            let send_audio = async {
                let mut seq = 0u16;
                let mut ticks = interval(Duration::from_millis(20));
                ticks.set_missed_tick_behavior(MissedTickBehavior::Delay);
                loop {
                    ticks.tick().await;
                    match send_tone_packet(&media, seq).await {
                        Ok(_) => seq = seq.wrapping_add(1),
                        // The media socket may close before the SIP request arrives.
                        Err(err) if err.kind() == std::io::ErrorKind::ConnectionRefused => return,
                        Err(err) => panic!("RTP send failed: {err}"),
                    }
                }
            };
            let bye = caller.acknowledge_bye();
            tokio::pin!(bye);
            tokio::select! {
                () = &mut bye => {}
                () = send_audio => bye.await,
            }
        },
    )
    .await;
}

#[tokio::test]
#[ignore = "requires python3 with pipecat-ai[sip]==1.18.0"]
async fn official_python_sip_peer() {
    run_official_audio_peer("pcmu").await;
}

#[tokio::test]
#[ignore = "requires python3 with pipecat-ai[sip]==1.18.0"]
async fn official_python_alaw_sip_peer() {
    run_official_audio_peer("pcma").await;
}

async fn run_official_audio_peer(codec: &'static str) {
    exercise_call(
        Duration::from_secs(40),
        Hangup::Caller,
        "5#",
        move |server| async move {
            let script = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/upstream_sip_peer.py");
            let output = tokio::process::Command::new("python3")
                .arg(script)
                .arg(server.port().to_string())
                .arg(format!("--codec={codec}"))
                .kill_on_drop(true)
                .output()
                .await
                .expect("launch official Python SIP caller");
            let stdout = String::from_utf8_lossy(&output.stdout);
            assert!(
                output.status.success(),
                "Python SIP caller failed\n{stdout}\n{}",
                String::from_utf8_lossy(&output.stderr)
            );
            let result = stdout
                .lines()
                .rev()
                .find_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
                .expect("Python SIP caller JSON result");
            assert_eq!(result["status"], "ok");
            assert_eq!(result["codec"], codec);
            assert_eq!(result["closed"], true);
            assert_eq!(result["received_digits"], "*9");
            assert_eq!(result["sent_hz"], 440);
            assert_eq!(result["received_hz"], 880);
            assert!(result["tx_samples"].as_u64().unwrap() >= 4000);
            assert!(result["validated_windows"].as_u64().unwrap() >= 3);
        },
    )
    .await;
}

struct Registrar {
    socket: UdpSocket,
    call_id: Option<String>,
    last_sequence: u32,
    client: SocketAddr,
}

impl Registrar {
    async fn request(&mut self, expires: u32) -> String {
        let mut buffer = [0; 8192];
        let (size, source) = self.socket.recv_from(&mut buffer).await.unwrap();
        assert_eq!(source, self.client);
        let request = std::str::from_utf8(&buffer[..size]).unwrap();
        assert_eq!(
            request.lines().next(),
            Some("REGISTER sip:sip.example SIP/2.0")
        );
        assert_eq!(header(request, "Expires").unwrap(), expires.to_string());
        assert!(header(request, "To")
            .unwrap()
            .contains("sip:bot@sip.example"));
        assert!(header(request, "Contact")
            .unwrap()
            .contains(&format!("sip:bot@{}", self.client)));
        assert_eq!(
            header(request, "Call-ID"),
            Some(
                self.call_id
                    .get_or_insert_with(|| header(request, "Call-ID").unwrap().to_owned())
                    .as_str()
            )
        );
        let sequence: u32 = header(request, "CSeq")
            .unwrap()
            .strip_suffix(" REGISTER")
            .unwrap()
            .parse()
            .unwrap();
        assert!(sequence > self.last_sequence);
        self.last_sequence = sequence;
        request.to_owned()
    }

    async fn reply(&self, request: &str, status: &str, extra: &str) {
        let mut response = format!("SIP/2.0 {status}\r\n");
        for name in ["Via", "From", "To", "Call-ID", "CSeq"] {
            let value = header(request, name).unwrap();
            let tag = if name == "To" { ";tag=registrar" } else { "" };
            response.push_str(&format!("{name}: {value}{tag}\r\n"));
        }
        response.push_str(extra);
        response.push_str("Content-Length: 0\r\n\r\n");
        self.socket
            .send_to(response.as_bytes(), self.client)
            .await
            .unwrap();
    }

    async fn binding(&mut self, requested: u32, granted: u32) {
        let initial = self.request(requested).await;
        assert!(header(&initial, "Authorization").is_none());
        self.reply(&initial, "401 Unauthorized", "WWW-Authenticate: Digest realm=\"sip.example\", nonce=\"unit-test-nonce\", algorithm=MD5\r\n").await;
        let request = self.request(requested).await;
        let digest =
            rsipstack::sip::typed::Authorization::parse(header(&request, "Authorization").unwrap())
                .unwrap();
        assert_eq!(digest.username, "bot-auth");
        assert_eq!(digest.uri.to_string(), "sip:sip.example");
        // Independently calculated from bot-auth:sip.example:test-password,
        // unit-test-nonce, and REGISTER:sip:sip.example.
        assert_eq!(digest.response, "37a75f38e97c57a1c5d12dfabd059f85");
        let contact = header(&request, "Contact").unwrap();
        self.reply(
            &request,
            "200 OK",
            &format!("Contact: {contact};expires={granted}\r\n"),
        )
        .await;
    }
}

async fn registration_fixture() -> (UdpSocket, Registrar, SipRegistration) {
    let signaling = socket().await;
    let client = signaling.local_addr().unwrap();
    let registrar = Registrar {
        socket: socket().await,
        call_id: None,
        last_sequence: 0,
        client,
    };
    let SocketAddr::V4(proxy) = registrar.socket.local_addr().unwrap() else {
        unreachable!()
    };
    let mut account = SipRegistration::new(proxy, "bot", "sip.example", "test-password");
    account.auth_user = Some("bot-auth".into());
    (signaling, registrar, account)
}

#[tokio::test]
async fn registered_account_authenticates_refreshes_accepts_call_and_unregisters() {
    let (signaling, mut registrar, account) = registration_fixture().await;
    let service = run_registered_sip_session(
        signaling,
        account,
        vec![],
        SessionParams::default(),
        CancellationToken::new(),
    );
    let peer = async {
        registrar.binding(240, 1).await;
        // The one-second grant requires a refresh well before the requested lifetime.
        timeout(Duration::from_secs(3), registrar.binding(240, 120))
            .await
            .expect("registration did not refresh on granted lifetime");
        let mut caller = Caller::new(registrar.client).await;
        let media = caller.establish().await;
        let mut packet = [0; 2048];
        media.recv(&mut packet).await.unwrap();
        caller.send("BYE", 2, "").await;
        caller.final_response("2 BYE", 200).await;
        registrar.binding(0, 0).await;
    };
    let (result, ()) = timeout(Duration::from_secs(10), async {
        tokio::join!(service, peer)
    })
    .await
    .expect("registered call did not finish");
    result.unwrap();
}

#[tokio::test]
async fn cancelling_idle_registered_account_removes_its_binding() {
    let (signaling, mut registrar, account) = registration_fixture().await;
    let shutdown = CancellationToken::new();
    let service = run_registered_sip_session(
        signaling,
        account,
        vec![],
        SessionParams::default(),
        shutdown.clone(),
    );
    let peer = async {
        registrar.binding(240, 120).await;
        shutdown.cancel();
        registrar.binding(0, 0).await;
    };
    let (result, ()) = timeout(Duration::from_secs(5), async {
        tokio::join!(service, peer)
    })
    .await
    .expect("account did not unregister on shutdown");
    result.unwrap();
}

#[tokio::test]
async fn denied_registration_returns_permission_error() {
    let (signaling, mut registrar, account) = registration_fixture().await;
    let service = run_registered_sip_session(
        signaling,
        account,
        vec![],
        SessionParams::default(),
        CancellationToken::new(),
    );
    let denied = async {
        let request = registrar.request(240).await;
        registrar.reply(&request, "403 Forbidden", "").await;
    };
    let (result, ()) = timeout(Duration::from_secs(5), async {
        tokio::join!(service, denied)
    })
    .await
    .expect("refused registration did not finish");
    assert_eq!(
        result.unwrap_err().kind(),
        std::io::ErrorKind::PermissionDenied
    );
}

struct KeyListener {
    id: u64,
    name: &'static str,
    received: tokio::sync::mpsc::UnboundedSender<String>,
    play_keys: bool,
}

impl_processor!(KeyListener);

#[async_trait]
impl Processor for KeyListener {
    fn name(&self) -> &str {
        self.name
    }
    fn id(&self) -> u64 {
        self.id
    }
    async fn process(
        &mut self,
        frame: FrameEnum,
        direction: FrameDirection,
        ctx: &ProcessorContext,
    ) {
        match &frame {
            FrameEnum::InputDTMF(digit) => {
                self.received.send(digit.button.to_string()).unwrap();
                if self.play_keys {
                    for key in [KeypadEntry::Star, KeypadEntry::Nine, KeypadEntry::Star] {
                        ctx.send_downstream(OutputDTMFFrame::new(key).into());
                    }
                    let pcmu = (0..SPEECH_PACKETS)
                        .flat_map(|i| [0x80 + i; PACKET_SAMPLES])
                        .collect::<Vec<_>>();
                    ctx.send_downstream(
                        OutputAudioRawFrame::new(ulaw_to_pcm(&pcmu), 8000, 1).into(),
                    );
                }
            }
            FrameEnum::InputAudioRaw(_) => self.received.send("PCMU".into()).unwrap(),
            _ => {}
        }
        ctx.send(frame, direction);
    }
}

#[tokio::test]
async fn negotiated_rtp_events_produce_exactly_one_key_per_press() {
    let signaling = socket().await;
    let server = signaling.local_addr().unwrap();
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let listener = KeyListener {
        id: obj_id(),
        name: "DTMF listener",
        received: tx,
        play_keys: false,
    };
    let session = run_sip_session(
        signaling,
        Ipv4Addr::LOCALHOST,
        vec![Box::new(listener)],
        SessionParams::default(),
    );
    let peer = async {
        let mut caller = Caller::new(server).await;
        let (media, answer) = caller.establish_with(|port| {
            let mut offer = offer(port, "RTP/AVP").replace("RTP/AVP 0", "RTP/AVP 0 113 119");
            offer.push_str("a=rtpmap:113 telephone-event/48000\r\na=rtpmap:119 telephone-event/8000\r\na=fmtp:119 0-1,5,10-15\r\n");
            offer
        }).await;
        let audio = answer
            .lines()
            .find(|line| line.starts_with("m=audio "))
            .unwrap();
        assert!(audio.ends_with(" RTP/AVP 0 119"));
        assert!(answer.lines().any(|line| line == "a=fmtp:119 0,1,5,10,11"));
        for (seq, (pt, timestamp, payload)) in (1000u16..).zip([
            (113u8, 900u32, [1, 10, 0, 80]), // unnegotiated event rate/PT
            (119, 950, [7, 10, 0, 80]),      // outside negotiated fmtp
            (119, 1000, [5, 10, 0, 80]),
            (119, 1000, [5, 10, 0, 160]),
            (119, 1000, [5, 0x8a, 0, 240]),
            (119, 1000, [5, 0x8a, 0, 240]), // new sequence, redundant end
            (119, 2500, [11, 0x8a, 0, 240]), // only final report survived
            (119, 1000, [5, 0x8a, 0, 240]), // late end of previous digit
            (119, 4000, [5, 10, 0, 80]),    // same key, different press
            (0, 5000, [0xff; 4]),           // PCMU continues on its own payload type
        ]) {
            let mut datagram = vec![0x80, pt];
            datagram.extend_from_slice(&seq.to_be_bytes());
            datagram.extend_from_slice(&timestamp.to_be_bytes());
            datagram.extend_from_slice(&123u32.to_be_bytes());
            datagram.extend_from_slice(&payload);
            media.send(&datagram).await.unwrap();
        }
        for expected in ["5", "#", "5", "PCMU"] {
            assert_eq!(rx.recv().await.as_deref(), Some(expected));
        }
        caller.send("BYE", 2, "").await;
        caller.final_response("2 BYE", 200).await;
    };
    let (result, ()) = timeout(Duration::from_secs(7), async {
        tokio::join!(session, peer)
    })
    .await
    .expect("DTMF call did not finish");
    result.unwrap();
    assert!(
        rx.try_recv().is_err(),
        "unexpected extra input after final PCMU frame"
    );
}

// One second of known PCM lets the peer detect duplicated, skipped or
// reordered samples while telephone events share the same RTP clock.
const SPEECH_PACKETS: u8 = 50;

#[derive(Default)]
struct Press {
    timestamp: u32,
    duration: u16,
    end_reports: u8,
}

#[tokio::test]
async fn outbound_keypad_preserves_pcm_clock_and_repeats_each_end_three_times() {
    const PT: u8 = 119;
    let socket = socket().await;
    let server = socket.local_addr().unwrap();
    let (received, mut keys) = tokio::sync::mpsc::unbounded_channel();
    let listener = KeyListener {
        id: obj_id(),
        name: "Key sender",
        received,
        play_keys: true,
    };
    let session = run_sip_session(
        socket,
        Ipv4Addr::LOCALHOST,
        vec![Box::new(listener)],
        SessionParams::default(),
    );
    let peer = async {
        let mut caller = Caller::new(server).await;
        let (media, answer) = caller
            .establish_with(|port| {
                let mut sdp = offer(port, "RTP/AVP").replace("RTP/AVP 0", "RTP/AVP 0 119");
                sdp.push_str("a=rtpmap:119 telephone-event/8000\r\na=fmtp:119 5,10\r\n");
                sdp
            })
            .await;
        assert!(answer.lines().any(|line| line == "a=fmtp:119 5,10"));
        // On this input key the application requests *, 9, * and one second of PCM.
        let started = tokio::time::Instant::now();
        media
            .send(&[
                0x80,
                PT | 0x80,
                0,
                1,
                0,
                0,
                0,
                1,
                1,
                2,
                3,
                4,
                5,
                0x8a,
                0,
                160,
            ])
            .await
            .unwrap();
        let mut previous_seq: Option<u16> = None;
        let mut previous_audio_ts: Option<u32> = None;
        let mut first_audio_ts = None;
        let mut ssrc = None;
        let mut speech_count = 0;
        let mut presses: Vec<Press> = Vec::new();
        let mut data = [0; 2048];
        loop {
            let len = media.recv(&mut data).await.unwrap();
            assert!(len >= 12);
            assert_eq!(data[0], 0x80);
            let seq = u16::from_be_bytes([data[2], data[3]]);
            let ts = u32::from_be_bytes(data[4..8].try_into().unwrap());
            let source = u32::from_be_bytes(data[8..12].try_into().unwrap());
            assert_eq!(*ssrc.get_or_insert(source), source);
            if let Some(last) = previous_seq.replace(seq) {
                assert_eq!(
                    seq,
                    last.wrapping_add(1),
                    "gap between audio and event RTP packets"
                );
            }
            let marker = data[1] & 0x80 != 0;
            let payload = &data[12..len];
            match data[1] & 0x7f {
                0 => {
                    assert_eq!(payload.len(), PACKET_SAMPLES);
                    first_audio_ts.get_or_insert(ts);
                    if let Some(last) = previous_audio_ts.replace(ts) {
                        assert_eq!(ts, last.wrapping_add(PACKET_SAMPLES as u32));
                    }
                    if !payload.iter().all(|&b| b == 0xff) {
                        assert!(speech_count < SPEECH_PACKETS);
                        assert!(
                            payload.iter().all(|&b| b == 0x80 + speech_count),
                            "misordered PCMU payload"
                        );
                        speech_count += 1;
                    } else {
                        assert!(
                            speech_count == 0 || speech_count == SPEECH_PACKETS,
                            "silence inserted into PCM"
                        );
                    }
                }
                PT => {
                    assert_eq!(payload.len(), 4);
                    assert_eq!(payload[0], 10, "unnegotiated keypad event sent");
                    assert_eq!(payload[1] & 0x40, 0);
                    if marker {
                        assert!(presses.len() < 2);
                        if let Some(previous) = presses.last() {
                            assert_eq!(previous.end_reports, 3);
                            assert!(
                                ts.wrapping_sub(previous.timestamp) >= u32::from(previous.duration)
                            );
                        }
                        presses.push(Press {
                            timestamp: ts,
                            ..Default::default()
                        });
                    }
                    let press = presses
                        .last_mut()
                        .expect("each press starts with the RTP marker");
                    assert_eq!(
                        press.timestamp, ts,
                        "event timestamp changed within a press"
                    );
                    let duration = u16::from_be_bytes([payload[2], payload[3]]);
                    assert!(duration >= press.duration && duration > 0);
                    if payload[1] & 0x80 == 0 {
                        assert_eq!(press.end_reports, 0);
                        assert!(duration > press.duration);
                    } else {
                        if press.end_reports > 0 {
                            assert_eq!(duration, press.duration);
                        }
                        press.end_reports += 1;
                        assert!(press.end_reports <= 3);
                    }
                    press.duration = duration;
                }
                pt => panic!("unnegotiated RTP PT {pt}"),
            }
            if speech_count == SPEECH_PACKETS && presses.len() == 2 && presses[1].end_reports == 3 {
                break;
            }
        }
        assert!(
            started.elapsed() >= Duration::from_millis(800),
            "PCM was emitted in a burst"
        );
        let base = first_audio_ts.unwrap();
        for press in presses {
            assert_eq!(
                press.timestamp.wrapping_sub(base) % PACKET_SAMPLES as u32,
                0
            );
        }
        assert_eq!(keys.recv().await.as_deref(), Some("5"));
        caller.send("BYE", 2, "").await;
        caller.final_response("2 BYE", 200).await;
    };
    let (result, ()) = timeout(Duration::from_secs(7), async {
        tokio::join!(session, peer)
    })
    .await
    .expect("outbound keypad call timed out");
    result.unwrap();
}

#[cfg(feature = "sip-tls")]
mod tls {
    use super::*;
    use pipecat::session::sip::{run_tls_sip_session, SipTlsConfig};
    use rustls::pki_types::{CertificateDer, ServerName};
    use std::io::Write;
    use std::path::Path;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    use tokio::net::{TcpListener, TcpStream};
    use tokio_rustls::TlsConnector;

    fn identity() -> rcgen::CertifiedKey {
        rcgen::generate_simple_self_signed(["127.0.0.1".into()]).unwrap()
    }

    fn config(identity: &rcgen::CertifiedKey) -> SipTlsConfig {
        SipTlsConfig::from_pem(
            identity.cert.pem().as_bytes(),
            identity.key_pair.serialize_pem().as_bytes(),
        )
        .unwrap()
    }

    async fn connect(
        address: SocketAddr,
        certificate: CertificateDer<'static>,
    ) -> std::io::Result<tokio_rustls::client::TlsStream<TcpStream>> {
        let mut roots = rustls::RootCertStore::empty();
        roots.add(certificate).unwrap();
        let client = rustls::ClientConfig::builder_with_provider(Arc::new(
            rustls::crypto::aws_lc_rs::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
        TlsConnector::from(Arc::new(client))
            .connect(
                ServerName::IpAddress(address.ip().into()),
                TcpStream::connect(address).await?,
            )
            .await
    }

    #[tokio::test]
    async fn trusted_tls_listener_serves_sip_after_an_untrusted_handshake() {
        let identity = identity();
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let address = listener.local_addr().unwrap();
        let shutdown = CancellationToken::new();
        let session = run_tls_sip_session(
            listener,
            Ipv4Addr::LOCALHOST,
            config(&identity),
            vec![],
            SessionParams::default(),
            shutdown.clone(),
        );
        let peer = async {
            let wrong = self::identity();
            assert!(connect(address, wrong.cert.der().clone()).await.is_err());
            let mut stream = connect(address, identity.cert.der().clone()).await.unwrap();
            let local = stream.get_ref().0.local_addr().unwrap();
            let request = format!("OPTIONS sips:rust@{address} SIP/2.0\r\nVia: SIP/2.0/TLS {local};branch=z9hG4bK-options\r\nFrom: <sips:test@{local}>;tag=test\r\nTo: <sips:rust@{address}>\r\nCall-ID: test-options@localhost\r\nMax-Forwards: 70\r\nCSeq: 1 OPTIONS\r\nContent-Length: 0\r\n\r\n");
            stream.write_all(request.as_bytes()).await.unwrap();
            let mut reply = String::new();
            BufReader::new(stream).read_line(&mut reply).await.unwrap();
            assert!(reply.starts_with("SIP/2.0 481 "), "{reply}");
            shutdown.cancel();
        };
        let (result, ()) = timeout(Duration::from_secs(5), async {
            tokio::join!(session, peer)
        })
        .await
        .expect("SIP/TLS exchange timed out");
        result.unwrap();
    }

    fn trusted_cert(identity: &rcgen::CertifiedKey) -> tempfile::NamedTempFile {
        let mut ca = tempfile::NamedTempFile::new().unwrap();
        ca.write_all(identity.cert.pem().as_bytes()).unwrap();
        ca
    }

    async fn python_tls(port: u16, ca: &Path, extra: &[&str]) -> serde_json::Value {
        let script = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/upstream_sip_peer.py");
        let output = tokio::process::Command::new("python3")
            .arg(script)
            .arg(port.to_string())
            .arg("--tls")
            .args(extra)
            .env("SIP_CA_FILE", ca)
            .kill_on_drop(true)
            .output()
            .await
            .unwrap();
        assert!(
            output.status.success(),
            "Python TLS peer: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8_lossy(&output.stdout)
            .lines()
            .rev()
            .find_map(|line| serde_json::from_str(line).ok())
            .expect("TLS peer result")
    }

    #[tokio::test]
    #[ignore = "requires python3 with pipecat-ai[sip]==1.18.0"]
    async fn official_python_tls_peer_checks_trust_and_exchanges_media() {
        exercise_official_tls_peer(PeerMode::ClearRtp).await;
    }

    #[cfg(feature = "sip-srtp")]
    #[tokio::test]
    #[ignore = "requires python3 with pipecat-ai[sip]==1.18.0"]
    async fn official_python_peer_exchanges_authenticated_srtp_audio_and_digits() {
        exercise_official_tls_peer(PeerMode::MutualTlsSrtp).await;
    }

    #[cfg(feature = "sip-srtp")]
    #[tokio::test]
    #[ignore = "requires python3 with pipecat-ai[sip]==1.18.0"]
    async fn official_python_peer_exchanges_srtp_with_server_only_tls() {
        exercise_official_tls_peer(PeerMode::ServerTlsSrtp).await;
    }

    #[derive(Clone, Copy, PartialEq)]
    enum PeerMode {
        ClearRtp,
        #[cfg(feature = "sip-srtp")]
        ServerTlsSrtp,
        #[cfg(feature = "sip-srtp")]
        MutualTlsSrtp,
    }

    async fn exercise_official_tls_peer(mode: PeerMode) {
        let identity = identity();
        let ca = trusted_cert(&identity);
        #[cfg(feature = "sip-srtp")]
        let chain = identity.cert.pem();
        #[cfg(feature = "sip-srtp")]
        let key = identity.key_pair.serialize_pem();
        #[cfg(feature = "sip-srtp")]
        let (tls, client_pem) = match mode {
            PeerMode::ClearRtp => (config(&identity), None),
            PeerMode::ServerTlsSrtp => (
                SipTlsConfig::from_sdes_pem(chain.as_bytes(), key.as_bytes()).unwrap(),
                None,
            ),
            PeerMode::MutualTlsSrtp => {
                let client = self::identity();
                let mut client_pem = trusted_cert(&client);
                client_pem
                    .write_all(client.key_pair.serialize_pem().as_bytes())
                    .unwrap();
                let tls = SipTlsConfig::from_sdes_pem_with_client_ca(
                    chain.as_bytes(),
                    key.as_bytes(),
                    client.cert.pem().as_bytes(),
                )
                .unwrap();
                (tls, Some(client_pem))
            }
        };
        #[cfg(not(feature = "sip-srtp"))]
        let tls = config(&identity);
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let verified = Arc::new(AtomicUsize::default());
        let digits = Arc::new(std::sync::Mutex::new(String::new()));
        let processor = ToneProcessor {
            digits: digits.clone(),
            verified: verified.clone(),
            id: obj_id(),
            name: "SIP TLS tone",
            hangup: Hangup::Caller,
            input: vec![],
            output_samples: 0,
        };
        let session = run_tls_sip_session(
            listener,
            Ipv4Addr::LOCALHOST,
            tls,
            vec![Box::new(processor)],
            SessionParams {
                enable_mute: false,
                ..Default::default()
            },
            CancellationToken::new(),
        );
        let peer = async {
            let success = match mode {
                PeerMode::ClearRtp => {
                    let unrelated = trusted_cert(&self::identity());
                    let rejection =
                        python_tls(port, unrelated.path(), &["--expect-rejection"]).await;
                    assert_eq!(rejection["status"], "rejected");
                    python_tls(port, ca.path(), &[]).await
                }
                #[cfg(feature = "sip-srtp")]
                PeerMode::ServerTlsSrtp => python_tls(port, ca.path(), &["--sdes"]).await,
                #[cfg(feature = "sip-srtp")]
                PeerMode::MutualTlsSrtp => {
                    let identity = format!(
                        "--sdes-identity={}",
                        client_pem.as_ref().unwrap().path().display()
                    );
                    python_tls(port, ca.path(), &[&identity]).await
                }
            };
            assert_eq!(success["encrypted"], mode != PeerMode::ClearRtp);
            assert_eq!(success["status"], "ok");
            assert_eq!(success["closed"], true);
            assert_eq!(success["received_digits"], "*9");
            assert!(success["validated_windows"].as_u64().unwrap() >= 3);
        };
        let (result, ()) = timeout(Duration::from_secs(40), async {
            tokio::join!(session, peer)
        })
        .await
        .expect("SIP/TLS peer timed out");
        result.unwrap();
        assert_eq!(&*digits.lock().unwrap(), "5#");
        assert!(verified.load(Ordering::Relaxed) >= 3);
    }
}

struct TransferProcessor {
    name: &'static str,
    id: u64,
    request: Option<FrameEnum>,
}
impl_processor!(TransferProcessor);

#[async_trait]
impl Processor for TransferProcessor {
    fn name(&self) -> &str {
        self.name
    }
    fn id(&self) -> u64 {
        self.id
    }

    async fn process(
        &mut self,
        frame: FrameEnum,
        direction: FrameDirection,
        ctx: &ProcessorContext,
    ) {
        if matches!(frame, FrameEnum::ClientConnected(_)) {
            if let Some(request) = self.request.take() {
                ctx.send_downstream(request);
            }
        }
        ctx.send(frame, direction);
    }
}

async fn transfer_session(
    target: &str,
) -> (
    SocketAddr,
    pipecat::session::sip::SipTransferReceipt,
    impl Future<Output = std::io::Result<()>>,
) {
    let socket = socket().await;
    let address = socket.local_addr().unwrap();
    let (frame, receipt) = pipecat::session::sip::blind_transfer(target).unwrap();
    (address, receipt, command_session(socket, frame))
}

async fn command_session(socket: UdpSocket, frame: FrameEnum) -> std::io::Result<()> {
    let processor = TransferProcessor {
        name: "transfer test",
        id: obj_id(),
        request: Some(frame),
    };
    run_sip_session(
        socket,
        Ipv4Addr::LOCALHOST,
        vec![Box::new(processor)],
        SessionParams::default(),
    )
    .await
}

impl Caller {
    async fn receive_refer(&self, target: &str) -> String {
        let mut buffer = [0; 8192];
        loop {
            let (len, source) = self.signaling.recv_from(&mut buffer).await.unwrap();
            assert_eq!(source, self.server);
            let request = std::str::from_utf8(&buffer[..len]).unwrap();
            if request.starts_with("REFER ") {
                assert_eq!(header(request, "From"), Some(self.to.as_str()));
                assert_eq!(header(request, "Refer-To").unwrap(), format!("<{target}>"));
                return request.to_owned();
            }
        }
    }

    async fn answer_refer(&self, request: &str, status: &str) {
        let mut message = format!("SIP/2.0 {status}\r\n");
        for key in ["Via", "From", "To", "Call-ID", "CSeq"] {
            message.push_str(&format!("{key}: {}\r\n", header(request, key).unwrap()));
        }
        message.push_str("Content-Length: 0\r\n\r\n");
        self.signaling
            .send_to(message.as_bytes(), self.server)
            .await
            .unwrap();
    }

    async fn notify_refer(
        &self,
        seq: u32,
        refer_id: u32,
        state: &str,
        fragment: &str,
        expected: u16,
    ) {
        let headers = format!("Event: refer;id={refer_id}\r\nSubscription-State: {state}\r\nContent-Type: message/sipfrag;version=2.0\r\n");
        self.send_with_headers("NOTIFY", seq, &headers, fragment)
            .await;
        self.final_response(&format!("{seq} NOTIFY"), expected)
            .await;
    }
}

#[tokio::test]
async fn refer_waits_for_matching_terminal_notify_before_hangup() {
    let target = "sip:operator@127.0.0.1";
    let (addr, receipt, session) = transfer_session(target).await;
    let peer = async {
        let mut caller = Caller::new(addr).await;
        let _media = caller.establish().await;
        let refer = caller.receive_refer(target).await;
        let id: u32 = header(&refer, "CSeq")
            .unwrap()
            .split_once(' ')
            .unwrap()
            .0
            .parse()
            .unwrap();
        caller
            .notify_refer(
                2,
                id.wrapping_add(1),
                "terminated",
                "SIP/2.0 200 OK\r\n",
                481,
            )
            .await;
        caller
            .notify_refer(3, id, "active", "SIP/2.0 100 Trying\r\n", 200)
            .await;
        // An in-dialog NOTIFY can arrive before the transaction response.
        caller
            .notify_refer(
                4,
                id,
                "terminated;reason=noresource",
                "SIP/2.0 200 OK\r\n",
                200,
            )
            .await;
        let mut receipt = Box::pin(receipt.wait());
        assert!(timeout(Duration::from_millis(40), &mut receipt)
            .await
            .is_err());
        caller.answer_refer(&refer, "202 Accepted").await;
        receipt.await.unwrap();
        caller.acknowledge_bye().await;
    };
    let (done, ()) = timeout(Duration::from_secs(6), async {
        tokio::join!(session, peer)
    })
    .await
    .unwrap();
    done.unwrap();
}

#[tokio::test]
async fn rejected_refer_or_failed_target_keeps_original_call() {
    let target = "sip:busy@127.0.0.1";
    for refused in [false, true] {
        let (addr, receipt, session) = transfer_session(target).await;
        let peer = async {
            let mut caller = Caller::new(addr).await;
            let media = caller.establish().await;
            let refer = caller.receive_refer(target).await;
            let id = header(&refer, "CSeq")
                .unwrap()
                .split_once(' ')
                .unwrap()
                .0
                .parse()
                .unwrap();
            let expected = if refused {
                caller.answer_refer(&refer, "403 Forbidden").await;
                "403"
            } else {
                caller.answer_refer(&refer, "202 Accepted").await;
                caller
                    .notify_refer(2, id, "terminated", "SIP/2.0 486 Busy Here\r\n", 200)
                    .await;
                "486"
            };
            assert!(receipt
                .wait()
                .await
                .unwrap_err()
                .to_string()
                .contains(expected));
            let mut rtp = [0; 512];
            assert_eq!(media.recv(&mut rtp).await.unwrap(), 172);
            caller.send("BYE", 3, "").await;
            caller.final_response("3 BYE", 200).await;
        };
        let (done, ()) = timeout(Duration::from_secs(6), async {
            tokio::join!(session, peer)
        })
        .await
        .unwrap();
        done.unwrap();
    }
}

#[tokio::test]
#[ignore = "requires pipecat-ai[sip]==1.18.0 and Baresip"]
async fn official_peer_transfers_to_second_rust_sip_session() {
    let target = socket().await;
    let target_port = target.local_addr().unwrap().port();
    let uri = format!("sip:operator@127.0.0.1:{target_port}");
    let (address, receipt, original) = transfer_session(&uri).await;
    let destination = run_sip_session(
        target,
        Ipv4Addr::LOCALHOST,
        Vec::new(),
        SessionParams::default(),
    );
    let peer = async {
        official_transfer_peer(address, target_port, "--transfer").await;
    };
    timeout(Duration::from_secs(20), async {
        let (leg1, leg2, result, ()) = tokio::join!(original, destination, receipt.wait(), peer);
        leg1.unwrap();
        leg2.unwrap();
        result.unwrap();
    })
    .await
    .expect("two-leg SIP transfer did not finish");
}

async fn official_transfer_peer(original: SocketAddr, target: u16, mode: &str) {
    let output = tokio::process::Command::new("python3")
        .arg(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/upstream_sip_peer.py"
        ))
        .args([
            original.port().to_string(),
            mode.to_owned(),
            target.to_string(),
        ])
        .kill_on_drop(true)
        .output()
        .await
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(String::from_utf8_lossy(&output.stdout).contains("replacement established"));
}

#[tokio::test]
async fn consultation_requires_peer_support_and_expires_with_call() {
    use pipecat::session::sip::{attended_transfer, consultation_dialog};
    for supported in [false, true] {
        let socket = socket().await;
        let mut caller = Caller::new(socket.local_addr().unwrap()).await;
        caller.supports_replaces = supported;
        let (frame, handle) = consultation_dialog();
        let peer = async {
            let _media = caller.establish().await;
            let result = handle.await;
            if !supported {
                assert_eq!(
                    result.as_ref().err().unwrap().kind(),
                    std::io::ErrorKind::Unsupported
                );
            } else {
                assert!(attended_transfer(result.as_ref().unwrap()).is_ok());
            }
            caller.send("BYE", 2, "").await;
            caller.final_response("2 BYE", 200).await;
            result.ok()
        };
        let (session, consultation) = timeout(Duration::from_secs(6), async {
            tokio::join!(command_session(socket, frame), peer)
        })
        .await
        .unwrap();
        session.unwrap();
        if let Some(handle) = consultation {
            assert_eq!(
                attended_transfer(&handle).err().unwrap().kind(),
                std::io::ErrorKind::NotConnected
            );
        }
    }
}

impl Caller {
    // Accept a new call only if it replaces the exact consultation dialog
    // seen on this socket. Release the old leg after acknowledging the new one.
    async fn accept_replacement(&mut self) {
        let _consult_media = self.establish().await;
        let media = socket().await;
        let tag = self.to.split_once(";tag=").unwrap().1;
        let consultation = format!("sip-test@{}", self.local);
        let replaces = format!("{consultation};to-tag=caller-tag;from-tag={tag}");
        let mut replacement = None;
        let mut confirmed = false;
        let mut consultation_closed = false;
        let mut replacement_closed = false;
        let mut buffer = [0; 8192];
        while !(consultation_closed && replacement_closed) {
            let (len, source) = self.signaling.recv_from(&mut buffer).await.unwrap();
            let request = std::str::from_utf8(&buffer[..len]).unwrap();
            let id = header(request, "Call-ID").unwrap();
            if source == self.server {
                if request.starts_with("SIP/2.0 200 ") && header(request, "CSeq") == Some("2 BYE") {
                    assert_eq!(id, consultation);
                    consultation_closed = true;
                }
                continue;
            }
            let mut body = String::new();
            let mut extra = String::new();
            let mut to = header(request, "To").unwrap().to_owned();
            if request.starts_with("INVITE ") {
                assert_ne!(id, consultation);
                assert_eq!(header(request, "Replaces"), Some(replaces.as_str()));
                replacement = Some(id.to_owned());
                to.push_str(";tag=replacement-target");
                body = offer(media.local_addr().unwrap().port(), "RTP/AVP");
                extra = format!(
                    "Contact: <sip:caller@{}>\r\nContent-Type: application/sdp\r\n",
                    self.local
                );
            } else if request.starts_with("ACK ") {
                assert_eq!(Some(id), replacement.as_deref());
                if !confirmed {
                    confirmed = true;
                    self.send("BYE", 2, "").await;
                }
                continue;
            } else if request.starts_with("BYE ") {
                assert!(confirmed);
                assert_eq!(Some(id), replacement.as_deref());
                replacement_closed = true;
            } else {
                continue;
            }
            let mut reply = String::from("SIP/2.0 200 OK\r\n");
            for key in ["Via", "From", "Call-ID", "CSeq"] {
                reply.push_str(&format!("{key}: {}\r\n", header(request, key).unwrap()));
            }
            reply.push_str(&format!(
                "To: {to}\r\n{extra}Content-Length: {}\r\n\r\n{body}",
                body.len()
            ));
            self.signaling
                .send_to(reply.as_bytes(), source)
                .await
                .unwrap();
        }
    }
}

#[tokio::test]
#[ignore = "requires pipecat-ai[sip]==1.18.0 and Baresip"]
async fn official_peer_replaces_confirmed_consultation_call() {
    use pipecat::session::sip::{attended_transfer, consultation_dialog};
    let consultation = socket().await;
    let original = socket().await;
    let original_address = original.local_addr().unwrap();
    let mut target = Caller::new(consultation.local_addr().unwrap()).await;
    target.supports_replaces = true;
    let target_port = target.local.port();
    let (frame, handle) = consultation_dialog();
    let transfer = async {
        let consultation = handle.await.unwrap();
        let (frame, receipt) = attended_transfer(&consultation).unwrap();
        let (session, result) = tokio::join!(command_session(original, frame), receipt.wait());
        session.unwrap();
        result.unwrap();
    };
    timeout(Duration::from_secs(20), async {
        let (consulted, (), (), ()) = tokio::join!(
            command_session(consultation, frame),
            transfer,
            target.accept_replacement(),
            official_transfer_peer(original_address, target_port, "--attended")
        );
        consulted.unwrap();
    })
    .await
    .expect("SIP attended transfer did not complete");
}

#[tokio::test]
async fn rejected_attended_transfer_preserves_both_calls() {
    use pipecat::session::sip::{attended_transfer, consultation_dialog};
    let consultation = socket().await;
    let original = socket().await;
    let mut target = Caller::new(consultation.local_addr().unwrap()).await;
    target.supports_replaces = true;
    let mut referee = Caller::new(original.local_addr().unwrap()).await;
    let (describe, handle) = consultation_dialog();
    let calls = async {
        let target_media = target.establish().await;
        let consultation = handle.await.unwrap();
        let (frame, receipt) = attended_transfer(&consultation).unwrap();
        let original_session = command_session(original, frame);
        let peer = async {
            let original_media = referee.establish().await;
            let local = target.local;
            let to = &target.to;
            let tag = to.split_once(";tag=").unwrap().1;
            let port = local.port();
            let uri = format!("sip:caller@{local}?Replaces=sip-test%40127.0.0.1%3A{port}%3Bto-tag%3Dcaller-tag%3Bfrom-tag%3D{tag}&Require=replaces");
            let refer = referee.receive_refer(&uri).await;
            referee.answer_refer(&refer, "403 Forbidden").await;
            assert!(receipt
                .wait()
                .await
                .unwrap_err()
                .to_string()
                .contains("403"));
            assert!(attended_transfer(&consultation).is_ok());
            let mut packet = [0; 512];
            assert_eq!(original_media.recv(&mut packet).await.unwrap(), 172);
            assert_eq!(target_media.recv(&mut packet).await.unwrap(), 172);
            target.send("BYE", 2, "").await;
            target.final_response("2 BYE", 200).await;
            referee.send("BYE", 2, "").await;
            referee.final_response("2 BYE", 200).await;
        };
        let (session, ()) = tokio::join!(original_session, peer);
        session.unwrap();
    };
    timeout(Duration::from_secs(6), async {
        let (session, ()) = tokio::join!(command_session(consultation, describe), calls);
        session.unwrap();
    })
    .await
    .unwrap();
}

struct AnsweringPeer {
    signaling: UdpSocket,
    local: SocketAddr,
}

impl AnsweringPeer {
    async fn new() -> Self {
        let signaling = socket().await;
        let local = signaling.local_addr().unwrap();
        Self { signaling, local }
    }

    async fn read(&self) -> (String, SocketAddr) {
        let mut bytes = [0; 8192];
        let (len, source) = self.signaling.recv_from(&mut bytes).await.unwrap();
        (
            std::str::from_utf8(&bytes[..len]).unwrap().to_owned(),
            source,
        )
    }

    async fn reply(&self, request: &str, destination: SocketAddr, status: &str, body: &str) {
        let mut message = format!("SIP/2.0 {status}\r\n");
        for name in ["Via", "From", "To", "Call-ID", "CSeq"] {
            let original = header(request, name).unwrap();
            let tag = if name == "To" && !original.contains(";tag=") {
                ";tag=consulted"
            } else {
                ""
            };
            message.push_str(&format!("{name}: {original}{tag}\r\n"));
        }
        message.push_str(&format!(
            "Contact: <sip:caller@{}>\r\nSupported: replaces\r\n",
            self.local
        ));
        if !body.is_empty() {
            message.push_str("Content-Type: application/sdp\r\n");
        }
        message.push_str(&format!("Content-Length: {}\r\n\r\n{body}", body.len()));
        self.signaling
            .send_to(message.as_bytes(), destination)
            .await
            .unwrap();
    }

    fn address(&self) -> std::net::SocketAddrV4 {
        let SocketAddr::V4(peer) = self.local else {
            unreachable!()
        };
        peer
    }
}

#[tokio::test]
async fn cancelled_outbound_consultation_sends_cancel_and_acknowledges_final() {
    use pipecat::session::sip::run_outbound_sip_session;
    let target = AnsweringPeer::new().await;
    let shutdown = CancellationToken::new();
    let session = run_outbound_sip_session(
        socket().await,
        target.address(),
        "sip:operator@example.invalid",
        vec![],
        SessionParams::default(),
        shutdown.clone(),
    );
    let peer = async {
        let (invite, src) = target.read().await;
        assert!(invite.starts_with("INVITE sip:operator@example.invalid SIP/2.0"));
        target.reply(&invite, src, "180 Ringing", "").await;
        shutdown.cancel();
        let (cancel, from) = target.read().await;
        assert_eq!(src, from);
        assert!(cancel.starts_with("CANCEL "));
        assert_eq!(header(&invite, "Call-ID"), header(&cancel, "Call-ID"));
        assert_eq!(header(&invite, "Via"), header(&cancel, "Via"));
        target.reply(&cancel, src, "200 OK", "").await;
        target
            .reply(&invite, src, "487 Request Terminated", "")
            .await;
        let (ack, _) = target.read().await;
        assert!(ack.starts_with("ACK "));
    };
    let (result, ()) = timeout(Duration::from_secs(6), async {
        tokio::join!(session, peer)
    })
    .await
    .unwrap();
    result.unwrap();
}

#[tokio::test]
async fn unsupported_outbound_answer_is_acked_and_released() {
    use pipecat::session::sip::run_outbound_sip_session;
    let target = AnsweringPeer::new().await;
    let session = run_outbound_sip_session(
        socket().await,
        target.address(),
        "sip:operator@example.invalid",
        vec![],
        SessionParams::default(),
        CancellationToken::new(),
    );
    let peer = async {
        let (invite, src) = target.read().await;
        // A success response establishes the SIP dialog even when its media is unusable.
        let answer = offer(49000, "RTP/AVP").replace("127.0.0.1", "127.0.0.2");
        target.reply(&invite, src, "200 OK", &answer).await;
        let (ack, _) = target.read().await;
        assert!(ack.starts_with("ACK "));
        let (bye, _) = target.read().await;
        assert!(bye.starts_with("BYE "));
        assert_eq!(header(&invite, "Call-ID"), header(&bye, "Call-ID"));
        target.reply(&bye, src, "200 OK", "").await;
    };
    let (result, ()) = timeout(Duration::from_secs(6), async {
        tokio::join!(session, peer)
    })
    .await
    .unwrap();
    assert_eq!(result.unwrap_err().kind(), std::io::ErrorKind::InvalidData);
}

#[tokio::test]
#[ignore = "requires pipecat-ai[sip]==1.18.0 and Baresip"]
async fn native_outbound_consultation_calls_official_python_callee() {
    use pipecat::session::sip::{attended_transfer, consultation_dialog, run_outbound_sip_session};
    use tokio::io::{AsyncBufReadExt, BufReader};
    let mut child = tokio::process::Command::new("python3")
        .arg(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/upstream_sip_peer.py"
        ))
        .arg("--callee")
        .stdout(std::process::Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    timeout(Duration::from_secs(20), async {
        let line = loop {
            let line = lines
                .next_line()
                .await
                .unwrap()
                .expect("SIP fixture exited before READY");
            if line.starts_with("READY ") {
                break line;
            }
        };
        let port: u16 = line.trim_start_matches("READY ").trim().parse().unwrap();
        let peer = std::net::SocketAddrV4::new(Ipv4Addr::LOCALHOST, port);
        let (describe, handle) = consultation_dialog();
        let (received, mut keys) = tokio::sync::mpsc::unbounded_channel();
        let processors: Vec<Box<dyn Processor>> = vec![
            Box::new(TransferProcessor {
                name: "consultation reference",
                id: obj_id(),
                request: Some(describe),
            }),
            Box::new(TransferProcessor {
                name: "keypad",
                id: obj_id(),
                request: Some(OutputDTMFFrame::new(KeypadEntry::Star).into()),
            }),
            Box::new(KeyListener {
                name: "received keys",
                id: obj_id(),
                received,
                play_keys: false,
            }),
        ];
        let shutdown = CancellationToken::new();
        let uri = format!("sip:callee@{peer}");
        let session = run_outbound_sip_session(
            socket().await,
            peer,
            &uri,
            processors,
            SessionParams::default(),
            shutdown.clone(),
        );
        let exchange = async {
            let reference = handle.await.unwrap();
            assert!(attended_transfer(&reference).is_ok());
            loop {
                if keys.recv().await.as_deref().expect("SIP pipeline closed") == "5" {
                    break;
                }
            }
            // InputDTMF is delivered at the start of a press. Let the official
            // sender finish the same event before BYE releases its call.
            assert_eq!(lines.next_line().await.unwrap().as_deref(), Some("SENT"));
            shutdown.cancel();
        };
        let (result, ()) = tokio::join!(session, exchange);
        result.unwrap();
        while let Some(line) = lines.next_line().await.unwrap() {
            if line.trim() == "DONE" {
                assert!(child.wait().await.unwrap().success());
                return;
            }
        }
        panic!("SIP callee did not complete");
    })
    .await
    .expect("official outbound consultation did not complete");
}

impl AnsweringPeer {
    async fn replace_outbound_consultation(&self) {
        let (consult, rust) = self.read().await;
        assert!(consult.starts_with("INVITE sip:operator@example.invalid "));
        let media = socket().await;
        let answer = offer(media.local_addr().unwrap().port(), "RTP/AVP");
        self.reply(&consult, rust, "200 OK", &answer).await;
        let (ack, source) = self.read().await;
        assert_eq!(source, rust);
        assert!(ack.starts_with("ACK "));
        let id = header(&consult, "Call-ID").unwrap();
        let rust_tag = header(&consult, "From")
            .unwrap()
            .split_once(";tag=")
            .unwrap()
            .1;
        let (replacement, referee) = self.read().await;
        assert_ne!(rust, referee);
        assert!(replacement.starts_with(&format!("INVITE sip:caller@{} ", self.local)));
        assert_ne!(header(&replacement, "Call-ID"), Some(id));
        assert_eq!(
            header(&replacement, "Replaces").unwrap(),
            format!("{id};to-tag=consulted;from-tag={rust_tag}")
        );
        self.reply(&replacement, referee, "200 OK", &answer).await;
        let (ack, source) = self.read().await;
        assert_eq!(source, referee);
        assert!(ack.starts_with("ACK "));
        // The target replaces the consultation after the new call is acknowledged.
        let target = header(&consult, "Contact")
            .unwrap()
            .trim_start_matches('<')
            .split('>')
            .next()
            .unwrap();
        let from = header(&consult, "To").unwrap();
        let to = header(&consult, "From").unwrap();
        let bye = format!("BYE {target} SIP/2.0\r\nVia: SIP/2.0/UDP {};branch=z9hG4bK-replaced;rport\r\nMax-Forwards: 70\r\nFrom: {from};tag=consulted\r\nTo: {to}\r\nCall-ID: {id}\r\nCSeq: 1 BYE\r\nContent-Length: 0\r\n\r\n", self.local);
        self.signaling.send_to(bye.as_bytes(), rust).await.unwrap();
        let (mut old_closed, mut new_closed) = (false, false);
        while !(old_closed && new_closed) {
            let (sip, source) = self.read().await;
            if source == rust {
                assert!(sip.starts_with("SIP/2.0 200 "));
                assert_eq!(header(&sip, "Call-ID"), Some(id));
                old_closed = true;
            } else if sip.starts_with("BYE ") {
                assert_eq!(source, referee);
                assert_eq!(header(&sip, "Call-ID"), header(&replacement, "Call-ID"));
                self.reply(&sip, referee, "200 OK", "").await;
                new_closed = true;
            }
        }
    }
}

#[tokio::test]
#[ignore = "requires pipecat-ai[sip]==1.18.0 and Baresip"]
async fn official_peer_replaces_an_outbound_consultation_dialog() {
    use pipecat::session::sip::{attended_transfer, consultation_dialog, run_outbound_sip_session};
    let target = AnsweringPeer::new().await;
    let original = socket().await;
    let address = original.local_addr().unwrap();
    let (describe, handle) = consultation_dialog();
    let pipeline = vec![Box::new(TransferProcessor {
        id: obj_id(),
        name: "outbound consultation",
        request: Some(describe),
    }) as Box<dyn Processor>];
    let consult = run_outbound_sip_session(
        socket().await,
        target.address(),
        "sip:operator@example.invalid",
        pipeline,
        SessionParams::default(),
        CancellationToken::new(),
    );
    let transfer = async {
        let (frame, receipt) = attended_transfer(&handle.await.unwrap()).unwrap();
        let (result, confirmed) = tokio::join!(command_session(original, frame), receipt.wait());
        result.unwrap();
        confirmed.unwrap();
    };
    timeout(Duration::from_secs(20), async {
        let (consult, (), (), ()) = tokio::join!(
            consult,
            transfer,
            target.replace_outbound_consultation(),
            official_transfer_peer(address, target.local.port(), "--attended"),
        );
        consult.unwrap();
    })
    .await
    .expect("outbound attended transfer did not complete");
}
