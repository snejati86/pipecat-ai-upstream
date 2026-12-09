// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

#![cfg(feature = "moq")]

use std::f64::consts::TAU;
use std::net::{Ipv4Addr, SocketAddr};
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use pipecat::prelude::*;
use pipecat::session::moq::{
    run_moq_session, MoqClientParams, MoqServer, MoqServerTls, MoqSessionParams,
};
use serde::Deserialize;
use tokio::io::{AsyncBufReadExt, BufReader, Lines};
use tokio::process::{Child, ChildStdout, Command};
use tokio::time::timeout;

const INPUT_RATE: usize = 16_000;
const OUTPUT_RATE: usize = 24_000;
const WINDOW: usize = INPUT_RATE / 10;

#[derive(Default)]
struct Observations {
    tone_windows: AtomicUsize,
    ending: AtomicBool,
}

struct ToneBot {
    id: u64,
    name: &'static str,
    observed: Arc<Observations>,
    input: Vec<i16>,
    output_samples: usize,
}

impl_processor!(ToneBot);

impl ToneBot {
    fn receive(&mut self, pcm: &[u8]) {
        let (samples, remainder) = pcm.as_chunks::<2>();
        assert!(remainder.is_empty(), "incomplete PCM16 sample");
        self.input
            .extend(samples.iter().copied().map(i16::from_le_bytes));

        for window in self.input.as_chunks::<WINDOW>().0 {
            // Power at 440 Hz over a 100 ms window is independent of packet phase.
            let (mut real, mut imaginary, mut energy) = (0.0, 0.0, 0.0);
            for (i, sample) in window.iter().enumerate() {
                let phase = TAU * 440.0 * i as f64 / INPUT_RATE as f64;
                let value = f64::from(*sample);
                real += value * phase.cos();
                imaginary += value * phase.sin();
                energy += value * value;
            }
            let tone_energy = 2.0 * (real * real + imaginary * imaginary) / WINDOW as f64;
            if energy > 500.0_f64.powi(2) * WINDOW as f64 && tone_energy > 0.65 * energy {
                self.observed.tone_windows.fetch_add(1, Ordering::Relaxed);
            }
        }
        self.input.drain(..self.input.len() / WINDOW * WINDOW);
    }

    fn reply(&mut self, samples: usize) -> Vec<u8> {
        let mut stereo = Vec::with_capacity(samples * 4);
        for index in self.output_samples..self.output_samples + samples {
            let phase = TAU * 880.0 * index as f64 / OUTPUT_RATE as f64;
            let sample = ((12_000.0 * phase.sin()) as i16).to_le_bytes();
            stereo.extend_from_slice(&sample);
            stereo.extend_from_slice(&sample);
        }
        self.output_samples += samples;
        stereo
    }
}

#[async_trait]
impl Processor for ToneBot {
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
                assert_eq!(frame.audio.sample_rate, INPUT_RATE as u32);
                assert_eq!(frame.audio.num_channels, 1);
                self.receive(&frame.audio.audio);
                // Wait until the incoming tone is confirmed before sending anything.
                if self.observed.tone_windows.load(Ordering::Relaxed) >= 3 {
                    let samples = frame.audio.num_frames as usize * OUTPUT_RATE / INPUT_RATE;
                    let output = self.reply(samples);
                    ctx.send_downstream(
                        OutputAudioRawFrame::new(output, OUTPUT_RATE as u32, 2).into(),
                    );
                }
            }
            FrameEnum::End(end) => {
                self.observed.ending.store(true, Ordering::Relaxed);
                ctx.send(FrameEnum::End(end), direction);
            }
            other => ctx.send(other, direction),
        }
    }
}

#[derive(Deserialize)]
struct Address {
    url: String,
    fingerprint: String,
}

#[derive(Deserialize)]
struct PeerResult {
    version: String,
    received_880hz_windows: usize,
}

fn tone_pipeline(observed: &Arc<Observations>) -> (Vec<Box<dyn Processor>>, SessionParams) {
    let bot = ToneBot {
        id: obj_id(),
        name: "MoQ tone bot",
        observed: observed.clone(),
        input: Vec::new(),
        output_samples: 0,
    };
    let params = SessionParams {
        pipeline_sample_rate: INPUT_RATE as u32,
        enable_mute: false,
        ..SessionParams::default()
    };
    (vec![Box::new(bot)], params)
}

fn launch_peer(args: &[&str]) -> (Child, Lines<BufReader<ChildStdout>>) {
    let python = std::env::var_os("PIPECAT_MOQ_PYTHON").unwrap_or_else(|| "python3".into());
    let script = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/upstream_moq_peer.py");
    let mut peer = Command::new(python)
        .arg(script)
        .args(args)
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .expect("launch official Python MoQ peer");
    let stdout = peer.stdout.take().unwrap();
    (peer, BufReader::new(stdout).lines())
}

async fn verify_exchange(
    mut peer: Child,
    mut lines: Lines<BufReader<ChildStdout>>,
    observed: &Observations,
) {
    let result = lines
        .next_line()
        .await
        .unwrap()
        .expect("Python media verification result");
    assert!(
        peer.wait().await.unwrap().success(),
        "Python MoQ peer failed"
    );
    let result: PeerResult = serde_json::from_str(&result).expect("Python peer JSON result");
    assert_eq!(result.version, "2.4.0");
    assert!(result.received_880hz_windows >= 3, "missing Rust bot tone");
    assert!(
        observed.tone_windows.load(Ordering::Relaxed) >= 3,
        "missing Python user tone"
    );
    assert!(
        observed.ending.load(Ordering::Relaxed),
        "missing session-ending in pipeline"
    );
}

#[tokio::test]
#[ignore = "requires pipecat-ai[moq]==1.18.0 in PIPECAT_MOQ_PYTHON or python3"]
async fn official_python_moq_peer() {
    exercise_python_moq_peer(false).await;
}

#[tokio::test]
#[ignore = "requires pipecat-ai[moq]==1.18.0 in PIPECAT_MOQ_PYTHON or python3"]
async fn official_python_moq_peer_with_recovery_enabled() {
    exercise_python_moq_peer(true).await;
}

async fn exercise_python_moq_peer(reconnect: bool) {
    timeout(Duration::from_secs(45), async {
        let (peer, mut lines) = launch_peer(&[]);
        let first = lines
            .next_line()
            .await
            .unwrap()
            .expect("Python peer must bind a port");
        let address: Address =
            serde_json::from_str(&first).expect("peer listen address and TLS pin");
        let observed = Arc::new(Observations::default());
        let (processors, params) = tone_pipeline(&observed);
        let config = MoqClientParams {
            tls_fingerprints: vec![address.fingerprint],
            reconnect,
            ..Default::default()
        };
        run_moq_session(&address.url, config, processors, params)
            .await
            .expect("MoQ session must end cleanly when the Python peer disconnects");
        verify_exchange(peer, lines, &observed).await;
    })
    .await
    .expect("Rust and Python must complete the MoQ exchange");
}

#[tokio::test]
#[ignore = "requires pipecat-ai[moq]==1.18.0 in PIPECAT_MOQ_PYTHON or python3"]
async fn official_python_moq_client_and_unrelated_connection() {
    timeout(Duration::from_secs(45), async {
        let tls = || MoqServerTls::Generate("127.0.0.1".to_owned());
        let bind = SocketAddr::from((Ipv4Addr::LOCALHOST, 0));
        let server = MoqServer::bind(bind, tls())
            .await
            .expect("bind loopback MoQ server");
        let addr = server.local_addr();
        let url = format!("https://{addr}");
        let fingerprints = server.cert_fingerprints();
        let (peer, lines) = launch_peer(&["--url", &url, "--fingerprint", &fingerprints[0]]);
        let observed = Arc::new(Observations::default());
        let (processors, params) = tone_pipeline(&observed);
        server
            .run(MoqSessionParams::default(), processors, params)
            .await
            .expect("MoQ server must end cleanly on the real user's session-ending");
        // Rebind before waiting for Python: run() owns all accepted connections.
        let rebound = MoqServer::bind(addr, tls())
            .await
            .expect("release listen port on return");
        assert_eq!(rebound.local_addr(), addr);
        verify_exchange(peer, lines, &observed).await;
    })
    .await
    .expect("Rust server and Python client must complete the MoQ exchange");
}

#[tokio::test]
async fn invalid_tls_pin_is_rejected_before_dialing() {
    let config = MoqClientParams {
        tls_fingerprints: vec!["ab".into()],
        ..Default::default()
    };
    let error = tokio::spawn(run_moq_session(
        "https://127.0.0.1:0",
        config,
        Vec::new(),
        SessionParams::default(),
    ))
    .await
    .expect("MoQ session task")
    .expect_err("a one-byte certificate fingerprint must fail");
    assert!(error.to_string().contains("fingerprint"), "{error}");
}

#[tokio::test]
async fn recovery_rejects_a_wrong_server_pin_without_retrying() {
    let addr = SocketAddr::from((Ipv4Addr::LOCALHOST, 0));
    let server = MoqServer::bind(addr, MoqServerTls::Generate("127.0.0.1".into()))
        .await
        .unwrap();
    let url = format!("https://{}", server.local_addr());
    let server = tokio::spawn(server.run(
        MoqSessionParams::default(),
        Vec::new(),
        SessionParams::default(),
    ));
    let config = MoqClientParams {
        reconnect: true,
        tls_fingerprints: vec!["00".repeat(32)],
        connection_timeout: Duration::from_secs(20),
        ..Default::default()
    };
    let failure = timeout(
        Duration::from_secs(5),
        run_moq_session(&url, config, Vec::new(), SessionParams::default()),
    )
    .await
    .expect("a TLS refusal is terminal")
    .expect_err("the client must reject an untrusted pin");
    assert!(failure.to_string().contains("fingerprint"), "{failure}");
    server.abort();
    let _ = server.await;
}

fn client_identity(
    directory: &std::path::Path,
    name: &str,
) -> (pipecat::session::moq::MoqClientIdentity, String) {
    let generated = rcgen::generate_simple_self_signed([name.to_owned()]).unwrap();
    let cert = directory.join(format!("{name}.pem"));
    let key = directory.join(format!("{name}.key"));
    std::fs::write(&cert, generated.cert.pem()).unwrap();
    std::fs::write(&key, generated.key_pair.serialize_pem()).unwrap();
    let pin = moq_tokio::tls::PeerIdentity::from_chain(vec![generated.cert.der().clone()])
        .fingerprint()
        .unwrap();
    (pipecat::session::moq::MoqClientIdentity { cert, key }, pin)
}

async fn client_auth_relay(pins: &[&str]) -> moq_tokio::Listener {
    let peers = moq_tokio::tls::Peers::new();
    for pin in pins {
        peers.insert(pin).unwrap();
    }
    let mut relay = moq_tokio::listen::Config::default();
    relay.bind = Some(moq_tokio::listen::Bind::Addr(SocketAddr::from((
        Ipv4Addr::LOCALHOST,
        0,
    ))));
    relay.tls.generate.push("127.0.0.1".into());
    relay.tls.peers = Some(peers);
    relay
        .init(Default::default())
        .unwrap()
        .listen()
        .await
        .unwrap()
}

#[tokio::test]
#[ignore = "requires pipecat-ai[moq]==1.18.0 in PIPECAT_MOQ_PYTHON or python3"]
async fn official_peer_and_native_redial_use_client_certificates() {
    exercise_client_identity(true).await;
}

#[tokio::test]
#[ignore = "requires pipecat-ai[moq]==1.18.0 in PIPECAT_MOQ_PYTHON or python3"]
async fn official_peer_and_native_one_shot_use_client_certificates() {
    exercise_client_identity(false).await;
}

async fn exercise_client_identity(reconnect: bool) {
    timeout(Duration::from_secs(45), async {
        let tmp = tempfile::tempdir().unwrap();
        let (bot, bot_pin) = client_identity(tmp.path(), "rust-bot");
        let (user, user_pin) = client_identity(tmp.path(), "python-user");
        let mut relay = client_auth_relay(&[&bot_pin, &user_pin]).await;
        let url = format!("https://{}", relay.local_addr().unwrap());
        let server_pin = relay.certificates().fingerprints().remove(0);
        let bind = std::net::UdpSocket::bind((Ipv4Addr::LOCALHOST, 0))
            .unwrap()
            .local_addr()
            .unwrap();
        let (origin, driver) = moq_net::origin::Producer::new(Default::default());
        let driver = tokio::spawn(moq_net::time::run(driver));
        let stop = tokio_util::sync::CancellationToken::new();
        let done = stop.clone();
        let routes = tokio::spawn(async move {
            let mut sessions = tokio::task::JoinSet::new();
            let (mut bot_requests, mut user_requests) = (0, 0);
            loop {
                tokio::select! {
                    _ = done.cancelled() => break,
                    Some(joined) = sessions.join_next() => joined.unwrap(),
                    request = relay.accept() => {
                        let request = request.unwrap();
                        let identity = request.peer_identity().expect("TLS authenticated a client");
                        let pin = identity.fingerprint().unwrap();
                        if pin == bot_pin {
                            assert_eq!(request.remote_addr(), Some(bind), "fixed native UDP source");
                            bot_requests += 1;
                            if reconnect && bot_requests == 1 {
                                // A transient application refusal forces a new handshake.
                                request.reject(moq_tokio::server::Reject::App(503)).await.unwrap();
                                continue;
                            }
                        } else {
                            assert_eq!(pin, user_pin, "official Python client's TLS identity");
                            user_requests += 1;
                        }
                        let request = request.with_publisher(&origin).with_subscriber(origin.clone());
                        sessions.spawn(async move {
                            let connection = request.ok().await.unwrap();
                            let _ = connection.closed().await;
                        });
                    }
                }
            }
            (bot_requests, user_requests)
        });
        let (python, lines) = launch_peer(&[
            "--url", &url,
            "--fingerprint", &server_pin,
            "--client-cert", user.cert.to_str().unwrap(),
            "--client-key", user.key.to_str().unwrap(),
        ]);
        let observed = Arc::new(Observations::default());
        let (processors, params) = tone_pipeline(&observed);
        let config = MoqClientParams {
            tls_fingerprints: vec![server_pin],
            tls_identity: Some(bot),
            bind: Some(bind),
            reconnect,
            connection_timeout: Duration::from_secs(15),
            ..Default::default()
        };
        run_moq_session(&url, config, processors, params).await.unwrap();
        verify_exchange(python, lines, &observed).await;
        stop.cancel();
        let (bot, python) = routes.await.unwrap();
        assert_eq!(bot, if reconnect { 2 } else { 1 }, "native certificate and source bind verified on every dial");
        assert_eq!(python, 2, "Python observer and user both authenticated");
        driver.abort();
    }).await.expect("mutually authenticated relay exchange");
}

#[tokio::test]
async fn relay_requires_its_configured_client_identity() {
    let tmp = tempfile::tempdir().unwrap();
    let (_, trusted) = client_identity(tmp.path(), "trusted");
    let (untrusted, _) = client_identity(tmp.path(), "untrusted");
    let mut relay = client_auth_relay(&[&trusted]).await;
    let url = format!("https://{}", relay.local_addr().unwrap());
    let server_pin = relay.certificates().fingerprints().remove(0);
    for identity in [None, Some(untrusted)] {
        let config = MoqClientParams {
            tls_identity: identity,
            tls_fingerprints: vec![server_pin.clone()],
            connection_timeout: Duration::from_secs(3),
            ..Default::default()
        };
        tokio::select! {
            refusal = run_moq_session(&url, config, vec![], SessionParams::default()) => {
                let err = refusal.expect_err("unauthorized identity");
                assert!(err.downcast_ref::<tokio::time::error::Elapsed>().is_none(), "{err}");
            }
            _ = relay.accept() => panic!("client passed TLS authentication"),
        }
    }
}

struct InterruptionBot {
    id: u64,
    name: &'static str,
}
impl_processor!(InterruptionBot);

#[async_trait]
impl Processor for InterruptionBot {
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
        let FrameEnum::InputTransportMessage(input) = &frame else {
            ctx.send(frame, direction);
            return;
        };
        let Some(message) =
            pipecat::session::websocket::RtviClientMessage::from_message(&input.message)
        else {
            ctx.send(frame, direction);
            return;
        };
        match message.kind {
            mode @ ("regular" | "protected") => {
                // The reduced-rate protected source leaves a genuine resampler
                // tail even when the sender's last paced packet has expired.
                let rate: u32 = if mode == "protected" { 4_000 } else { 48_000 };
                let pcm = (0..rate * 3 / 5)
                    .flat_map(|sample| {
                        let phase = TAU * 880.0 * f64::from(sample) / f64::from(rate);
                        ((12_000.0 * phase.sin()) as i16).to_le_bytes()
                    })
                    .collect();
                if mode == "protected" {
                    let mut audio = TTSAudioRawFrame::new(pcm, rate, 1);
                    audio.interruptible = false;
                    ctx.send_downstream(audio.into());
                } else {
                    ctx.send_downstream(OutputAudioRawFrame::new(pcm, rate, 1).into());
                }
            }
            // The peer is subscribed and has observed media before it sends "cut".
            // No more application audio is emitted for the rest of the session.
            "cut" => ctx.send_downstream(InterruptionFrame::new().into()),
            other => panic!("unexpected cut-test command {other}"),
        }
    }
}

#[tokio::test]
#[ignore = "requires pipecat-ai[moq]==1.18.0 in PIPECAT_MOQ_PYTHON or python3"]
async fn official_python_moq_peer_receives_epoch_cut_without_new_speech() {
    for mode in ["regular", "protected"] {
        timeout(Duration::from_secs(30), async {
            let server = MoqServer::bind(
                SocketAddr::from((Ipv4Addr::LOCALHOST, 0)),
                MoqServerTls::Generate("127.0.0.1".into()),
            )
            .await
            .unwrap();
            let python = std::env::var_os("PIPECAT_MOQ_PYTHON").unwrap_or_else(|| "python3".into());
            let mut peer = Command::new(python)
                .arg(concat!(
                    env!("CARGO_MANIFEST_DIR"),
                    "/tests/upstream_moq_cut_peer.py"
                ))
                .arg(format!("https://{}", server.local_addr()))
                .arg(&server.cert_fingerprints()[0])
                .arg(mode)
                .kill_on_drop(true)
                .spawn()
                .expect("start official Python cut peer");
            let bot = InterruptionBot {
                id: obj_id(),
                name: "MoQ interruption bot",
            };
            let session = server.run(
                MoqSessionParams::default(),
                vec![Box::new(bot)],
                SessionParams::default(),
            );
            let verify_peer = async {
                assert!(
                    peer.wait().await.unwrap().success(),
                    "Python failed the {mode} cut"
                );
            };
            let (result, ()) = tokio::join!(session, verify_peer);
            result.expect("clean peer shutdown after cut");
        })
        .await
        .unwrap_or_else(|_| panic!("timed out in {mode} cut"));
    }
}

struct PreemptionBot {
    id: u64,
    name: &'static str,
}
impl_processor!(PreemptionBot);

impl PreemptionBot {
    const RATE: u32 = 48_000;

    fn tone(frequency: f64, samples: u32) -> Vec<u8> {
        (0..samples)
            .flat_map(|i| {
                let phase = TAU * frequency * f64::from(i) / f64::from(Self::RATE);
                ((12_000.0 * phase.sin()) as i16).to_le_bytes()
            })
            .collect()
    }
}

#[async_trait]
impl Processor for PreemptionBot {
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
        let FrameEnum::InputTransportMessage(input) = &frame else {
            ctx.send(frame, direction);
            return;
        };
        let Some(request) =
            pipecat::session::websocket::RtviClientMessage::from_message(&input.message)
        else {
            ctx.send(frame, direction);
            return;
        };
        match request.kind {
            mode @ ("regular" | "protected") => {
                // One source frame: split wire packets must not postpone the
                // interruption until the complete two-second utterance is sent.
                let mut pcm = Self::tone(440.0, Self::RATE * 3 / 2);
                pcm.extend(Self::tone(1320.0, Self::RATE / 2));
                let mut frame = TTSAudioRawFrame::new(pcm, Self::RATE, 1);
                frame.interruptible = mode == "regular";
                ctx.send_downstream(frame.into());
            }
            "cut" => {
                ctx.send_downstream(InterruptionFrame::new().into());
                let fresh = Self::tone(880.0, Self::RATE * 3 / 5);
                ctx.send_downstream(OutputAudioRawFrame::new(fresh, Self::RATE, 1).into());
                ctx.send_downstream(TTSStoppedFrame::new(None).into());
            }
            other => panic!("unexpected preemption test command {other}"),
        }
    }
}

#[tokio::test]
#[ignore = "requires pipecat-ai[moq]==1.18.0 in PIPECAT_MOQ_PYTHON or python3"]
async fn official_python_moq_peer_preempts_active_frame() {
    for mode in ["regular", "protected"] {
        timeout(Duration::from_secs(35), async {
            let server = MoqServer::bind(
                SocketAddr::from((Ipv4Addr::LOCALHOST, 0)),
                MoqServerTls::Generate("127.0.0.1".into()),
            )
            .await
            .unwrap();
            let python = std::env::var_os("PIPECAT_MOQ_PYTHON").unwrap_or_else(|| "python3".into());
            let mut peer = Command::new(python)
                .arg(concat!(
                    env!("CARGO_MANIFEST_DIR"),
                    "/tests/upstream_moq_preempt_peer.py"
                ))
                .arg(format!("https://{}", server.local_addr()))
                .arg(&server.cert_fingerprints()[0])
                .arg(mode)
                .kill_on_drop(true)
                .spawn()
                .expect("start official MoQ preemption peer");
            let bot = PreemptionBot {
                id: obj_id(),
                name: "MoQ preemption bot",
            };
            let session = server.run(
                MoqSessionParams::default(),
                vec![Box::new(bot)],
                SessionParams::default(),
            );
            let verify = async {
                assert!(
                    peer.wait().await.unwrap().success(),
                    "Python failed {mode} preemption"
                );
            };
            let (result, ()) = tokio::join!(session, verify);
            result.expect("clean peer shutdown after active frame preemption");
        })
        .await
        .unwrap_or_else(|_| panic!("timed out during {mode} preemption"));
    }
}
