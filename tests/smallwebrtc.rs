// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

#![cfg(feature = "smallwebrtc")]

use std::process::Stdio;
use std::time::Duration;

use pipecat::frames::OutputTransportMessageFrame;
use pipecat::prelude::*;
use pipecat::session::smallwebrtc::{
    run_smallwebrtc_session, SmallWebRtcIceCandidate, SmallWebRtcPeer,
};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::Command;

#[tokio::test]
async fn invalid_offer_returns_an_error() {
    let result = SmallWebRtcPeer::accept_offer("invalid SDP".into(), Default::default()).await;
    assert!(result.is_err());
}

#[tokio::test]
async fn answer_prefers_opus_for_a_standard_offer() {
    verify_audio_and_data_answer(false).await;
}

#[tokio::test]
async fn answer_negotiates_pcmu_for_a_pcmu_only_offer() {
    verify_audio_and_data_answer(true).await;
}

async fn verify_audio_and_data_answer(pcmu_only: bool) {
    use webrtc::api::{
        media_engine::{MediaEngine, MIME_TYPE_PCMU},
        APIBuilder,
    };
    use webrtc::rtp_transceiver::rtp_codec::{
        RTCRtpCodecCapability, RTCRtpCodecParameters, RTPCodecType,
    };
    use webrtc::sdp::description::session::SessionDescription;

    let mut media = MediaEngine::default();
    if pcmu_only {
        media
            .register_codec(
                RTCRtpCodecParameters {
                    capability: RTCRtpCodecCapability {
                        mime_type: MIME_TYPE_PCMU.to_owned(),
                        clock_rate: 8_000,
                        ..Default::default()
                    },
                    payload_type: 0,
                    ..Default::default()
                },
                RTPCodecType::Audio,
            )
            .unwrap();
    } else {
        media.register_default_codecs().unwrap();
    }
    let api = APIBuilder::new().with_media_engine(media).build();
    let client = api.new_peer_connection(Default::default()).await.unwrap();
    client
        .add_transceiver_from_kind(RTPCodecType::Audio, None)
        .await
        .unwrap();
    client.create_data_channel("app", None).await.unwrap();
    let offer = client.create_offer(None).await.unwrap();
    let (mut peer, answer) = SmallWebRtcPeer::accept_offer(offer.sdp, Default::default())
        .await
        .unwrap();
    assert_eq!(answer.r#type, "answer");
    assert!(!answer.pc_id.is_empty());
    let sdp =
        SessionDescription::unmarshal(&mut std::io::Cursor::new(answer.sdp.as_bytes())).unwrap();
    let audio = sdp
        .media_descriptions
        .iter()
        .find(|m| m.media_name.media == "audio")
        .unwrap();
    let payload = audio
        .media_name
        .formats
        .first()
        .unwrap()
        .parse::<u8>()
        .unwrap();
    let codec = sdp.get_codec_for_payload_type(payload).unwrap();
    if pcmu_only {
        assert_eq!(payload, 0);
        assert_eq!(
            (codec.name.to_lowercase().as_str(), codec.clock_rate),
            ("pcmu", 8_000)
        );
    } else {
        assert_eq!(
            (codec.name.to_lowercase().as_str(), codec.clock_rate),
            ("opus", 48_000)
        );
        assert_eq!(codec.encoding_parameters, "2");
    }
    assert!(audio.attribute("sendrecv").is_some());
    assert!(answer.sdp.contains("webrtc-datachannel"));
    peer.close().await.unwrap();
    client.close().await.unwrap();
}

struct Echo {
    id: u64,
    name: &'static str,
}

impl_processor!(Echo);

#[async_trait]
impl Processor for Echo {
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
            FrameEnum::InputAudioRaw(f) => {
                assert_eq!(f.audio.sample_rate, 24000);
                let stereo = pipecat::audio::utils::repeat_channels(&f.audio.audio, 2);
                ctx.send_downstream(TTSAudioRawFrame::new(stereo, 24000, 2).into());
            }
            FrameEnum::InputTransportMessage(f) => ctx.send_downstream(
                OutputTransportMessageFrame::new(serde_json::json!({"received": f.message})).into(),
            ),
            FrameEnum::RtviUiEvent(f) => ctx.send_downstream(
                OutputTransportMessageFrame::new(serde_json::json!({
                    "received": {"id": f.msg_id, "event": f.event, "payload": f.payload}
                }))
                .into(),
            ),
            other => ctx.send(other, direction),
        }
    }
}

/// The aiortc range used by pipecat-ai 1.18.0 is >=1.17,<2. With aiortc on
/// python3's path: cargo test --features smallwebrtc --test smallwebrtc -- --ignored
#[tokio::test]
#[ignore = "requires Python aiortc >=1.17,<2 on PATH"]
async fn aiortc_exchanges_real_media_and_data_with_a_rust_pipeline() {
    tokio::time::timeout(Duration::from_secs(45), live_session())
        .await
        .expect("WebRTC offer, session and shutdown should complete");
}

async fn live_session() {
    let mut client = Command::new("python3")
        .arg(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/smallwebrtc_peer.py"
        ))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut offers = BufReader::new(client.stdout.take().unwrap()).lines();
    let offer: serde_json::Value =
        serde_json::from_str(&offers.next_line().await.unwrap().unwrap()).unwrap();
    assert_eq!(offer["type"], "offer");
    assert!(!offer["sdp"].as_str().unwrap().contains("a=candidate:"));
    let (peer, answer) = SmallWebRtcPeer::accept_offer(
        offer["sdp"].as_str().unwrap().to_owned(),
        Default::default(),
    )
    .await
    .unwrap();

    let mut input = client.stdin.take().unwrap();
    input
        .write_all(&serde_json::to_vec(&answer).unwrap())
        .await
        .unwrap();
    input.write_all(b"\n").await.unwrap();
    input.shutdown().await.unwrap();
    let processors: Vec<Box<dyn Processor>> = vec![Box::new(Echo {
        id: obj_id(),
        name: "Echo",
    })];
    let settings = SessionParams {
        enable_mute: false,
        pipeline_sample_rate: 24_000,
        ..Default::default()
    };
    #[derive(serde::Deserialize)]
    struct Patch {
        pc_id: String,
        candidates: Vec<SmallWebRtcIceCandidate>,
    }
    let signaling = peer.signaling();
    let deliver_candidates = async {
        let patch: Patch =
            serde_json::from_str(&offers.next_line().await.unwrap().unwrap()).unwrap();
        assert_eq!(patch.pc_id, answer.pc_id);
        assert!(!patch.candidates.is_empty());
        for candidate in patch.candidates {
            signaling.add_ice_candidate(candidate).await.unwrap();
        }
    };
    let (result, ()) = tokio::join!(
        run_smallwebrtc_session(peer, processors, settings),
        deliver_candidates
    );
    result.unwrap();
    assert!(client.wait().await.unwrap().success());
}

#[cfg(feature = "runner")]
mod http {
    use super::*;
    use axum::Router;
    use pipecat::session::runner::{
        smallwebrtc_router, smallwebrtc_router_with_rtvi, SmallWebRtcSessionInfo,
    };
    use reqwest::StatusCode;
    use serde_json::{json, Value};
    use tokio::net::TcpListener;

    async fn serve(router: Router) -> (String, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            axum::serve(listener, router).await.unwrap();
        });
        (url, server)
    }

    #[tokio::test]
    async fn status_and_signaling_errors() {
        let (base, server) = serve(smallwebrtc_router(Default::default(), 1, |_| {
            panic!("invalid offers must not start a pipeline")
        }))
        .await;
        let http = reqwest::Client::new();
        let status: Value = http
            .get(format!("{base}/status"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(status, json!({"status": "ready", "transports": ["webrtc"]}));
        let url = format!("{base}/api/offer");
        let cases = [
            (
                json!({"type": "answer", "sdp": ""}),
                StatusCode::BAD_REQUEST,
            ),
            (
                json!({"type": "offer", "sdp": "malformed"}),
                StatusCode::BAD_REQUEST,
            ),
            (
                json!({"type": "offer", "sdp": "", "restart_pc": true}),
                StatusCode::BAD_REQUEST,
            ),
        ];
        for (offer, expected) in cases {
            assert_eq!(
                http.post(&url).json(&offer).send().await.unwrap().status(),
                expected
            );
        }
        let missing = json!({"pc_id":"missing","candidates":[]});
        let res = http.patch(&url).json(&missing).send().await.unwrap();
        assert_eq!(res.status(), StatusCode::NOT_FOUND);
        assert_eq!(
            res.json::<Value>().await.unwrap()["detail"],
            "Peer connection not found"
        );
        server.abort();
    }

    #[tokio::test]
    #[ignore = "requires Python aiortc >=1.17,<2 on PATH"]
    async fn aiortc_signals_via_http_routes() {
        let (started, mut peers) = tokio::sync::mpsc::unbounded_channel();
        let router = smallwebrtc_router_with_rtvi(
            Default::default(),
            1,
            Default::default(),
            move |info: SmallWebRtcSessionInfo| {
                started.send(info).unwrap();
                let processors: Vec<Box<dyn Processor>> = vec![Box::new(Echo {
                    id: obj_id(),
                    name: "Echo",
                })];
                (
                    processors,
                    SessionParams {
                        enable_mute: false,
                        pipeline_sample_rate: 24_000,
                        ..Default::default()
                    },
                )
            },
        );
        let (base, server) = serve(router).await;
        let endpoint = format!("{base}/api/offer");
        let http = reqwest::Client::new();
        for (session_id, pcmu_only, renegotiate) in [
            ("first", false, false),
            ("second", true, false),
            ("renegotiate", false, true),
        ] {
            let mut python = Command::new("python3");
            python
                .arg(concat!(
                    env!("CARGO_MANIFEST_DIR"),
                    "/tests/smallwebrtc_peer.py"
                ))
                .arg(format!("{endpoint}?session_id={session_id}"))
                .arg("--typed-rtvi");
            if pcmu_only {
                python.arg("--pcmu-only");
            }
            if renegotiate {
                python.arg("--renegotiate");
            }
            let result =
                tokio::time::timeout(Duration::from_secs(45), python.kill_on_drop(true).output())
                    .await
                    .unwrap()
                    .unwrap();
            assert!(
                result.status.success(),
                "{}",
                String::from_utf8_lossy(&result.stderr)
            );
            let stdout = String::from_utf8(result.stdout).unwrap();
            let info = peers.try_recv().unwrap();
            let active_id = if renegotiate {
                let ids: Value = serde_json::from_str(&stdout).unwrap();
                assert_eq!(ids["initial"], info.pc_id);
                assert_eq!(ids["reoffer"], info.pc_id);
                let replacement = ids["restart"].as_str().unwrap();
                assert_ne!(replacement, info.pc_id);
                assert!(
                    matches!(
                        peers.try_recv(),
                        Err(tokio::sync::mpsc::error::TryRecvError::Empty)
                    ),
                    "renegotiation must reuse the original pipeline"
                );
                replacement.to_owned()
            } else {
                assert_eq!(info.pc_id, stdout.trim());
                info.pc_id
            };
            assert_eq!(info.session_id, session_id);
            assert_eq!(info.request_data, Some(json!({"caller":"aiortc"})));
            let patch = json!({"pc_id":active_id, "candidates":[]});
            tokio::time::timeout(Duration::from_secs(3), async {
                loop {
                    let res = http.patch(&endpoint).json(&patch).send().await.unwrap();
                    if res.status() == StatusCode::NOT_FOUND {
                        break;
                    }
                    assert!(res.status().is_success());
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("disconnected sessions must release their registry entry and permit");
        }
        server.abort();
    }
}
