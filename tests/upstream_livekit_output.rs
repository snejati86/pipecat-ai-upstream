// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

#![cfg(feature = "livekit")]

use futures_util::StreamExt;
use livekit::{
    prelude::{DataPacket, RemoteTrack, Room, RoomEvent, RoomOptions, TrackKind, TrackSource},
    webrtc::{
        video_frame::{BoxVideoFrame, VideoFormatType},
        video_stream::native::NativeVideoStream,
    },
};
use pipecat::{
    frames::{OutputImageRawFrame, OutputTransportMessageFrame},
    prelude::*,
    session::livekit::{run_livekit_session_with_params, LiveKitOptions, LiveKitVideoOutput},
};
use serde_json::{json, Value};
use std::{process::Stdio, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    process::Command,
    sync::mpsc,
    time::{interval, sleep, timeout},
};

const W: u32 = 160;
const H: u32 = 96;
const COLORS: [[u8; 3]; 4] = [[220, 40, 45], [45, 210, 65], [40, 60, 218], [218, 193, 40]];

struct Paint {
    id: u64,
    name: &'static str,
    sent_truncated_frame: bool,
}
impl_processor!(Paint);
#[async_trait]
impl Processor for Paint {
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
        if let FrameEnum::InputTransportMessage(message) = &frame {
            if message.message["type"] == "paint" {
                assert_eq!(message.transport_source(), Some("early"));
                let phase = message.message["phase"].as_u64().unwrap() as usize;
                assert!(phase < 3);
                if !self.sent_truncated_frame {
                    // The sink must skip a truncated RGB frame and carry on delivering video.
                    ctx.send_downstream(
                        OutputImageRawFrame::new(vec![0; 3], (W, H), Some("RGB".into())).into(),
                    );
                    self.sent_truncated_frame = true;
                }
                let mut rgb = Vec::with_capacity((W * H * 3) as usize);
                for y in 0..H {
                    for x in 0..W {
                        let quadrant = usize::from(x >= W / 2) + 2 * usize::from(y >= H / 2);
                        rgb.extend_from_slice(&COLORS[(quadrant + phase) % 4]);
                    }
                }
                ctx.send_downstream(
                    OutputImageRawFrame::new(rgb, (W, H), Some("RGB".into())).into(),
                );
                ctx.send_downstream(
                    OutputTransportMessageFrame::new(json!({"type":"painted","phase":phase}))
                        .into(),
                );
                return;
            }
        }
        ctx.send(frame, direction);
    }
}

enum Observation {
    Ready(bool),
    Painted(usize),
    Subscribed,
    Layout(usize),
}
fn read_layout(frame: BoxVideoFrame) -> Option<usize> {
    let buffer = frame.buffer.as_ref();
    assert_eq!((buffer.width(), buffer.height()), (W, H));
    let mut decoded = vec![0; (W * H * 4) as usize];
    buffer.to_argb(
        VideoFormatType::ABGR,
        &mut decoded,
        W * 4,
        W as i32,
        H as i32,
    );
    (0..3).find(|phase| {
        (0..4).all(|q| {
            let x = W / 4 + (q % 2) as u32 * (W / 2);
            let y = H / 4 + (q / 2) as u32 * (H / 2);
            let start = ((y * W + x) * 4) as usize;
            decoded[start..start + 3]
                .iter()
                .zip(COLORS[(q + phase) % 4])
                .all(|(actual, expected)| actual.abs_diff(expected) <= 40)
        })
    })
}
async fn send(room: &Room, record: Value) {
    room.local_participant()
        .publish_data(DataPacket {
            payload: serde_json::to_vec(&record).unwrap(),
            reliable: true,
            ..Default::default()
        })
        .await
        .unwrap();
}
async fn exercise(info: Value, enabled: bool) {
    let url = info["url"].as_str().unwrap();
    let (viewer, mut events) =
        Room::connect(url, info["early"].as_str().unwrap(), RoomOptions::default())
            .await
            .expect("join camera viewer");
    let (observations, mut received) = mpsc::unbounded_channel();
    let watch = tokio::spawn(async move {
        while let Some(event) = events.recv().await {
            match event {
                RoomEvent::TrackSubscribed {
                    track: RemoteTrack::Video(track),
                    publication,
                    participant,
                } => {
                    assert_eq!(participant.identity().as_str(), "bot");
                    assert_eq!(publication.name(), "pipecat-video");
                    assert_eq!(publication.source(), TrackSource::Camera);
                    assert!(publication
                        .mime_type()
                        .to_ascii_lowercase()
                        .starts_with("video/"));
                    observations.send(Observation::Subscribed).unwrap();
                    let output = observations.clone();
                    let mut stream = NativeVideoStream::new(track.rtc_track());
                    tokio::spawn(async move {
                        while let Some(frame) = stream.next().await {
                            if let Some(phase) = read_layout(frame) {
                                if output.send(Observation::Layout(phase)).is_err() {
                                    break;
                                }
                            }
                        }
                    });
                }
                RoomEvent::DataReceived {
                    payload,
                    participant: Some(p),
                    ..
                } if p.identity().as_str() == "bot" => {
                    let message: Value = serde_json::from_slice(&payload).unwrap();
                    match message["type"].as_str() {
                        Some("bot-ready") => {
                            assert_eq!(message["id"], "camera-output");
                            assert_eq!(message["data"]["version"], "2.4.0");
                            observations
                                .send(Observation::Ready(
                                    message["data"]["capabilities"]["video_out"]
                                        .as_bool()
                                        .unwrap(),
                                ))
                                .unwrap();
                        }
                        Some("painted") => {
                            observations
                                .send(Observation::Painted(
                                    message["phase"].as_u64().unwrap() as usize
                                ))
                                .unwrap();
                        }
                        _ => {}
                    }
                }
                RoomEvent::Disconnected { .. } => break,
                _ => {}
            }
        }
    });
    let (bot_url, bot_token) = (url.to_owned(), info["bot"].as_str().unwrap().to_owned());
    let bot = tokio::spawn(async move {
        let mut options = LiveKitOptions::default();
        if enabled {
            options.video_out = Some(LiveKitVideoOutput::rgb(W, H));
        }
        run_livekit_session_with_params(
            &bot_url,
            &bot_token,
            vec![Box::new(Paint {
                id: obj_id(),
                name: "RGB pattern publisher",
                sent_truncated_frame: false,
            })],
            SessionParams::default(),
            options,
        )
        .await
        .unwrap();
    });
    while !viewer.remote_participants().values().any(|participant| {
        participant.identity().as_str() == "bot"
            && participant
                .track_publications()
                .values()
                .any(|publication| publication.kind() == TrackKind::Audio)
    }) {
        sleep(Duration::from_millis(25)).await;
    }
    send(
        &viewer,
        json!({
            "label": "rtvi-ai",
            "type": "client-ready",
            "id": "camera-output",
            "data": {"version": "2.4.0", "about": {"library": "livekit-rust"}}
        }),
    )
    .await;
    let mut subscribed = false;
    loop {
        match received.recv().await.expect("live viewer") {
            Observation::Ready(video_out) => {
                assert_eq!(video_out, enabled);
                break;
            }
            Observation::Subscribed => {
                assert!(enabled);
                subscribed = true;
            }
            _ => {}
        }
    }
    for phase in 0..3 {
        let mut timer = interval(Duration::from_millis(70));
        let (mut painted, mut observed) = (false, false);
        while !painted || (enabled && !observed) {
            tokio::select! {
                _ = timer.tick() => {
                    send(&viewer, json!({"type": "paint", "phase": phase})).await;
                }
                event = received.recv() => {
                    match event.expect("live camera check") {
                        Observation::Painted(acknowledged) if acknowledged == phase => {
                            painted = true;
                        }
                        Observation::Layout(decoded) => {
                            assert!(enabled);
                            observed |= decoded == phase;
                        }
                        Observation::Subscribed => {
                            assert!(enabled);
                            subscribed = true;
                        }
                        _ => {}
                    }
                }
            }
        }
    }
    let bot_peer = viewer
        .remote_participants()
        .into_values()
        .find(|p| p.identity().as_str() == "bot")
        .unwrap();
    let cameras = bot_peer
        .track_publications()
        .into_values()
        .filter(|p| p.kind() == TrackKind::Video)
        .count();
    assert_eq!(cameras, usize::from(enabled));
    assert_eq!(subscribed, enabled);
    send(
        &viewer,
        json!({"label":"rtvi-ai","type":"disconnect-bot","id":"finished"}),
    )
    .await;
    bot.await.unwrap();
    viewer.close().await.unwrap();
    watch.await.unwrap();
}
async fn with_local_sfu(enabled: bool) {
    let python = std::env::var_os("PIPECAT_LIVEKIT_PYTHON").unwrap_or_else(|| "python3".into());
    let mut server = Command::new(python)
        .arg(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/upstream_livekit_peer.py"
        ))
        .arg("--publisher-tokens")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .expect("start local SFU and issue publisher tokens");
    let mut output = BufReader::new(server.stdout.take().unwrap()).lines();
    let credentials = output
        .next_line()
        .await
        .unwrap()
        .expect("SFU room credentials");
    exercise(serde_json::from_str(&credentials).unwrap(), enabled).await;
    drop(server.stdin.take());
    assert!(server.wait().await.unwrap().success());
}

#[tokio::test]
#[ignore = "requires livekit-server and Python livekit, livekit-api and NumPy"]
async fn publishes_rgb_camera_patterns_and_advertises_video_out() {
    timeout(Duration::from_secs(45), with_local_sfu(true))
        .await
        .expect("outgoing camera deadline");
}
#[tokio::test]
#[ignore = "requires livekit-server and Python livekit, livekit-api and NumPy"]
async fn default_session_leaves_video_output_disabled() {
    timeout(Duration::from_secs(45), with_local_sfu(false))
        .await
        .expect("default camera deadline");
}
