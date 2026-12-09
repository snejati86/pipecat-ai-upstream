// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

#![cfg(feature = "livekit")]

use livekit::prelude::{
    DataPacket, LocalTrack, LocalTrackPublication, LocalVideoTrack, Room, RoomEvent, RoomOptions,
    TrackPublishOptions, TrackSource,
};
use livekit::webrtc::{
    prelude::{I420Buffer, RtcVideoSource, VideoFrame, VideoResolution, VideoRotation},
    video_source::native::NativeVideoSource,
};
use pipecat::frames::{UserImageRawFrame, UserImageRequestFrame};
use pipecat::prelude::*;
use pipecat::session::livekit::{run_livekit_session_with_params, LiveKitOptions};
use pipecat::session::livekit::{LiveKitCameraMode, LiveKitVideoInputMode};
use serde_json::{json, Value};
use std::{
    collections::{HashMap, VecDeque},
    future::Future,
    process::Stdio,
    time::Duration,
};
use tokio::time::{interval, sleep, timeout};
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    process::Command,
    sync::mpsc,
};
const WIDTH: usize = 160;
const HEIGHT: usize = 96;
const YUV: [[u8; 3]; 4] = [[82, 90, 240], [145, 54, 34], [41, 240, 110], [210, 16, 146]];
const RGB: [[u8; 3]; 4] = [[255, 0, 0], [0, 255, 0], [0, 0, 255], [255, 255, 0]];
fn quadrant_frame(offset: usize) -> VideoFrame<I420Buffer> {
    let mut buffer = I420Buffer::new(WIDTH as u32, HEIGHT as u32);
    let strides = buffer.strides();
    let (y, u, v) = buffer.data_mut();
    for row in 0..HEIGHT {
        for col in 0..WIDTH {
            let q =
                (offset + usize::from(col >= WIDTH / 2) + 2 * usize::from(row >= HEIGHT / 2)) % 4;
            y[row * strides.0 as usize + col] = YUV[q][0];
            if row % 2 == 0 && col % 2 == 0 {
                u[row / 2 * strides.1 as usize + col / 2] = YUV[q][1];
                v[row / 2 * strides.2 as usize + col / 2] = YUV[q][2];
            }
        }
    }
    VideoFrame {
        rotation: VideoRotation::VideoRotation0,
        timestamp_us: 0,
        frame_metadata: None,
        buffer,
    }
}
fn verify_layout(f: &UserImageRawFrame, layout: usize) {
    assert_eq!(f.image.size, (WIDTH as u32, HEIGHT as u32));
    assert_eq!(f.image.format.as_deref(), Some("RGB"));
    assert_eq!(f.image.image.len(), WIDTH * HEIGHT * 3);
    for quadrant in 0..4 {
        let expected = RGB[(quadrant + layout) % 4];
        let x = WIDTH / 4 + (quadrant % 2) * (WIDTH / 2);
        let y = HEIGHT / 4 + (quadrant / 2) * (HEIGHT / 2);
        let offset = 3 * (y * WIDTH + x);
        let actual = &f.image.image[offset..offset + 3];
        assert!(
            actual
                .iter()
                .zip(&expected)
                .all(|(x, y)| x.abs_diff(*y) <= 44),
            "quadrant {quadrant}: {actual:?} differs from {expected:?}"
        );
    }
}
#[derive(Debug)]
enum Event {
    Ready,
    UnrequestedImage,
    Rejected,
    Image(u64, Option<u64>),
}
struct Probe {
    id: u64,
    name: &'static str,
    pending: VecDeque<UserImageRequestFrame>,
    invalid: HashMap<u64, &'static str>,
    continuous: bool,
    observed: mpsc::UnboundedSender<Event>,
}
impl_processor!(Probe);
impl Probe {
    fn image(&mut self, f: &UserImageRawFrame) {
        assert_eq!(f.user_id, "early");
        assert_eq!(f.transport_source(), Some("camera"));
        verify_layout(f, 0);
        if f.request.is_none() {
            assert!(
                self.continuous,
                "unsolicited camera frame in request-only mode"
            );
            assert!(f.text.is_none() && f.append_to_context.is_none());
            self.observed.send(Event::UnrequestedImage).unwrap();
            return;
        }
        let original = self
            .pending
            .pop_front()
            .expect("unsolicited LiveKit camera frame");
        let req = f.request.as_deref().expect("correlated request");
        assert_eq!(req.id(), original.id());
        assert_eq!(req.user_id, original.user_id);
        assert_eq!(req.video_source.as_deref(), Some("camera"));
        assert_eq!(req.text, original.text);
        assert_eq!(req.function_name, original.function_name);
        assert_eq!(req.tool_call_id, original.tool_call_id);
        assert_eq!(req.metadata(), original.metadata());
        assert_eq!(req.append_to_context, original.append_to_context);
        assert_eq!(f.text, req.text);
        assert_eq!(f.append_to_context, req.append_to_context);
        assert_ne!(f.id(), req.id());
        self.observed.send(Event::Image(f.id(), f.pts())).unwrap();
    }
}
#[async_trait]
impl Processor for Probe {
    fn id(&self) -> u64 {
        self.id
    }
    fn name(&self) -> &str {
        self.name
    }
    async fn process(
        &mut self,
        frame: FrameEnum,
        direction: FrameDirection,
        ctx: &ProcessorContext,
    ) {
        match &frame {
            FrameEnum::InputTransportMessage(m) if m.message["type"] == "camera-ready" => {
                assert_eq!(m.transport_source(), Some("early"));
                self.observed.send(Event::Ready).unwrap();
            }
            FrameEnum::InputTransportMessage(m) if m.message["type"] == "do-capture" => {
                for (identity, source, error) in [
                    (
                        "absent",
                        "camera",
                        "The participant is not sending camera video",
                    ),
                    ("early", "screenVideo", "Unsupported LiveKit video source"),
                ] {
                    let mut request = UserImageRequestFrame::new(identity.into());
                    request.video_source = Some(source.into());
                    self.invalid.insert(request.id(), error);
                    ctx.send_upstream(request.into());
                }
                for num in 1..=2 {
                    let mut req = UserImageRequestFrame::new("early".into());
                    req.video_source = (num == 2).then(|| "camera".into());
                    req.text = Some(format!("capture {num}"));
                    req.append_to_context = Some(num == 1);
                    req.function_name = Some("inspect".into());
                    req.tool_call_id = Some(format!("call-{num}"));
                    req.metadata_mut().insert("index".into(), json!(num));
                    self.pending.push_back(req.clone());
                    ctx.send_upstream(req.into());
                }
            }
            FrameEnum::Error(error) => {
                let id = error
                    .metadata()
                    .get("request_id")
                    .and_then(Value::as_u64)
                    .expect("camera error request_id");
                let expected = self.invalid.remove(&id).expect("known invalid request");
                assert!(!error.fatal);
                assert_eq!(error.error, expected);
                self.observed.send(Event::Rejected).unwrap();
            }
            FrameEnum::UserImageRaw(f) => self.image(f),
            _ => {}
        }
        ctx.send(frame, direction);
    }
}
async fn data(room: &Room, payload: Value) {
    room.local_participant()
        .publish_data(DataPacket {
            payload: serde_json::to_vec(&payload).unwrap(),
            reliable: true,
            ..Default::default()
        })
        .await
        .unwrap();
}
async fn publish_quadrants(
    room: &Room,
    track_source: TrackSource,
    layout: usize,
) -> (LocalTrackPublication, tokio::task::JoinHandle<()>) {
    let source = NativeVideoSource::new(
        VideoResolution {
            width: WIDTH as u32,
            height: HEIGHT as u32,
        },
        track_source == TrackSource::Screenshare,
    );
    let video = LocalVideoTrack::create_video_track(
        "quadrant-video",
        RtcVideoSource::Native(source.clone()),
    );
    let publication = room
        .local_participant()
        .publish_track(
            LocalTrack::Video(video),
            TrackPublishOptions {
                source: track_source,
                simulcast: false,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let frames = tokio::spawn(async move {
        let mut timer = interval(Duration::from_millis(66));
        loop {
            timer.tick().await;
            source.capture_frame(&quadrant_frame(layout));
        }
    });
    (publication, frames)
}

async fn capture(info: Value, continuous: bool) {
    let url = info["url"].as_str().unwrap();
    let mut opts = RoomOptions::default();
    opts.auto_subscribe = false;
    let (early, _events) = Room::connect(url, info["early"].as_str().unwrap(), opts)
        .await
        .unwrap();
    let (_, frames) = publish_quadrants(&early, TrackSource::Camera, 0).await;
    let (tx, mut rx) = mpsc::unbounded_channel();
    let room_url = url.to_owned();
    let bot = info["bot"].as_str().unwrap().to_owned();
    let task = tokio::spawn(async move {
        let options = LiveKitOptions {
            camera: if continuous {
                LiveKitCameraMode::Continuous
            } else {
                LiveKitCameraMode::OnRequest
            },
            ..Default::default()
        };
        run_livekit_session_with_params(
            &room_url,
            &bot,
            vec![Box::new(Probe {
                id: obj_id(),
                name: "Inspect camera requests",
                pending: VecDeque::new(),
                invalid: HashMap::new(),
                continuous,
                observed: tx,
            })],
            SessionParams::default(),
            options,
        )
        .await
        .unwrap();
    });
    while !early
        .remote_participants()
        .keys()
        .any(|p| p.as_str() == "bot")
    {
        sleep(Duration::from_millis(25)).await;
    }
    data(&early, json!({"type":"camera-ready"})).await;
    loop {
        match rx.recv().await.expect("camera pipeline active") {
            Event::Ready => break,
            Event::UnrequestedImage if continuous => {}
            other => panic!("unexpected camera event before readiness: {other:?}"),
        }
    }
    if continuous {
        for _ in 0..3 {
            assert!(matches!(rx.recv().await, Some(Event::UnrequestedImage)));
        }
    } else {
        sleep(Duration::from_millis(800)).await;
        assert!(matches!(
            rx.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
    }
    data(&early, json!({"type":"do-capture"})).await;
    let (mut images, mut errors) = (0, 0);
    let mut previous = None;
    while images < 2 || errors < 2 {
        match rx.recv().await.expect("active capture") {
            Event::Image(id, pts) => {
                if let Some((old_id, old_pts)) = previous {
                    assert_ne!(old_id, id);
                    if let (Some(a), Some(b)) = (old_pts, pts) {
                        assert!(b > a);
                    }
                }
                previous = Some((id, pts));
                images += 1;
            }
            Event::Rejected => errors += 1,
            Event::UnrequestedImage if continuous => {}
            other => panic!("unexpected event during camera request: {other:?}"),
        }
    }
    if continuous {
        for _ in 0..3 {
            assert!(matches!(rx.recv().await, Some(Event::UnrequestedImage)));
        }
    } else {
        sleep(Duration::from_millis(500)).await;
        assert!(matches!(
            rx.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
    }
    data(
        &early,
        json!({"label":"rtvi-ai","type":"disconnect-bot","id":"end"}),
    )
    .await;
    task.await.unwrap();
    frames.abort();
    early.close().await.unwrap();
}
async fn with_local_sfu<F: Future<Output = ()>>(run: impl FnOnce(Value) -> F) {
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
    run(serde_json::from_str(&credentials).unwrap()).await;
    drop(server.stdin.take());
    assert!(server.wait().await.unwrap().success());
}

#[tokio::test]
#[ignore = "requires livekit-server and Python livekit, livekit-api and NumPy"]
async fn camera_snapshots_are_correlated_and_only_delivered_on_request() {
    timeout(
        Duration::from_secs(50),
        with_local_sfu(|info| capture(info, false)),
    )
    .await
    .expect("on-request camera deadline");
}

#[tokio::test]
#[ignore = "requires livekit-server and Python livekit, livekit-api and NumPy"]
async fn continuous_camera_delivers_video_before_and_after_snapshots() {
    timeout(
        Duration::from_secs(50),
        with_local_sfu(|info| capture(info, true)),
    )
    .await
    .expect("continuous camera deadline");
}

#[derive(Debug)]
enum SourceEvent {
    ScreenStopping,
    Image {
        source: String,
        request: Option<u64>,
    },
    Missing(u64),
    EndingFrame(Option<u64>),
}

struct DualProbe {
    id: u64,
    name: &'static str,
    continuous: &'static str,
    screen_stopping: bool,
    requests: HashMap<u64, (String, u64)>,
    seen: mpsc::UnboundedSender<SourceEvent>,
}
impl_processor!(DualProbe);

#[async_trait]
impl Processor for DualProbe {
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
            FrameEnum::InputTransportMessage(m) if m.message["type"] == "stop-screen" => {
                self.screen_stopping = true;
                self.seen.send(SourceEvent::ScreenStopping).unwrap();
            }
            FrameEnum::InputTransportMessage(m) if m.message["type"] == "source-snapshots" => {
                for (index, source) in m.message["sources"].as_array().unwrap().iter().enumerate() {
                    let source = source.as_str().unwrap();
                    let mut r = UserImageRequestFrame::new("early".into());
                    if source != "camera" {
                        r.video_source = Some(source.into());
                    }
                    let seq = m.message["first"].as_u64().unwrap() + index as u64;
                    r.text = Some(format!("take {seq}"));
                    self.requests.insert(r.id(), (source.to_owned(), seq));
                    ctx.send_upstream(r.into());
                }
            }
            FrameEnum::UserImageRaw(f) => {
                assert_eq!(f.user_id, "early");
                let source = f.transport_source().unwrap();
                // libwebrtc can emit an 8×8 black frame as a track is removed.
                let ending_frame =
                    self.screen_stopping && source == "screenVideo" && f.image.size == (8, 8);
                if ending_frame {
                    assert_eq!(f.image.format.as_deref(), Some("RGB"));
                    assert_eq!(f.image.image.len(), 8 * 8 * 3);
                    assert!(f.image.image.iter().all(|byte| *byte <= 8));
                } else {
                    verify_layout(
                        f,
                        match source {
                            "camera" => 0,
                            "screenVideo" => 1,
                            _ => panic!("unexpected source"),
                        },
                    );
                }
                let sequence = if let Some(r) = f.request.as_deref() {
                    let (expected, seq) = self.requests.remove(&r.id()).expect("known request");
                    assert_eq!(source, expected);
                    assert_eq!(r.video_source.as_deref(), Some(source));
                    assert_eq!(f.text, Some(format!("take {seq}")));
                    Some(seq)
                } else {
                    assert_eq!(
                        source, self.continuous,
                        "unsolicited image from on-request source"
                    );
                    None
                };
                let event = if ending_frame {
                    SourceEvent::EndingFrame(sequence)
                } else {
                    SourceEvent::Image {
                        source: source.to_owned(),
                        request: sequence,
                    }
                };
                self.seen.send(event).unwrap();
            }
            FrameEnum::Error(e) if e.metadata().contains_key("request_id") => {
                assert!(!e.fatal);
                let id = e.metadata()["request_id"].as_u64().unwrap();
                let (_, seq) = self.requests.remove(&id).unwrap();
                self.seen.send(SourceEvent::Missing(seq)).unwrap();
            }
            _ => {}
        }
        ctx.send(frame, direction)
    }
}

// Data, media and publication events travel independently. Wait for an addressed
// screen response in the expected state, checking the camera on each exchange.
async fn wait_for_screen_state(
    peer: &Room,
    rx: &mut mpsc::UnboundedReceiver<SourceEvent>,
    sequence: &mut u64,
    active: bool,
    camera_enabled: bool,
) {
    loop {
        let seq = *sequence;
        *sequence += 2;
        data(
            peer,
            json!({"type":"source-snapshots","sources":["screenVideo","camera"],"first":seq}),
        )
        .await;
        let (mut screen_matches, mut camera_replied) = (None, false);
        while screen_matches.is_none() || !camera_replied {
            match rx.recv().await.unwrap() {
                SourceEvent::Missing(n) if n == seq => screen_matches = Some(!active),
                SourceEvent::Image {
                    source,
                    request: Some(n),
                } if n == seq && source == "screenVideo" => screen_matches = Some(active),
                SourceEvent::EndingFrame(Some(n)) if n == seq => screen_matches = Some(false),
                SourceEvent::Missing(n) if n == seq + 1 && !camera_enabled => camera_replied = true,
                SourceEvent::Image {
                    source,
                    request: Some(n),
                } if n == seq + 1 && source == "camera" && camera_enabled => camera_replied = true,
                SourceEvent::EndingFrame(None) | SourceEvent::Image { request: None, .. } => {}
                other => panic!("unexpected state transition event: {other:?}"),
            }
        }
        if screen_matches == Some(true) {
            return;
        }
        sleep(Duration::from_millis(20)).await;
    }
}

async fn dual_sources(info: Value, camera_mode: LiveKitCameraMode) {
    let url = info["url"].as_str().unwrap().to_owned();
    let mut opts = RoomOptions::default();
    opts.auto_subscribe = false;
    let (peer, mut events) = Room::connect(&url, info["early"].as_str().unwrap(), opts)
        .await
        .unwrap();
    let (_, camera_frames) = publish_quadrants(&peer, TrackSource::Camera, 0).await;
    let (screen_pub, screen_frames) = publish_quadrants(&peer, TrackSource::Screenshare, 1).await;
    let (tx, mut rx) = mpsc::unbounded_channel();
    let token = info["bot"].as_str().unwrap().to_owned();
    let screen_mode = if camera_mode == LiveKitCameraMode::Continuous {
        LiveKitVideoInputMode::OnRequest
    } else {
        LiveKitVideoInputMode::Continuous
    };
    let continuous = if screen_mode == LiveKitVideoInputMode::Continuous {
        "screenVideo"
    } else {
        "camera"
    };
    let camera_enabled = camera_mode != LiveKitCameraMode::Disabled;
    let bot = tokio::spawn(async move {
        let options = LiveKitOptions {
            camera: camera_mode,
            screen: screen_mode,
            ..Default::default()
        };
        run_livekit_session_with_params(
            &url,
            &token,
            vec![Box::new(DualProbe {
                id: obj_id(),
                name: "Dual camera and screen",
                continuous,
                screen_stopping: false,
                requests: HashMap::new(),
                seen: tx,
            })],
            SessionParams::default(),
            options,
        )
        .await
        .unwrap()
    });
    for _ in 0..3 {
        assert!(
            matches!(rx.recv().await,Some(SourceEvent::Image { source,request:None }) if source==continuous)
        );
    }
    data(&peer,json!({"label":"rtvi-ai","type":"client-ready","id":"dual","data":{"version":"2.4.0","about":{"library":"sdk"}}})).await;
    loop {
        if let RoomEvent::DataReceived { payload, .. } = events.recv().await.expect("connected SFU")
        {
            let v: Value = serde_json::from_slice(&payload).unwrap();
            if v["type"] == "bot-ready" {
                // Pipecat's video_in covers any enabled video source.
                assert_eq!(v["data"]["capabilities"]["video_in"], true);
                assert_eq!(v["data"]["capabilities"]["screen_in"], true);
                break;
            }
        }
    }
    data(&peer,json!({"type":"source-snapshots","sources":["screenVideo","camera","screenVideo","camera"],"first":0})).await;
    let (mut screen, mut camera, mut disabled) = (Vec::new(), Vec::new(), Vec::new());
    while screen.len() + camera.len() + disabled.len() < 4 {
        match rx.recv().await.unwrap() {
            SourceEvent::Image {
                source,
                request: Some(n),
            } if source == "screenVideo" => screen.push(n),
            SourceEvent::Image {
                request: Some(n), ..
            } => camera.push(n),
            SourceEvent::Missing(n) if !camera_enabled => disabled.push(n),
            SourceEvent::Missing(n) => panic!("missing published source for request {n}"),
            other @ (SourceEvent::ScreenStopping | SourceEvent::EndingFrame(_)) => {
                panic!("unexpected early transition: {other:?}")
            }
            SourceEvent::Image { request: None, .. } => {}
        }
    }
    assert_eq!(screen, [0, 2]);
    if camera_enabled {
        assert_eq!(camera, [1, 3]);
    } else {
        assert_eq!(disabled, [1, 3]);
        assert!(camera.is_empty());
    }
    data(&peer, json!({"type":"stop-screen"})).await;
    loop {
        match rx.recv().await.unwrap() {
            SourceEvent::ScreenStopping => break,
            SourceEvent::Image { request: None, .. } => {}
            other => panic!("unexpected event before unpublishing: {other:?}"),
        }
    }
    let mut seq = 4;
    screen_pub.mute();
    wait_for_screen_state(&peer, &mut rx, &mut seq, false, camera_enabled).await;
    screen_pub.unmute();
    wait_for_screen_state(&peer, &mut rx, &mut seq, true, camera_enabled).await;
    peer.local_participant()
        .unpublish_track(&screen_pub.sid())
        .await
        .unwrap();
    screen_frames.abort();
    wait_for_screen_state(&peer, &mut rx, &mut seq, false, camera_enabled).await;
    data(
        &peer,
        json!({"label":"rtvi-ai","type":"disconnect-bot","id":"done"}),
    )
    .await;
    bot.await.unwrap();
    camera_frames.abort();
    peer.close().await.unwrap();
}

#[tokio::test]
#[ignore = "requires livekit-server and Python livekit, livekit-api and NumPy"]
async fn camera_and_screen_route_requests_independently() {
    timeout(
        Duration::from_secs(50),
        with_local_sfu(|info| dual_sources(info, LiveKitCameraMode::Continuous)),
    )
    .await
    .expect("camera and screen deadline");
}

#[tokio::test]
#[ignore = "requires livekit-server and Python livekit, livekit-api and NumPy"]
async fn continuous_screen_preserves_request_only_camera() {
    timeout(
        Duration::from_secs(50),
        with_local_sfu(|info| dual_sources(info, LiveKitCameraMode::OnRequest)),
    )
    .await
    .expect("screen and camera deadline");
}

#[tokio::test]
#[ignore = "requires livekit-server and Python livekit, livekit-api and NumPy"]
async fn screen_input_works_with_camera_disabled() {
    timeout(
        Duration::from_secs(40),
        with_local_sfu(|info| dual_sources(info, LiveKitCameraMode::Disabled)),
    )
    .await
    .expect("screen-only session");
}

#[path = "upstream_livekit_camera/sampling.rs"]
mod sampling;
