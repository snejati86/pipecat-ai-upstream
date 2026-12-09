// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use super::{data, publish_quadrants, verify_layout, with_local_sfu};
use livekit::prelude::{Room, RoomEvent, RoomOptions, TrackSource};
use pipecat::{
    frames::{UserImageRawFrame, UserImageRequestFrame},
    prelude::*,
    session::livekit::{
        run_livekit_session_with_params, LiveKitOptions, LiveKitVideoCapture,
        LiveKitVideoInputMode, LiveKitVideoSource,
    },
};
use serde_json::{json, Value};
use std::{
    collections::HashMap,
    num::NonZeroU32,
    time::{Duration, Instant},
};
use tokio::{sync::mpsc, time::timeout};

struct Sample {
    participant: String,
    source: String,
    time: Instant,
    requested: bool,
}

struct Samples {
    id: u64,
    name: &'static str,
    pending: HashMap<u64, String>,
    events: mpsc::UnboundedSender<Sample>,
}
impl_processor!(Samples);

impl Samples {
    fn image(&mut self, f: &UserImageRawFrame) {
        let source = f.transport_source().unwrap();
        let layout = match (f.user_id.as_str(), source) {
            ("early", "camera") => 0,
            ("early", "screenVideo") => 1,
            ("late", "camera") => 2,
            other => panic!("unexpected publication {other:?}"),
        };
        verify_layout(f, layout);
        if let Some(request) = f.request.as_deref() {
            assert_eq!(self.pending.remove(&request.id()).as_deref(), Some(source));
            assert_eq!(f.user_id, "early");
        }
        self.events
            .send(Sample {
                participant: f.user_id.clone(),
                source: source.to_owned(),
                time: Instant::now(),
                requested: f.request.is_some(),
            })
            .unwrap();
    }
}

#[async_trait]
impl Processor for Samples {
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
            FrameEnum::InputTransportMessage(msg) if msg.message["type"] == "sample-now" => {
                for source in ["camera", "screenVideo"] {
                    let mut request = UserImageRequestFrame::new("early".to_owned());
                    request.video_source = Some(source.into());
                    self.pending.insert(request.id(), source.into());
                    ctx.send_upstream(request.into());
                }
            }
            FrameEnum::UserImageRaw(f) => self.image(f),
            FrameEnum::Error(error) if error.metadata().contains_key("request_id") => {
                panic!("snapshot failed: {}", error.error)
            }
            _ => {}
        }
        ctx.send(frame, direction);
    }
}

async fn run(info: Value) {
    let url = info["url"].as_str().unwrap().to_owned();
    let mut opts = RoomOptions::default();
    opts.auto_subscribe = false;
    let (early, mut room_events) =
        Room::connect(&url, info["early"].as_str().unwrap(), opts.clone())
            .await
            .unwrap();
    let (late, _) = Room::connect(&url, info["late"].as_str().unwrap(), opts)
        .await
        .unwrap();
    let (_, a) = publish_quadrants(&early, TrackSource::Camera, 0).await;
    let (_, s) = publish_quadrants(&early, TrackSource::Screenshare, 1).await;
    let (_, b) = publish_quadrants(&late, TrackSource::Camera, 2).await;
    let capture = LiveKitVideoCapture::new();
    let rate = |fps| LiveKitVideoInputMode::Sampled(NonZeroU32::new(fps).unwrap());
    let options = LiveKitOptions {
        camera: rate(2),
        video_capture: Some(capture.clone()),
        ..Default::default()
    };
    let (tx, mut frames) = mpsc::unbounded_channel();
    let token = info["bot"].as_str().unwrap().to_owned();
    let bot = tokio::spawn(async move {
        run_livekit_session_with_params(
            &url,
            &token,
            vec![Box::new(Samples {
                id: obj_id(),
                name: "Video sampling",
                events: tx,
                pending: HashMap::new(),
            })],
            SessionParams::default(),
            options,
        )
        .await
        .unwrap()
    });

    // Both fast camera tracks initially use the same two-fps default.
    let mut cameras = HashMap::<String, Vec<Instant>>::new();
    while ["early", "late"]
        .iter()
        .any(|id| cameras.get(*id).is_none_or(|t| t.len() < 3))
    {
        let f = frames.recv().await.unwrap();
        assert_eq!(f.source, "camera");
        assert!(!f.requested);
        cameras.entry(f.participant).or_default().push(f.time);
    }
    for times in cameras.values() {
        assert!(times[2].duration_since(times[0]) >= Duration::from_millis(650));
    }
    data(&early,json!({"label":"rtvi-ai","type":"client-ready","id":"sampling","data":{"version":"2.4.0","about":{"library":"sdk"}}})).await;
    loop {
        if let RoomEvent::DataReceived { payload, .. } = room_events.recv().await.unwrap() {
            let msg: Value = serde_json::from_slice(&payload).unwrap();
            if msg["type"] == "bot-ready" {
                let caps = &msg["data"]["capabilities"];
                assert_eq!(caps["video_in"], true);
                assert!(
                    caps.get("screen_in").is_none(),
                    "runtime screen capture is app-controlled"
                );
                break;
            }
        }
    }
    capture
        .capture_participant_video(
            "early",
            LiveKitVideoSource::Camera,
            LiveKitVideoInputMode::OnRequest,
        )
        .unwrap();
    capture
        .capture_participant_video("early", LiveKitVideoSource::Screen, rate(1))
        .unwrap();
    let first_screen = loop {
        let f = frames.recv().await.unwrap();
        if f.source == "screenVideo" {
            break f.time;
        }
    };
    data(&early, json!({"type":"sample-now"})).await;
    let (mut camera_snapshot, mut screen_snapshot) = (false, None);
    while !camera_snapshot || screen_snapshot.is_none() {
        let f = frames.recv().await.unwrap();
        if f.participant == "early" {
            assert!(f.requested, "unexpected periodic frame before snapshot");
            if f.source == "camera" {
                camera_snapshot = true
            } else {
                screen_snapshot = Some(f.time)
            }
        }
    }
    let screen_snapshot = screen_snapshot.unwrap();
    assert!(
        screen_snapshot.duration_since(first_screen) < Duration::from_millis(900),
        "request waited for the one-fps interval"
    );
    let (mut other_camera, mut screens) = (0, 0);
    while screens < 2 || other_camera < 3 {
        let f = frames.recv().await.unwrap();
        assert!(!f.requested);
        match (f.participant.as_str(), f.source.as_str()) {
            ("late", "camera") => other_camera += 1,
            ("early", "screenVideo") => {
                assert!(f.time.duration_since(screen_snapshot) >= Duration::from_millis(700));
                screens += 1;
            }
            other => panic!("unexpected periodic capture after mode change: {other:?}"),
        }
    }
    data(
        &early,
        json!({"label":"rtvi-ai","type":"disconnect-bot","id":"done"}),
    )
    .await;
    bot.await.unwrap();
    assert!(capture
        .capture_participant_video("early", LiveKitVideoSource::Camera, rate(1))
        .is_err());
    for task in [a, s, b] {
        task.abort()
    }
    early.close().await.unwrap();
    late.close().await.unwrap();
}

#[tokio::test]
#[ignore = "requires livekit-server and Python livekit, livekit-api and NumPy"]
async fn runtime_sampling_preserves_other_publishers_and_immediate_snapshots() {
    timeout(Duration::from_secs(45), with_local_sfu(run))
        .await
        .expect("runtime sampling deadline");
}
