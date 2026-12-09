// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

#![cfg(feature = "livekit")]

use livekit::{
    prelude::{
        DataPacket, LocalAudioTrack, LocalTrack, Room, RoomOptions, TrackPublishOptions,
        TrackSource,
    },
    webrtc::{
        audio_frame::AudioFrame,
        audio_source::{native::NativeAudioSource, RtcAudioSource},
    },
};
use pipecat::prelude::*;
use pipecat::session::livekit::{run_livekit_session_with_params, LiveKitOptions};
use serde_json::{json, Value};
use std::{borrow::Cow, collections::HashMap, f64::consts::TAU, process::Stdio, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    process::Command,
    sync::mpsc,
    task::JoinHandle,
    time::{interval, sleep, timeout, MissedTickBehavior},
};

struct Window {
    source: Option<String>,
    level_440: f64,
    level_660: f64,
}
struct Analyze {
    id: u64,
    name: &'static str,
    buffers: HashMap<Option<String>, Vec<i16>>,
    windows: mpsc::UnboundedSender<Window>,
}
impl_processor!(Analyze);
// Two single-bin Fourier measurements over a 100 ms window. Tapering keeps
// PLC and packet-boundary transients from contaminating the neighboring tone.
fn tone_level(window: &[i16], hz: f64) -> f64 {
    let (mut re, mut im) = (0.0, 0.0);
    for (i, sample) in window.iter().enumerate() {
        let phase = i as f64 / 24_000.0;
        let taper = 0.5 - 0.5 * (TAU * i as f64 / window.len() as f64).cos();
        let (sine, cosine) = (TAU * hz * phase).sin_cos();
        re += cosine * taper * f64::from(*sample);
        im += sine * taper * f64::from(*sample);
    }
    4.0 * re.hypot(im) / window.len() as f64
}

// Publishers send at amplitude 6000. Ignore PLC/low-energy windows when
// measuring spectral isolation, but reject any clearly audible wrong tone.
const STRONG: f64 = 900.0;
fn isolated(desired: f64, other: f64) -> bool {
    assert!(
        other < STRONG || other * 4.0 < desired,
        "unrelated strong tone: {desired:.0}/{other:.0}"
    );
    desired >= STRONG && other < (desired / 4.0).max(250.0)
}
#[async_trait]
impl Processor for Analyze {
    fn id(&self) -> u64 {
        self.id
    }
    fn name(&self) -> &str {
        self.name
    }
    async fn process(&mut self, f: FrameEnum, d: FrameDirection, ctx: &ProcessorContext) {
        if let FrameEnum::InputAudioRaw(ref frame) = f {
            assert_eq!(
                (frame.audio.sample_rate, frame.audio.num_channels),
                (24000, 1)
            );
            let src = frame.transport_source().map(str::to_owned);
            let buf = self.buffers.entry(src.clone()).or_default();
            for &sample in frame.audio.audio.as_chunks::<2>().0 {
                buf.push(i16::from_le_bytes(sample));
            }
            while buf.len() >= 2400 {
                let block = &buf[..2400];
                let _ = self.windows.send(Window {
                    source: src.clone(),
                    level_440: tone_level(block, 440.),
                    level_660: tone_level(block, 660.),
                });
                buf.drain(..2400);
            }
        }
        ctx.send(f, d);
    }
}
struct Publisher {
    room: Room,
    tone: JoinHandle<()>,
}
impl Publisher {
    async fn join(url: &str, token: &str, hz: f64) -> Self {
        let mut opts = RoomOptions::default();
        opts.auto_subscribe = false;
        let (room, _events) = Room::connect(url, token, opts).await.unwrap();
        let mic = NativeAudioSource::new(Default::default(), 48000, 1, 100);
        let track =
            LocalAudioTrack::create_audio_track("tone", RtcAudioSource::Native(mic.clone()));
        room.local_participant()
            .publish_track(
                LocalTrack::Audio(track),
                TrackPublishOptions {
                    source: TrackSource::Microphone,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let tone = tokio::spawn(async move {
            let mut off = 0;
            let mut timer = interval(Duration::from_millis(10));
            timer.set_missed_tick_behavior(MissedTickBehavior::Skip);
            loop {
                timer.tick().await;
                let samples = (0..480)
                    .map(|i| ((TAU * hz * ((off + i) as f64) / 48000.).sin() * 6000.) as i16)
                    .collect();
                off += 480;
                mic.capture_frame(&AudioFrame {
                    data: Cow::Owned(samples),
                    sample_rate: 48000,
                    num_channels: 1,
                    samples_per_channel: 480,
                })
                .await
                .unwrap();
            }
        });
        Self { room, tone }
    }
    async fn close(self) {
        self.tone.abort();
        self.room.close().await.unwrap();
    }
}
async fn next(rx: &mut mpsc::UnboundedReceiver<Window>, per: bool) -> Window {
    let window = rx.recv().await.unwrap();
    if per {
        assert!(matches!(window.source.as_deref(), Some("early" | "late")))
    } else {
        assert!(window.source.is_none())
    }
    window
}
async fn verify_publishers(info: Value, per: bool) {
    let url = info["url"].as_str().unwrap();
    let early = Publisher::join(url, info["early"].as_str().unwrap(), 440.).await;
    let (tx, mut rx) = mpsc::unbounded_channel();
    let bot = info["bot"].as_str().unwrap().to_owned();
    let room_url = url.to_owned();
    let session = tokio::spawn(async move {
        let opts = LiveKitOptions {
            audio_in_user_tracks: per,
            ..Default::default()
        };
        let params = SessionParams {
            pipeline_sample_rate: 24000,
            enable_mute: false,
            ..Default::default()
        };
        run_livekit_session_with_params(
            &room_url,
            &bot,
            vec![Box::new(Analyze {
                id: obj_id(),
                name: "Spectral check",
                buffers: HashMap::new(),
                windows: tx,
            })],
            params,
            opts,
        )
        .await
        .unwrap()
    });
    let mut solo = 0;
    while solo < 3 {
        let window = next(&mut rx, per).await;
        if isolated(window.level_440, window.level_660) {
            solo += 1;
        }
    }
    let late = Publisher::join(url, info["late"].as_str().unwrap(), 660.).await;
    let (mut early_windows, mut late_windows, mut joint_windows) = (0, 0, 0);
    loop {
        if (per && early_windows >= 3 && late_windows >= 3) || (!per && joint_windows >= 3) {
            break;
        }
        let window = next(&mut rx, per).await;
        match window.source.as_deref() {
            Some("early") => {
                if isolated(window.level_440, window.level_660) {
                    early_windows += 1;
                }
            }
            Some("late") => {
                if isolated(window.level_660, window.level_440) {
                    late_windows += 1;
                }
            }
            None => {
                if window.level_440 >= STRONG && window.level_660 >= STRONG {
                    joint_windows += 1;
                } else {
                    joint_windows = 0;
                }
            }
            _ => unreachable!(),
        }
    }
    late.close().await;
    // Allow in-flight Opus audio to finish playing before sampling the survivor.
    sleep(Duration::from_millis(550)).await;
    while rx.try_recv().is_ok() {}
    let mut after = 0;
    while after < 7 {
        let window = next(&mut rx, per).await;
        assert_ne!(window.source.as_deref(), Some("late"));
        if isolated(window.level_440, window.level_660) {
            after += 1;
        }
    }
    early
        .room
        .local_participant()
        .publish_data(DataPacket {
            payload: serde_json::to_vec(
                &json!({"type":"disconnect-bot","label":"rtvi-ai","id":"finished"}),
            )
            .unwrap(),
            reliable: true,
            ..Default::default()
        })
        .await
        .unwrap();
    session.await.unwrap();
    early.close().await;
}

async fn with_local_sfu(per_participant: bool) {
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
    verify_publishers(serde_json::from_str(&credentials).unwrap(), per_participant).await;
    drop(server.stdin.take());
    assert!(server.wait().await.unwrap().success());
}

#[tokio::test]
#[ignore = "requires livekit-server and Python livekit, livekit-api and NumPy"]
async fn user_tracks_preserve_participant_identity_and_isolate_tones() {
    timeout(Duration::from_secs(50), with_local_sfu(true))
        .await
        .expect("per-participant audio deadline");
}

#[tokio::test]
#[ignore = "requires livekit-server and Python livekit, livekit-api and NumPy"]
async fn mixed_track_combines_distinct_tones_and_removes_departed_source() {
    timeout(Duration::from_secs(50), with_local_sfu(false))
        .await
        .expect("mixed audio deadline");
}
