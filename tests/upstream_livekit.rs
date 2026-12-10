// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

#![cfg(feature = "livekit")]

use std::process::Stdio;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use pipecat::frames::OutputTransportMessageFrame;
use pipecat::prelude::*;
use pipecat::session::livekit::run_livekit_session;
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::Command;

struct RoomEcho {
    id: u64,
    name: &'static str,
    samples: Arc<AtomicUsize>,
    probes: Arc<AtomicUsize>,
}

impl_processor!(RoomEcho);

#[async_trait]
impl Processor for RoomEcho {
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
                assert_eq!(frame.transport_source(), Some("python-user"));
                assert_eq!(
                    (frame.audio.sample_rate, frame.audio.num_channels),
                    (24_000, 1)
                );
                self.samples
                    .fetch_add(frame.audio.audio.len() / 2, Ordering::Relaxed);
                ctx.send_downstream(OutputAudioRawFrame::new(frame.audio.audio, 24_000, 1).into());
            }
            FrameEnum::InputTransportMessage(frame)
                if frame.message == json!({"type": "livekit-probe", "nonce": 37}) =>
            {
                let participant = frame
                    .transport_source()
                    .expect("identity on incoming room data");
                assert_eq!(participant, "python-user");
                self.probes.fetch_add(1, Ordering::Relaxed);
                let mut private = OutputTransportMessageFrame::new(
                    json!({"type": "livekit-private", "sender": participant, "nonce": 37}),
                );
                private.set_transport_destination(Some(participant.to_owned()));
                ctx.send_downstream(private.into());
                let public = OutputTransportMessageFrame::new(
                    json!({"type": "livekit-broadcast", "sender": participant, "nonce": 37}),
                );
                ctx.send_downstream(public.into());
            }
            other => ctx.send(other, direction),
        }
    }
}

#[tokio::test]
#[ignore = "requires livekit-server, Python livekit, livekit-api and NumPy"]
async fn livekit_three_participant_audio_rtvi_and_routing() {
    tokio::time::timeout(Duration::from_secs(65), async {
        let python = std::env::var_os("PIPECAT_LIVEKIT_PYTHON").unwrap_or_else(|| "python3".into());
        let mut peer = Command::new(python)
            .arg(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/tests/upstream_livekit_peer.py"
            ))
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .expect("start local LiveKit and Python peers");
        let mut lines = BufReader::new(peer.stdout.take().unwrap()).lines();
        let info: Value =
            serde_json::from_str(&lines.next_line().await.unwrap().expect("room credentials"))
                .unwrap();
        let samples = Arc::<AtomicUsize>::default();
        let probes = Arc::<AtomicUsize>::default();
        let processor = RoomEcho {
            id: obj_id(),
            name: "LiveKit echo",
            samples: samples.clone(),
            probes: probes.clone(),
        };
        let startup = Arc::new(StartupTimingObserver::new());
        let transport = startup.subscribe_transport_timing();
        let params = SessionParams {
            pipeline_options: PipelineOptions {
                observers: vec![startup],
                ..Default::default()
            },
            pipeline_sample_rate: 24_000,
            enable_mute: false,
            ..Default::default()
        };
        let session_start = tokio::time::Instant::now();
        let (session, status) = tokio::join!(
            run_livekit_session(
                info["url"].as_str().unwrap(),
                info["token"].as_str().unwrap(),
                vec![Box::new(processor)],
                params,
                Default::default(),
            ),
            peer.wait(),
        );
        session.expect("finish native LiveKit session");
        let timing = transport
            .borrow()
            .expect("startup report from the populated room");
        let join = timing.bot_connected.expect("bot joined before its clients");
        assert!(!join.is_zero() && join <= session_start.elapsed());
        // The Python fixture connects both clients before revealing our room token.
        assert_eq!(timing.client_connected, join);
        assert!(
            status.unwrap().success(),
            "Python participants' media and recipient checks"
        );
        let result: Value = serde_json::from_str(
            &lines
                .next_line()
                .await
                .unwrap()
                .expect("participant results"),
        )
        .unwrap();
        assert!(result["received_440hz_windows"].as_u64().unwrap() >= 3);
        assert_eq!(result["directed"], true);
        assert_eq!(result["broadcast"], true);
        assert!(samples.load(Ordering::Relaxed) >= 7_200);
        assert_eq!(probes.load(Ordering::Relaxed), 1);
    })
    .await
    .expect("LiveKit interoperability deadline");
}
