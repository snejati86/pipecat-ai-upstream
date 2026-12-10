// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

#![cfg(feature = "livekit")]

use livekit::prelude::{DataPacket, Room, RoomEvent, RoomOptions, SipDTMF, TrackKind};
use pipecat::{
    frames::{KeypadEntry, OutputDTMFFrame, OutputTransportMessageFrame},
    prelude::*,
    session::livekit::run_livekit_session,
};
use serde_json::{json, Value};
use std::{process::Stdio, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    process::Command,
    time::{sleep, timeout},
};

const DIGITS: &str = "0123456789*#2";

struct Telephone {
    id: u64,
    name: &'static str,
    digits: Vec<KeypadEntry>,
}
impl_processor!(Telephone);

#[async_trait]
impl Processor for Telephone {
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
            FrameEnum::InputDTMF(key) => {
                // Pipecat 1.18's InputDTMFFrame carries the keypad entry alone.
                assert!(key.transport_source().is_none());
                self.digits.push(key.button);
            }
            FrameEnum::InputTransportMessage(command)
                if command.message["type"] == "send-tones" =>
            {
                assert_eq!(command.transport_source(), Some("early"));
                for &key in &self.digits {
                    ctx.send_downstream(OutputDTMFFrame::new(key).into());
                }
                ctx.send_downstream(
                    OutputTransportMessageFrame::new(json!({"type":"tones-sent"})).into(),
                );
            }
            FrameEnum::InputTransportMessage(command)
                if command.message["type"] == "report-tones" =>
            {
                let digits: String = self.digits.iter().map(ToString::to_string).collect();
                ctx.send_downstream(
                    OutputTransportMessageFrame::new(
                        json!({"type":"tones-received","digits":digits}),
                    )
                    .into(),
                );
            }
            _ => {}
        }
        ctx.send(frame, direction);
    }
}

async fn send(room: &Room, data: Value) {
    room.local_participant()
        .publish_data(DataPacket {
            payload: serde_json::to_vec(&data).unwrap(),
            reliable: true,
            ..Default::default()
        })
        .await
        .unwrap();
}

#[tokio::test]
#[ignore = "requires livekit-server and Python livekit, livekit-api and NumPy"]
async fn exchanges_ordered_native_dtmf_without_self_echo() {
    timeout(Duration::from_secs(40), async {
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
            .unwrap();
        let mut stdout = BufReader::new(server.stdout.take().unwrap()).lines();
        let info: Value =
            serde_json::from_str(&stdout.next_line().await.unwrap().expect("room credentials"))
                .unwrap();
        let url = info["url"].as_str().unwrap();
        let (peer, mut events) =
            Room::connect(url, info["early"].as_str().unwrap(), RoomOptions::default())
                .await
                .unwrap();
        let (url, token) = (url.to_owned(), info["bot"].as_str().unwrap().to_owned());
        let bot = tokio::spawn(async move {
            run_livekit_session(
                &url,
                &token,
                vec![Box::new(Telephone {
                    id: obj_id(),
                    name: "DTMF probe",
                    digits: Vec::new(),
                })],
                SessionParams::default(),
                Default::default(),
            )
            .await
            .unwrap()
        });
        while !peer.remote_participants().values().any(|p| {
            p.identity().as_str() == "bot"
                && p.track_publications()
                    .values()
                    .any(|t| t.kind() == TrackKind::Audio)
        }) {
            sleep(Duration::from_millis(25)).await
        }
        // Send every valid symbol, a repeated digit with a deliberately inconsistent
        // code, and unsupported/absent symbols whose numeric codes would otherwise be valid.
        for (code, digit) in "0123456789*#"
            .chars()
            .enumerate()
            .map(|(n, c)| (n as u32, c.to_string()))
            .chain([
                (7, "A".into()),
                (5, "".into()),
                (4, "12".into()),
                (9, "2".into()),
            ])
        {
            peer.local_participant()
                .publish_dtmf(SipDTMF {
                    code,
                    digit,
                    ..Default::default()
                })
                .await
                .unwrap();
        }
        send(&peer, json!({"type":"send-tones"})).await;
        let mut received = String::new();

        loop {
            match events.recv().await.expect("active SFU") {
                RoomEvent::SipDTMFReceived {
                    code,
                    digit,
                    participant,
                } => {
                    assert_eq!(participant.unwrap().identity().as_str(), "bot");
                    let digit = digit.unwrap();
                    assert_eq!(digit.len(), 1);
                    let canonical = "0123456789*#".find(&digit).unwrap();
                    assert_eq!(code, canonical as u32);
                    received.push_str(&digit);
                }
                RoomEvent::DataReceived {
                    payload,
                    participant,
                    ..
                } => {
                    assert_eq!(participant.unwrap().identity().as_str(), "bot");
                    let data: Value = serde_json::from_slice(&payload).unwrap();
                    match data["type"].as_str() {
                        Some("tones-sent") => {
                            assert_eq!(
                                received, DIGITS,
                                "all DTMF should precede the ordered acknowledgement"
                            );
                            send(&peer, json!({"type":"report-tones"})).await;
                        }
                        Some("tones-received") => {
                            assert_eq!(
                                data["digits"], DIGITS,
                                "the pipeline must not receive its own published tones"
                            );
                            break;
                        }
                        _ => {}
                    }
                }
                _ => {}
            }
        }
        send(
            &peer,
            json!({"label":"rtvi-ai","type":"disconnect-bot","id":"finish"}),
        )
        .await;
        bot.await.unwrap();
        peer.close().await.unwrap();
        drop(server.stdin.take());
        assert!(server.wait().await.unwrap().success());
    })
    .await
    .expect("native LiveKit telephone events");
}
