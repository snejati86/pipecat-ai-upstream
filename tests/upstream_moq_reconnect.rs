// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

#![cfg(feature = "moq")]

use std::process::Stdio;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use pipecat::prelude::*;
use pipecat::session::moq::{run_moq_session, MoqClientParams};
use pipecat::session::websocket::RtviClientMessage;
use serde::Deserialize;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::Command;

#[derive(Default)]
struct Counts {
    starts: AtomicUsize,
    ends: AtomicUsize,
    requests: AtomicUsize,
}

struct Counter {
    id: u64,
    name: &'static str,
    delivered: usize,
    counts: Arc<Counts>,
}

impl_processor!(Counter);

#[async_trait]
impl Processor for Counter {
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
            FrameEnum::Start(_) => {
                self.counts.starts.fetch_add(1, Ordering::Relaxed);
            }
            FrameEnum::End(_) => {
                self.counts.ends.fetch_add(1, Ordering::Relaxed);
            }
            FrameEnum::InputTransportMessage(f) => {
                let message =
                    RtviClientMessage::from_message(&f.message).expect("RTVI client-message");
                assert_eq!(message.kind, "count");
                assert_eq!(
                    message.data.and_then(serde_json::Value::as_str),
                    Some(message.id)
                );
                self.delivered += 1;
                self.counts.requests.fetch_add(1, Ordering::Relaxed);
                ctx.send_downstream(message.respond(self.delivered.into()).into());
                return;
            }
            _ => {}
        }
        ctx.send(frame, direction);
    }
}

#[derive(Deserialize)]
struct Address {
    url: String,
    pin: String,
}

#[derive(Clone, Copy)]
enum RelayMode {
    Resume,
    OneShot,
    Silent,
}

async fn exercise(mode: RelayMode) {
    let python = std::env::var_os("PIPECAT_MOQ_PYTHON").unwrap_or_else(|| "python3".into());
    let mut cmd = Command::new(python);
    cmd.arg(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/upstream_moq_reconnect_peer.py"
    ));
    match mode {
        RelayMode::OneShot => {
            cmd.arg("--one-shot");
        }
        RelayMode::Silent => {
            cmd.arg("--silent-relay");
        }
        RelayMode::Resume => {}
    }
    let mut peer = cmd
        .kill_on_drop(true)
        .stdout(Stdio::piped())
        .spawn()
        .expect("Python MoQ relay");
    let stdout = peer.stdout.take().unwrap();
    let mut lines = BufReader::new(stdout).lines();
    let first = lines
        .next_line()
        .await
        .unwrap()
        .expect("relay announced listen address");
    let address: Address = serde_json::from_str(&first).unwrap();
    let counts = Arc::new(Counts::default());
    let counter = Counter {
        id: obj_id(),
        name: "MoQ counter",
        delivered: 0,
        counts: counts.clone(),
    };
    let budget = Duration::from_secs(if matches!(mode, RelayMode::Silent) {
        5
    } else {
        12
    });
    let options = MoqClientParams {
        tls_fingerprints: vec![address.pin],
        connection_timeout: budget,
        reconnect: !matches!(mode, RelayMode::OneShot),
        ..Default::default()
    };
    let session = run_moq_session(
        &address.url,
        options,
        vec![Box::new(counter)],
        SessionParams::default(),
    );
    match mode {
        RelayMode::Resume => {
            session
                .await
                .expect("resume the original pipeline after a relay restart");
            assert_eq!(counts.ends.load(Ordering::Relaxed), 1);
        }
        RelayMode::OneShot => {
            let _ = session.await;
        }
        RelayMode::Silent => {
            let outage = async {
                assert_eq!(
                    lines.next_line().await.unwrap().as_deref(),
                    Some("relay lost")
                );
                let lost = tokio::time::Instant::now();
                assert_eq!(
                    lines.next_line().await.unwrap().as_deref(),
                    Some("silent redial accepted")
                );
                lost
            };
            let finished = async {
                session
                    .await
                    .expect_err("an unserved broadcast must exhaust the recovery budget");
                tokio::time::Instant::now()
            };
            let (lost, end) = tokio::join!(outage, finished);
            let elapsed = end.duration_since(lost);
            assert!(
                elapsed >= budget - Duration::from_millis(500),
                "ended early at {elapsed:?}"
            );
            assert!(
                elapsed < budget + Duration::from_secs(2),
                "restarted the deadline: {elapsed:?}"
            );
        }
    }
    assert!(
        peer.wait().await.unwrap().success(),
        "Python replay checks failed"
    );
    assert_eq!(counts.starts.load(Ordering::Relaxed), 1);
    assert_eq!(
        counts.requests.load(Ordering::Relaxed),
        if matches!(mode, RelayMode::Resume) {
            2
        } else {
            1
        }
    );
}

#[tokio::test]
#[ignore = "requires pipecat-ai[moq]==1.18.0 in PIPECAT_MOQ_PYTHON or python3"]
async fn replay_survives_relay_restart() {
    tokio::time::timeout(Duration::from_secs(40), exercise(RelayMode::Resume))
        .await
        .expect("reconnect deadline");
}

#[tokio::test]
#[ignore = "requires pipecat-ai[moq]==1.18.0 in PIPECAT_MOQ_PYTHON or python3"]
async fn one_shot_stops_at_relay_restart() {
    tokio::time::timeout(Duration::from_secs(40), exercise(RelayMode::OneShot))
        .await
        .expect("one-shot deadline");
}

#[tokio::test]
#[ignore = "requires pipecat-ai[moq]==1.18.0 in PIPECAT_MOQ_PYTHON or python3"]
async fn redials_share_a_single_recovery_deadline() {
    tokio::time::timeout(Duration::from_secs(40), exercise(RelayMode::Silent))
        .await
        .expect("silent relay test deadline");
}
