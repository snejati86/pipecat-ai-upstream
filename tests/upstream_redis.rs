// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

#![cfg(feature = "redis-bus")]

use pipecat::{
    frames::{FrameEnum, TextFrame},
    pipeline::ChannelPipeline,
    processors::FrameDirection,
    worker::{RedisWorkerBus, WorkerBus, WorkerEvent},
};
use std::{error::Error, net::TcpListener, process::Stdio, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    process::Command,
    time::{sleep, timeout},
};

type TestError = Box<dyn Error + Send + Sync>;

#[tokio::test]
#[ignore = "requires redis-server and python3 with pipecat-ai[redis]==1.18.0"]
async fn official_python_redis_bus_discovers_late_worker_and_exchanges_text(
) -> Result<(), TestError> {
    timeout(Duration::from_secs(30), exchange()).await?
}

async fn exchange() -> Result<(), TestError> {
    let port = TcpListener::bind(("127.0.0.1", 0))?.local_addr()?.port();
    let url = format!("redis://127.0.0.1:{port}");
    let channel = "pipecat:workers:integration";
    let mut server = Command::new(
        std::env::var_os("PIPECAT_REDIS_SERVER").unwrap_or_else(|| "redis-server".into()),
    )
    .args([
        "--bind",
        "127.0.0.1",
        "--port",
        &port.to_string(),
        "--protected-mode",
        "yes",
        "--save",
        "",
        "--appendonly",
        "no",
    ])
    .stdout(Stdio::null())
    .kill_on_drop(true)
    .spawn()?;
    let client = redis::Client::open(url.as_str())?;
    let mut control = timeout(Duration::from_secs(4), async {
        loop {
            if let Ok(conn) = client.get_multiplexed_async_connection().await {
                break conn;
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await?;
    let bus = WorkerBus::new("rs-runner");
    let adapter = RedisWorkerBus::connect(bus.clone(), &url, channel).await?;
    let script = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/upstream_redis_peer.py");
    let mut python = Command::new("python3")
        .args([script, &url, channel])
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()?;
    let mut lines = BufReader::new(python.stdout.take().unwrap()).lines();
    assert_eq!(lines.next_line().await?.as_deref(), Some("READY"));
    assert_eq!(
        adapter.wait_for_worker("py-worker").await?.runner,
        "py-runner"
    );
    let mut local = bus.start(
        "rs-worker",
        ChannelPipeline::new(vec![]),
        Default::default(),
    )?;
    let mut events = bus.subscribe_worker_events("rs-worker")?;
    local.wait_ready().await?;
    let first = next_text(&mut events).await?;
    assert_eq!(first.text, "from Python");
    assert_eq!(first.skip_tts, Some(true));
    assert!(!first.append_to_context);
    assert!(first.includes_inter_frame_spaces);
    let mut reply = first;
    reply.text = "echo from Python".into();
    adapter
        .queue_text("rs-worker", "py-worker", reply, FrameDirection::Upstream)
        .await?;
    for expected in [
        "LLMFullResponseStartFrame",
        "LLMTextFrame",
        "LLMFullResponseEndFrame",
    ] {
        let echo: FrameEnum = loop {
            let event = events.recv().await?;
            let WorkerEvent::Frame(incoming) = &*event else {
                continue;
            };
            let frame: FrameEnum = match &incoming.frame {
                FrameEnum::LLMFullResponseStart(f) => f.clone().into(),
                FrameEnum::LLMText(f) => f.clone().into(),
                FrameEnum::LLMFullResponseEnd(f) => f.clone().into(),
                _ => continue,
            };
            assert_eq!(incoming.direction, FrameDirection::Downstream);
            assert_eq!(frame.name(), expected);
            break frame;
        };
        adapter
            .queue_frame("rs-worker", "py-worker", echo, FrameDirection::Upstream)
            .await?;
    }
    assert_eq!(next_text(&mut events).await?.text, "confirmed");
    assert!(python.wait().await?.success());
    bus.end("rs-worker").await?;
    local.join().await?;
    adapter.shutdown().await?;
    let remaining: Vec<(String, i64)> = redis::cmd("PUBSUB")
        .arg("NUMSUB")
        .arg(channel)
        .query_async(&mut control)
        .await?;
    assert_eq!(remaining, vec![(channel.to_string(), 0)]);
    // Losing the subscription retires remote readiness while preserving local
    // workers. Mark a remote name live first so this checks stale reads.
    let survivor = bus.start("survivor", ChannelPipeline::new(vec![]), Default::default())?;
    let losing_connection = RedisWorkerBus::connect(bus.clone(), &url, channel).await?;
    let remote = serde_json::json!({
        "__type__": "pipecat.bus.messages.BusWorkerRegistryMessage",
        "__data__": {"source": "peer", "target": null, "runner": "peer", "workers": [{
            "__type__": "pipecat.registry.types.WorkerRegistryEntry",
            "__data__": {"name":"ghost", "active":true, "bridged":true}
        }]}
    });
    let _: usize = redis::cmd("PUBLISH")
        .arg(channel)
        .arg(remote.to_string())
        .query_async(&mut control)
        .await?;
    assert_eq!(
        losing_connection.wait_for_worker("ghost").await?.runner,
        "peer"
    );
    server.kill().await?;
    assert!(timeout(
        Duration::from_secs(5),
        losing_connection.wait_for_worker("missing")
    )
    .await?
    .is_err());
    assert!(losing_connection.wait_for_worker("ghost").await.is_err());
    assert_eq!(
        losing_connection.wait_for_worker("survivor").await?.runner,
        "rs-runner"
    );
    assert!(losing_connection
        .ready_workers()
        .iter()
        .all(|w| w.runner == "rs-runner"));
    bus.end("survivor").await?;
    survivor.join().await?;
    assert!(losing_connection.shutdown().await.is_err());
    Ok(())
}

async fn next_text(
    events: &mut tokio::sync::broadcast::Receiver<std::sync::Arc<WorkerEvent>>,
) -> Result<TextFrame, TestError> {
    loop {
        let event = events.recv().await?;
        if let WorkerEvent::Frame(f) = &*event {
            if let FrameEnum::Text(text) = &f.frame {
                assert_eq!(f.direction, FrameDirection::Downstream);
                return Ok(text.clone());
            }
        }
    }
}
