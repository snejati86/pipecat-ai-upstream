// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

#![cfg(feature = "redis-bus")]

use std::{
    collections::{BTreeMap, BTreeSet},
    error::Error,
    net::TcpListener,
    process::Stdio,
    time::Duration,
};

use futures_util::StreamExt;
use pipecat::{
    prelude::{
        async_trait, impl_processor, obj_id, ChannelPipeline, FrameDirection, FrameEnum, Processor,
        ProcessorContext, TextFrame,
    },
    worker::{
        BusError, JobEventKind, NetworkJobOptions, PipelineWorker, RedisJobStatus, RedisWorkerBus,
        WorkerBus, WorkerError, WorkerOptions,
    },
};
use redis::aio::MultiplexedConnection;
use serde_json::{json, Map, Value};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    process::{Child, Command},
    sync::mpsc,
    time::{sleep, timeout},
};

type TestError = Box<dyn Error + Send + Sync>;
const CHANNEL: &str = "pipecat:jobs:integration";
const BOUND: Duration = Duration::from_secs(8);

fn job_options(
    payload: Option<Map<String, Value>>,
    timeout: Option<Duration>,
) -> NetworkJobOptions {
    NetworkJobOptions {
        payload,
        timeout,
        ..Default::default()
    }
}

#[derive(Debug)]
enum HandlerEvent {
    Started(String, u64),
    Dropped(String, u64),
}

#[tokio::test]
#[ignore = "requires redis-server and python3 with pipecat-ai[redis]==1.18.0"]
async fn rust_runs_and_cancels_official_python_jobs() -> Result<(), TestError> {
    timeout(Duration::from_secs(45), async {
        let mut f = Fixture::start().await?;
        let mut peer = Command::new(
            std::env::var_os("PIPECAT_REDIS_PYTHON").unwrap_or_else(|| "python3".into()),
        )
        .args([
            concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/tests/upstream_redis_responder.py"
            ),
            &f.url,
            CHANNEL,
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()?;
        let mut lines = BufReader::new(peer.stdout.take().unwrap()).lines();
        assert_eq!(
            timeout(BOUND, lines.next_line()).await??.as_deref(),
            Some("READY")
        );
        assert_eq!(
            timeout(BOUND, f.adapter.wait_for_worker("py-worker"))
                .await??
                .runner,
            "py-runner"
        );
        let object = serde_json::Map::from_iter([("text".to_owned(), json!(["hello", "again"]))]);
        for (name, payload, status, expected) in [
            (
                "echo",
                Some(object.clone()),
                RedisJobStatus::Completed,
                json!(object),
            ),
            ("echo", None, RedisJobStatus::Completed, Value::Null),
            ("cancelled", None, RedisJobStatus::Cancelled, Value::Null),
            (
                "fail",
                None,
                RedisJobStatus::Failed,
                json!({"error":"rejected"}),
            ),
            (
                "error",
                None,
                RedisJobStatus::Error,
                json!({"error":"broken"}),
            ),
        ] {
            let job = f
                .adapter
                .start_job(
                    "rs-worker",
                    "py-worker",
                    name,
                    job_options(payload, Some(BOUND)),
                )
                .await?;
            let result = timeout(BOUND, job.wait()).await??;
            assert_eq!(result.status, status);
            assert_eq!(json!(result.response), expected);
        }
        let (job, mut updates) = f
            .adapter
            .start_job_with_updates(
                "rs-worker",
                "py-worker",
                "progress",
                NetworkJobOptions {
                    timeout: Some(BOUND),
                    update_capacity: 8,
                    ..Default::default()
                },
            )
            .await?;
        for (urgent, payload) in [(false, json!({"phase":"started"})), (true, Value::Null)] {
            let update = timeout(BOUND, updates.recv())
                .await?
                .expect("Python job progress");
            assert_eq!(update.urgent, urgent);
            assert_eq!(json!(update.update), payload);
            job.request_update().await?;
        }
        let result = timeout(BOUND, job.wait()).await??;
        assert_eq!(result.status, RedisJobStatus::Completed);
        assert_eq!(json!(result.response), json!({"done":true}));
        assert!(timeout(BOUND, updates.recv()).await?.is_none());
        for path in ["explicit", "timeout", "drop"] {
            let deadline = (path == "timeout").then_some(Duration::from_secs(1));
            let job = f
                .adapter
                .start_job(
                    "rs-worker",
                    "py-worker",
                    "hang",
                    job_options(None, deadline),
                )
                .await?;
            let id = job.id().to_owned();
            assert_eq!(
                timeout(BOUND, lines.next_line()).await??,
                Some(format!("START {id}"))
            );
            if path == "drop" {
                drop(job);
            } else {
                let explicit = path == "explicit";
                if explicit {
                    job.cancel();
                }
                let result = timeout(BOUND, job.wait()).await?;
                let error = result.expect_err("the local caller must observe cancellation");
                assert!(
                    match error {
                        BusError::Cancelled => explicit,
                        BusError::JobTimeout => !explicit,
                        _ => false,
                    },
                    "{path}: {error}"
                );
            }
            assert_eq!(
                timeout(BOUND, lines.next_line()).await??,
                Some(format!("CANCEL {id}"))
            );
        }
        peer.stdin.take().unwrap().write_all(b"QUIT\n").await?;
        assert!(timeout(BOUND, peer.wait()).await??.success());
        f.adapter.shutdown().await?;
        f.bus.end("rs-worker").await?;
        f.worker.join().await?;
        f.redis.kill().await?;
        Ok(())
    })
    .await?
}

struct ActiveHandler {
    marker: String,
    id: u64,
    events: mpsc::UnboundedSender<HandlerEvent>,
}

impl Drop for ActiveHandler {
    fn drop(&mut self) {
        let _ = self
            .events
            .send(HandlerEvent::Dropped(self.marker.clone(), self.id));
    }
}

struct Fixture {
    url: String,
    redis: Child,
    control: MultiplexedConnection,
    bus: WorkerBus,
    worker: PipelineWorker,
    adapter: RedisWorkerBus,
    events: mpsc::UnboundedReceiver<HandlerEvent>,
}

impl Fixture {
    async fn start() -> Result<Self, TestError> {
        let port = TcpListener::bind(("127.0.0.1", 0))?.local_addr()?.port();
        let url = format!("redis://127.0.0.1:{port}");
        let redis = Command::new(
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
        let control = timeout(BOUND, async {
            loop {
                if let Ok(conn) = client.get_multiplexed_async_connection().await {
                    break conn;
                }
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await?;

        let bus = WorkerBus::new("rs-runner");
        let (events, observed) = mpsc::unbounded_channel();
        let mut options = WorkerOptions::default();
        options
            .jobs
            .insert("echo", |job| async move { Ok(job.payload) });
        options
            .jobs
            .insert("fail", |_| async { Err("native failure".into()) });
        options.jobs.insert("progress", |job| async move {
            job.emit(JobEventKind::Update, json!({"phase":"started"}))
                .await;
            assert!(job.update_requested().await);
            job.emit(JobEventKind::UrgentUpdate, Value::Null).await;
            assert!(job.update_requested().await);
            Ok(json!({"done":true}))
        });
        options.jobs.insert("hang", move |job| {
            let events = events.clone();
            async move {
                let marker = job.payload["marker"]
                    .as_str()
                    .ok_or_else(|| "missing test marker".to_string())?
                    .to_string();
                let _guard = ActiveHandler {
                    marker: marker.clone(),
                    id: job.id,
                    events: events.clone(),
                };
                events.send(HandlerEvent::Started(marker, job.id)).unwrap();
                std::future::pending().await
            }
        });
        let mut worker = bus.start("rs-worker", ChannelPipeline::new(vec![]), options)?;
        worker.wait_ready().await?;
        let adapter = RedisWorkerBus::connect(bus.clone(), &url, CHANNEL).await?;
        Ok(Self {
            url,
            redis,
            control,
            bus,
            worker,
            adapter,
            events: observed,
        })
    }

    async fn publish(&mut self, envelope: Value) -> Result<(), TestError> {
        let _: usize = redis::cmd("PUBLISH")
            .arg(CHANNEL)
            .arg(envelope.to_string())
            .query_async(&mut self.control)
            .await?;
        Ok(())
    }

    async fn announce(&mut self) -> Result<(), TestError> {
        self.publish(json!({
            "__type__": "pipecat.bus.messages.BusWorkerRegistryMessage",
            "__data__": {"source":"raw-runner", "target":null, "runner":"raw-runner", "workers":[{
                "__type__":"pipecat.registry.types.WorkerRegistryEntry",
                "__data__":{"name":"raw-client", "active":true, "bridged":true}
            }]}
        }))
        .await?;
        assert_eq!(
            self.adapter.wait_for_worker("raw-client").await?.runner,
            "raw-runner"
        );
        Ok(())
    }

    async fn hang(&mut self, id: &str) -> Result<(), TestError> {
        // Exact tags and fields of the 1.18 JSONMessageSerializer's job request.
        self.publish(json!({
            "__type__":"pipecat.bus.messages.BusJobRequestMessage",
            "__data__":{"source":"raw-client", "target":"rs-worker", "job_id":id, "job_name":"hang",
                        "payload":{"marker":id}}
        }))
        .await
    }
}

async fn next_event(events: &mut mpsc::UnboundedReceiver<HandlerEvent>) -> HandlerEvent {
    timeout(BOUND, events.recv())
        .await
        .expect("native job lifecycle deadline")
        .expect("worker closed early")
}

#[tokio::test]
#[ignore = "requires redis-server and python3 with pipecat-ai[redis]==1.18.0"]
async fn official_python_runs_and_cancels_named_rust_jobs() -> Result<(), TestError> {
    timeout(Duration::from_secs(40), async {
        let mut f = Fixture::start().await?;
        let output = Command::new(
            std::env::var_os("PIPECAT_REDIS_PYTHON").unwrap_or_else(|| "python3".into()),
        )
        .args([
            concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/tests/upstream_redis_jobs_peer.py"
            ),
            &f.url,
            CHANNEL,
            "--check-fail",
            "--check-progress",
        ])
        .kill_on_drop(true)
        .output()
        .await?;
        assert!(
            output.status.success(),
            "{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        let HandlerEvent::Started(marker, id) = next_event(&mut f.events).await else {
            panic!("expected active Rust handler")
        };
        assert_eq!(marker, "python-timeout");
        match next_event(&mut f.events).await {
            HandlerEvent::Dropped(marker, dropped) => {
                assert_eq!(marker, "python-timeout");
                assert_eq!(id, dropped);
            }
            other => panic!("expected the timed-out job to be dropped, got {other:?}"),
        }
        f.adapter.shutdown().await?;
        f.bus.end("rs-worker").await?;
        f.worker.join().await?;
        f.redis.kill().await?;
        Ok(())
    })
    .await?
}

#[tokio::test]
#[ignore = "requires redis-server"]
async fn duplicate_and_excess_jobs_do_not_dispatch_and_shutdown_reaps_all_handlers(
) -> Result<(), TestError> {
    timeout(Duration::from_secs(30), async {
        let mut f = Fixture::start().await?;
        f.announce().await?;
        let mut subscriber = redis::Client::open(f.url.as_str())?
            .get_async_pubsub()
            .await?;
        subscriber.subscribe(CHANNEL).await?;
        f.hang("job-0").await?;
        f.hang("job-0").await?;
        for n in 1..64 {
            f.hang(&format!("job-{n}")).await?;
        }
        let mut active = BTreeMap::new();
        for _ in 0..64 {
            let HandlerEvent::Started(marker, id) = next_event(&mut f.events).await else {
                panic!("job ended prematurely")
            };
            assert!(
                active.insert(marker, id).is_none(),
                "duplicate job dispatched"
            );
        }
        f.hang("overflow").await?;
        let mut wire = subscriber.on_message();
        let refusal = timeout(BOUND, async {
            while let Some(message) = wire.next().await {
                let envelope: Value = serde_json::from_slice(message.get_payload_bytes())?;
                let data = &envelope["__data__"];
                if envelope["__type__"] == "pipecat.bus.messages.BusJobResponseMessage"
                    && data["job_id"] == "overflow"
                    && data["target"] == "raw-client"
                {
                    return Ok::<_, TestError>(data.clone());
                }
            }
            Err("Redis subscriber closed before capacity response".into())
        })
        .await??;
        assert_eq!(refusal["source"], "rs-worker");
        assert_eq!(
            refusal["status"]["__type__"],
            "pipecat.pipeline.job_context.JobStatus"
        );
        assert_eq!(refusal["status"]["__data__"], "ERROR");
        let mut pending_replies: BTreeSet<_> = active.keys().cloned().collect();
        f.adapter.shutdown().await?;
        while !active.is_empty() {
            match f
                .events
                .try_recv()
                .expect("shutdown returned before all handlers dropped")
            {
                HandlerEvent::Dropped(marker, id) => assert_eq!(active.remove(&marker), Some(id)),
                HandlerEvent::Started(marker, _) => {
                    panic!("unexpected extra job dispatch: {marker}")
                }
            }
        }
        // Redis preserves publish order. The runner's final empty registry
        // snapshot marks the end of all terminal responses from shutdown.
        timeout(BOUND, async {
            while let Some(message) = wire.next().await {
                let envelope: Value = serde_json::from_slice(message.get_payload_bytes())?;
                let data = &envelope["__data__"];
                if envelope["__type__"] == "pipecat.bus.messages.BusWorkerRegistryMessage"
                    && data["runner"] == "rs-runner"
                    && data["workers"] == json!([])
                {
                    assert!(
                        pending_replies.is_empty(),
                        "missing cancellations: {pending_replies:?}"
                    );
                    return Ok::<_, TestError>(());
                }
                if envelope["__type__"] == "pipecat.bus.messages.BusJobResponseMessage" {
                    assert_eq!(data["source"], "rs-worker");
                    assert_eq!(data["target"], "raw-client");
                    assert_eq!(
                        data["status"]["__type__"],
                        "pipecat.pipeline.job_context.JobStatus"
                    );
                    assert_eq!(data["status"]["__data__"], "CANCELLED");
                    assert_eq!(data.get("response"), Some(&Value::Null));
                    let id = data["job_id"].as_str().expect("string job id");
                    assert!(
                        pending_replies.remove(id),
                        "unexpected duplicate or unknown job id {id}"
                    );
                }
            }
            Err("Redis subscriber closed before shutdown's registry snapshot".into())
        })
        .await??;
        f.bus.end("rs-worker").await?;
        f.worker.join().await?;
        f.redis.kill().await?;
        Ok(())
    })
    .await?
}

struct HoldStart {
    id: u64,
    name: &'static str,
}
impl_processor!(HoldStart);

#[async_trait]
impl Processor for HoldStart {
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
        if !matches!(frame, FrameEnum::Start(_)) {
            ctx.send(frame, direction);
        }
    }
}

#[tokio::test]
#[ignore = "requires redis-server"]
async fn stalled_text_delivery_allows_remote_cancellation_and_broker_loss_cleanup(
) -> Result<(), TestError> {
    timeout(Duration::from_secs(25), async {
        let mut f = Fixture::start().await?;
        f.announce().await?;
        f.hang("cancel-behind-text").await?;
        let HandlerEvent::Started(marker, id) = next_event(&mut f.events).await else {
            panic!("expected active Rust handler")
        };
        assert_eq!(marker, "cancel-behind-text");

        let blocked = f.bus.start(
            "blocked-worker",
            ChannelPipeline::new(vec![Box::new(HoldStart {
                id: obj_id(),
                name: "hold startup",
            })]),
            WorkerOptions {
                start_timeout: Duration::from_secs(60),
                ..Default::default()
            },
        )?;
        // The actor waits for its StartFrame at the sink before reading its mailbox.
        for _ in 0..64 {
            f.bus
                .queue_frame("blocked-worker", TextFrame::new("fill").into(), FrameDirection::Downstream)
                .await?;
        }
        f.publish(json!({
            "__type__": "pipecat.bus.messages.BusFrameMessage",
            "__data__": {
                "source": "raw-client", "target": "blocked-worker",
                "frame": {"__type__": "pipecat.frames.frames.TextFrame", "__data__": {"text": "behind 64"}},
                "direction": {"__type__": "pipecat.processors.frame_processor.FrameDirection", "__data__": "DOWNSTREAM"}
            }
        }))
        .await?;
        // Redis publishes the cancellation after the stalled text on the same
        // connection. Observing the handler drop proves the listener consumed it.
        f.publish(json!({
            "__type__": "pipecat.bus.messages.BusJobCancelMessage",
            "__data__": {
                "source": "raw-client", "target": "rs-worker",
                "job_id": "cancel-behind-text", "reason": "cancel while text delivery is stalled"
            }
        }))
        .await?;
        match next_event(&mut f.events).await {
            HandlerEvent::Dropped(marker, dropped) => {
                assert_eq!(marker, "cancel-behind-text");
                assert_eq!(id, dropped);
            }
            other => panic!("expected cancellation behind blocked text, got {other:?}"),
        }
        f.hang("lost-connection").await?;
        let HandlerEvent::Started(marker, id) = next_event(&mut f.events).await else {
            panic!("expected second native handler to start")
        };
        assert_eq!(marker, "lost-connection");
        f.redis.kill().await?;
        match next_event(&mut f.events).await {
            HandlerEvent::Dropped(marker, dropped) => {
                assert_eq!(marker, "lost-connection");
                assert_eq!(id, dropped);
            }
            other => panic!("expected disconnect cancellation, got {other:?}"),
        }
        assert_eq!(
            f.adapter.wait_for_worker("rs-worker").await?.runner,
            "rs-runner"
        );
        assert!(f.adapter.shutdown().await.is_err());
        f.bus.cancel("blocked-worker")?;
        assert_eq!(blocked.join().await, Err(WorkerError::Cancelled));
        f.bus.end("rs-worker").await?;
        f.worker.join().await?;
        Ok(())
    })
    .await?
}

#[tokio::test]
#[ignore = "requires redis-server"]
async fn outbound_jobs_match_full_addresses_and_release_waiters_on_broker_loss(
) -> Result<(), TestError> {
    timeout(Duration::from_secs(25), async {
        let mut f = Fixture::start().await?;
        let missing = f.adapter.start_job("rs-worker", "absent", "echo", job_options(None, Some(Duration::from_millis(30)))).await;
        let error = missing.expect_err("discovery must share the deadline");
        assert!(matches!(error, BusError::JobTimeout), "{error}");
        f.announce().await?;
        let (job, mut updates) = f.adapter.start_job_with_updates("rs-worker", "raw-client", "echo", NetworkJobOptions { timeout: Some(BOUND), update_capacity: 1, ..Default::default() }).await?;
        // Let both lanes fill before consuming. Wrongly addressed updates must
        // not occupy a slot, and a full lane must not block the normal final.
        for (source, target, class, value) in [
            ("other", "rs-worker", "BusJobUpdateMessage", "wrong source"),
            ("raw-client", "other", "BusJobUpdateUrgentMessage", "wrong target"),
            ("raw-client", "rs-worker", "BusJobUpdateMessage", "ordinary"),
            ("raw-client", "rs-worker", "BusJobUpdateMessage", "full"),
            ("raw-client", "rs-worker", "BusJobUpdateUrgentMessage", "urgent"),
        ] {
            f.publish(json!({
                "__type__":format!("pipecat.bus.messages.{class}"),
                "__data__":{"source":source, "target":target, "job_id":job.id(), "update":{"text":value}}
            })).await?;
        }
        for (source, target, marker) in [
            ("other", "rs-worker", "wrong source"),
            ("raw-client", "other", "wrong target"),
            ("raw-client", "rs-worker", "matched"),
        ] {
            f.publish(json!({
                "__type__":"pipecat.bus.messages.BusJobResponseMessage",
                "__data__":{"source":source,"target":target,"job_id":job.id(),
                    "status":{"__type__":"pipecat.pipeline.job_context.JobStatus","__data__":"COMPLETED"},
                    "response":{"marker":marker}}
            })).await?;
        }
        let result = job.wait().await?;
        assert_eq!(result.status, RedisJobStatus::Completed);
        assert_eq!(json!(result.response), json!({"marker":"matched"}));

        assert_eq!(updates.dropped(), 1);
        for (urgent, value) in [(true, "urgent"), (false, "ordinary")] {
            let update = updates.recv().await.unwrap();
            assert_eq!(update.urgent, urgent);
            assert_eq!(json!(update.update), json!({"text":value}));
        }
        assert!(updates.recv().await.is_none());

        let mut active = Vec::new();
        for _ in 0..64 {
            active.push(f.adapter.start_job("rs-worker", "raw-client", "hang", NetworkJobOptions::default()).await?);
        }
        let overflow = f.adapter.start_job("rs-worker", "raw-client", "hang", NetworkJobOptions::default()).await;
        let error = overflow.expect_err("outgoing job capacity must be bounded");
        assert!(matches!(error, BusError::AtCapacity), "{error}");
        f.redis.kill().await?;
        for job in active {
            let error = timeout(BOUND, job.wait()).await?.unwrap_err();
            assert!(matches!(error, BusError::Disconnected), "{error}");
        }
        assert!(f.adapter.shutdown().await.is_err());
        f.bus.end("rs-worker").await?;
        f.worker.join().await?;
        Ok(())
    }).await?
}

#[tokio::test]
#[ignore = "requires redis-server"]
async fn outgoing_job_cancellation_precedes_graceful_registry_withdrawal() -> Result<(), TestError>
{
    timeout(Duration::from_secs(20), async {
        let mut f = Fixture::start().await?;
        f.announce().await?;
        // A source worker that ends must also release its own outbound jobs,
        // while jobs belonging to the adapter's other local workers remain usable.
        let mut caller = f.bus.start(
            "temporary",
            ChannelPipeline::new(vec![]),
            WorkerOptions::default(),
        )?;
        caller.wait_ready().await?;
        let abandoned = f
            .adapter
            .start_job(
                "temporary",
                "raw-client",
                "hang",
                NetworkJobOptions::default(),
            )
            .await?;
        f.bus.end("temporary").await?;
        caller.join().await?;
        let error = abandoned.wait().await.unwrap_err();
        assert!(matches!(error, BusError::SourceStopped), "{error}");
        let mut sub = redis::Client::open(f.url.as_str())?
            .get_async_pubsub()
            .await?;
        sub.subscribe(CHANNEL).await?;
        let job = f
            .adapter
            .start_job(
                "rs-worker",
                "raw-client",
                "hang",
                NetworkJobOptions::default(),
            )
            .await?;
        let id = job.id().to_string();
        f.adapter.shutdown().await?;
        let error = job.wait().await.unwrap_err();
        assert!(matches!(error, BusError::Disconnected), "{error}");
        let mut messages = sub.on_message();
        let mut cancelled = false;
        while let Some(message) = messages.next().await {
            let env: Value = serde_json::from_slice(message.get_payload_bytes())?;
            let data = &env["__data__"];
            if env["__type__"] == "pipecat.bus.messages.BusJobCancelMessage" && data["job_id"] == id
            {
                assert_eq!(data["source"], "rs-worker");
                assert_eq!(data["target"], "raw-client");
                cancelled = true;
            }
            if env["__type__"] == "pipecat.bus.messages.BusWorkerRegistryMessage"
                && data["runner"] == "rs-runner"
                && data["workers"] == json!([])
            {
                assert!(
                    cancelled,
                    "shutdown withdrew the registry before cancelling"
                );
                break;
            }
        }
        assert!(cancelled);
        f.bus.end("rs-worker").await?;
        f.worker.join().await?;
        f.redis.kill().await?;
        Ok(())
    })
    .await?
}

#[tokio::test]
#[ignore = "requires redis-server"]
async fn rust_peers_can_dispatch_immediately_after_runner_or_source_discovery(
) -> Result<(), TestError> {
    timeout(Duration::from_secs(15), async {
        let mut f = Fixture::start().await?;
        let remote = WorkerBus::new("remote-rust");
        let mut options = WorkerOptions::default();
        options
            .jobs
            .insert("echo", |request| async { Ok(request.payload) });
        let mut responder = remote.start("responder", ChannelPipeline::new(vec![]), options)?;
        responder.wait_ready().await?;
        // The source was already advertised before this second runner subscribed.
        // Dispatch as soon as its target becomes visible, with no external barrier.
        let (started, adapter) = tokio::join!(
            f.adapter.start_job(
                "rs-worker",
                "responder",
                "echo",
                job_options(None, Some(BOUND))
            ),
            RedisWorkerBus::connect(remote.clone(), &f.url, CHANNEL),
        );
        let adapter = adapter?;
        assert_eq!(started?.wait().await?.status, RedisJobStatus::Completed);

        // Register (and then replace) a source after both adapters are connected.
        // The request has to follow the snapshot for this exact mailbox generation.
        for _ in 0..2 {
            let mut late = f.bus.start(
                "late",
                ChannelPipeline::new(vec![]),
                WorkerOptions::default(),
            )?;
            late.wait_ready().await?;
            let result = f
                .adapter
                .start_job("late", "responder", "echo", job_options(None, Some(BOUND)))
                .await?
                .wait()
                .await?;
            assert_eq!(result.status, RedisJobStatus::Completed);
            f.bus.end("late").await?;
            late.join().await?;
        }
        adapter.shutdown().await?;
        remote.end("responder").await?;
        responder.join().await?;
        f.adapter.shutdown().await?;
        f.bus.end("rs-worker").await?;
        f.worker.join().await?;
        f.redis.kill().await?;
        Ok(())
    })
    .await?
}

#[tokio::test]
#[ignore = "requires redis-server and python3 with Pipecat 1.18.0 Redis and OpenAI extras"]
async fn rust_frontend_attaches_steers_and_reattaches_to_official_backend() -> Result<(), TestError>
{
    use pipecat::worker::backend::{BackendActivity, BackendEvent};

    timeout(Duration::from_secs(45), async {
        let mut f = Fixture::start().await?;
        let mut peer = Command::new(
            std::env::var_os("PIPECAT_REDIS_PYTHON").unwrap_or_else(|| "python3".into()),
        )
        .args([
            concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/tests/upstream_backend_peer.py"
            ),
            &f.url,
            CHANNEL,
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()?;
        let mut lines = BufReader::new(peer.stdout.take().unwrap()).lines();
        let mut commands = peer.stdin.take().unwrap();
        assert_eq!(
            timeout(BOUND, lines.next_line()).await??.as_deref(),
            Some("READY")
        );
        let remote = timeout(BOUND, f.adapter.wait_for_worker("py-backend")).await??;
        assert_eq!(remote.runner, "py-runner");

        for first in [true, false] {
            let mut session = f
                .adapter
                .attach_backend("rs-worker", "py-backend", Some(BOUND))
                .await?;
            assert!(session.capabilities().steering);
            assert!(session.capabilities().progress);
            let sender = session.sender();
            if first {
                let duplicate = f
                    .adapter
                    .attach_backend("rs-worker", "py-backend", Some(BOUND))
                    .await;
                let reason = duplicate
                    .err()
                    .expect("duplicate attachment should be rejected");
                assert!(
                    reason
                        .to_string()
                        .contains("a frontend is already attached"),
                    "{reason}"
                );
                assert_eq!(sender.send("hold").await?, BackendActivity::Idle);
                assert_eq!(
                    timeout(BOUND, lines.next_line()).await??.as_deref(),
                    Some("HOLDING")
                );
                assert_eq!(sender.send("follow-up").await?, BackendActivity::Working);
                commands.write_all(b"RELEASE\n").await?;
            } else {
                assert_eq!(sender.send("after reattach").await?, BackendActivity::Idle);
            }
            let mut outputs = 0;
            loop {
                match timeout(BOUND, session.next_event()).await?? {
                    Some(BackendEvent::Output {
                        text,
                        is_thought,
                        prefers_spoken,
                    }) => {
                        assert_eq!(text, "backend reply");
                        assert!(!is_thought && prefers_spoken);
                        outputs += 1;
                    }
                    Some(BackendEvent::Idle) => break,
                    other => panic!("unexpected backend event: {other:?}"),
                }
            }
            assert!(outputs > 0);
            session.close().await?;
            assert_eq!(
                timeout(BOUND, lines.next_line()).await??.as_deref(),
                Some("DETACHED")
            );
        }
        commands.write_all(b"QUIT\n").await?;
        assert!(timeout(BOUND, peer.wait()).await??.success());
        f.adapter.shutdown().await?;
        f.bus.end("rs-worker").await?;
        f.worker.join().await?;
        f.redis.kill().await?;
        Ok(())
    })
    .await?
}

#[tokio::test]
#[ignore = "requires redis-server and python3 with Pipecat 1.18.0 Redis extras"]
async fn official_python_frontend_calls_native_backend() -> Result<(), TestError> {
    use pipecat::worker::backend::{backend_jobs, BackendEvent, BackendRequest};

    timeout(Duration::from_secs(40), async {
        let mut f = Fixture::start().await?;
        let records = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let observed = records.clone();
        let jobs = backend_jobs(move |request: BackendRequest| {
            let observed = observed.clone();
            async move {
                observed.lock().unwrap().push(request.text.clone());
                request
                    .emit(BackendEvent::Output {
                        text: format!("native {}", request.text),
                        is_thought: false,
                        prefers_spoken: true,
                    })
                    .await;
                Ok(())
            }
        });
        let mut backend = f.bus.start(
            "rs-backend",
            ChannelPipeline::new(vec![]),
            WorkerOptions {
                jobs,
                ..Default::default()
            },
        )?;
        backend.wait_ready().await?;
        let result = Command::new(
            std::env::var_os("PIPECAT_REDIS_PYTHON").unwrap_or_else(|| "python3".into()),
        )
        .args([
            concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/tests/upstream_backend_frontend.py"
            ),
            &f.url,
            CHANNEL,
        ])
        .kill_on_drop(true)
        .output()
        .await?;
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        assert!(String::from_utf8_lossy(&result.stdout)
            .lines()
            .any(|line| line == "PASS"));
        assert_eq!(*records.lock().unwrap(), ["first question", "follow-up"]);
        f.bus.end("rs-backend").await?;
        backend.join().await?;
        f.adapter.shutdown().await?;
        f.bus.end("rs-worker").await?;
        f.worker.join().await?;
        f.redis.kill().await?;
        Ok(())
    })
    .await?
}
