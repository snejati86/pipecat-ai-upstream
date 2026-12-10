// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

#![cfg(feature = "pgmq-bus")]

use std::{process::Stdio, sync::Arc, time::Duration};

use pipecat::{
    frames::{
        Frame, FrameEnum, LLMFullResponseEndFrame, LLMFullResponseStartFrame, LLMTextFrame,
        TextFrame,
    },
    pipeline::ChannelPipeline,
    processors::FrameDirection,
    worker::{
        BusError, JobEventKind, NetworkJobOptions, PgmqWorkerBus, WorkerBus, WorkerEvent,
        WorkerOptions,
    },
};
use serde_json::{Map, Value};
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    process::Command,
    time::timeout,
};
use tokio_postgres::{Client, Config, NoTls};

type TestError = Box<dyn std::error::Error + Send + Sync>;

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

#[tokio::test]
#[ignore = "requires local PGHOST/PGPORT/PGUSER/PGDATABASE with pgmq installed, and python3 with pipecat-ai[pgmq]==1.18.0"]
async fn official_runner_discovers_late_native_worker_and_echoes_addressed_text(
) -> Result<(), TestError> {
    timeout(Duration::from_secs(35), exchange(false, Mode::Direct)).await?
}

#[tokio::test]
#[ignore = "requires local PGHOST/PGPORT/PGUSER/PGDATABASE with pgmq installed, and python3 with pipecat-ai[pgmq]==1.18.0"]
async fn native_runner_advertises_existing_worker_to_late_official_peer() -> Result<(), TestError> {
    timeout(Duration::from_secs(35), exchange(true, Mode::Direct)).await?
}

fn database() -> Result<Config, TestError> {
    let mut config = Config::new();
    config
        .host(&std::env::var("PGHOST")?)
        .port(std::env::var("PGPORT")?.parse()?)
        .user(&std::env::var("PGUSER")?)
        .dbname(&std::env::var("PGDATABASE")?);
    if let Ok(password) = std::env::var("PGPASSWORD") {
        config.password(password);
    }
    Ok(config)
}

fn channel() -> String {
    format!(
        "test_pgmq_{:012x}",
        rand::random::<u64>() & 0xffff_ffff_ffff
    )
}

fn official_peer(channel: &str) -> Command {
    let mut command =
        Command::new(std::env::var_os("PIPECAT_PGMQ_PYTHON").unwrap_or_else(|| "python3".into()));
    command
        .arg(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/upstream_pgmq_peer.py"
        ))
        .arg(channel)
        .stdout(Stdio::piped())
        .kill_on_drop(true);
    command
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
    Direct,
    Isolated,
}

impl Mode {
    fn config(self) -> Result<Config, TestError> {
        let mut config = database()?;
        if self == Self::Isolated {
            config.dbname(&std::env::var("PIPECAT_PGMQ_ISOLATED_DATABASE")?);
            config.user(&std::env::var("PIPECAT_PGMQ_ISOLATED_USER")?);
            if let Ok(password) = std::env::var("PIPECAT_PGMQ_ISOLATED_PASSWORD") {
                config.password(password);
            }
        }
        Ok(config)
    }

    fn peer(self, channel: &str) -> Result<Command, TestError> {
        let mut command = official_peer(channel);
        if self == Self::Isolated {
            command
                .arg("--isolated")
                .env(
                    "PGDATABASE",
                    std::env::var("PIPECAT_PGMQ_ISOLATED_DATABASE")?,
                )
                .env("PGUSER", std::env::var("PIPECAT_PGMQ_ISOLATED_USER")?);
            if let Some(password) = std::env::var_os("PIPECAT_PGMQ_ISOLATED_PASSWORD") {
                command.env("PGPASSWORD", password);
            }
        }
        Ok(command)
    }

    async fn attach(
        self,
        local: WorkerBus,
        writer: Arc<Client>,
        channel: &str,
    ) -> Result<PgmqWorkerBus, TestError> {
        match self {
            Self::Direct => Ok(PgmqWorkerBus::attach(local, writer, channel).await?),
            Self::Isolated => {
                let (reader, task) = self.config()?.connect(NoTls).await?;
                tokio::spawn(task);
                let bus = PgmqWorkerBus::attach_isolated(local, Arc::new(reader), writer, channel)
                    .await?;
                Ok(bus)
            }
        }
    }

    async fn check_cleanup(self, db: &Client, channel: &str) -> Result<(), TestError> {
        if self == Self::Direct {
            let count: i64 = db
                .query_one(
                    "SELECT count(*) FROM pgmq.list_queues() WHERE starts_with(queue_name, $1)",
                    &[&channel],
                )
                .await?
                .get(0);
            assert_eq!(count, 0, "direct peers released their named queues");
        } else {
            // Opaque queues cannot be enumerated by the application role. An
            // observer joining after shutdown can measure the remaining fanout.
            let observer: String = db
                .query_one("SELECT public.bus_join($1)", &[&channel])
                .await?
                .try_get(0)?;
            let fanout =
                async {
                    let count: i32 = db.query_one(
                    "SELECT coalesce(cardinality(public.bus_publish($1, $2, '{}'::jsonb)), 0)",
                    &[&channel, &observer],
                ).await?.try_get(0)?;
                    let self_delivery = if count == 1 {
                        // Accommodate a gateway which echoes its own publication.
                        db.query_opt(
                            "SELECT msg_id FROM public.bus_subscribe($1, $2, 1, 1, 1)",
                            &[&observer, &channel],
                        )
                        .await?
                        .is_some()
                    } else {
                        false
                    };
                    Ok::<_, TestError>((count, self_delivery))
                }
                .await;
            db.execute("SELECT public.bus_leave($1, $2)", &[&observer, &channel])
                .await?;
            let (count, self_delivery) = fanout?;
            assert_eq!(
                count,
                i32::from(self_delivery),
                "a stopped gateway peer is still present"
            );
        }
        Ok(())
    }
}

#[tokio::test]
#[ignore = "requires PIPECAT_PGMQ_ISOLATED_DATABASE/USER with the five gateway functions and pipecat-ai[pgmq]==1.18.0"]
async fn isolated_official_peer_discovers_and_echoes_text() -> Result<(), TestError> {
    timeout(Duration::from_secs(35), exchange(false, Mode::Isolated)).await?
}

async fn exchange(native_first: bool, mode: Mode) -> Result<(), TestError> {
    let (client, connection) = mode.config()?.connect(NoTls).await?;
    let connection = tokio::spawn(connection);
    let db = Arc::new(client);
    let channel = channel();
    let local = WorkerBus::new("rs-runner");
    let start = || {
        local.start(
            "rs-worker",
            ChannelPipeline::new(vec![]),
            Default::default(),
        )
    };
    let mut existing = if native_first { Some(start()?) } else { None };
    let attached = if let Some(worker) = &mut existing {
        worker.wait_ready().await?;
        Some(mode.attach(local.clone(), db.clone(), &channel).await?)
    } else {
        None
    };
    let mut python = mode.peer(&channel)?.spawn()?;
    let mut lines = BufReader::new(python.stdout.take().unwrap()).lines();
    assert_eq!(lines.next_line().await?.as_deref(), Some("READY"));

    let bus = match attached {
        Some(bus) => bus,
        None => mode.attach(local.clone(), db.clone(), &channel).await?,
    };
    assert_eq!(bus.wait_for_worker("py-worker").await?.runner, "py-runner");
    let mut worker = match existing {
        Some(worker) => worker,
        None => start()?,
    };
    let mut events = local.subscribe_worker_events("rs-worker")?;
    worker.wait_ready().await?;
    assert!(bus
        .queue_text(
            "unknown",
            "py-worker",
            TextFrame::new("wrong"),
            FrameDirection::Upstream
        )
        .await
        .is_err());
    let mut text = TextFrame::new("from Rust");
    text.skip_tts = Some(true);
    text.append_to_context = false;
    text.metadata_mut().insert("from".into(), "rust".into());
    bus.queue_text("rs-worker", "py-worker", text, FrameDirection::Upstream)
        .await?;
    loop {
        let event = events.recv().await?;
        if let WorkerEvent::Frame(f) = event.as_ref() {
            if let FrameEnum::Text(text) = &f.frame {
                assert_eq!(f.direction, FrameDirection::Downstream);
                assert_eq!(text.text, "from Python");
                assert_eq!(text.skip_tts, Some(true));
                assert!(!text.append_to_context);
                assert_eq!(text.metadata()["from"], "rust");
                break;
            }
        }
    }
    let mut start = LLMFullResponseStartFrame::new();
    start.skip_tts = Some(true);
    let mut token = LLMTextFrame::new("answer".into());
    token.skip_tts = Some(false);
    token.append_to_context = false;
    token.includes_inter_frame_spaces = false;
    let stream: [FrameEnum; 3] = [
        start.into(),
        token.into(),
        LLMFullResponseEndFrame::new().into(),
    ];
    for (index, mut frame) in stream.into_iter().enumerate() {
        frame.set_pts(Some(8000 + index as u64));
        frame.metadata_mut().insert("part".into(), index.into());
        bus.queue_frame("rs-worker", "py-worker", frame, FrameDirection::Upstream)
            .await?;
    }
    let mut index = 0_u64;
    while index < 3 {
        let event = events.recv().await?;
        let WorkerEvent::Frame(reply) = event.as_ref() else {
            continue;
        };
        assert_eq!(reply.direction, FrameDirection::Downstream);
        assert_eq!(reply.frame.pts(), Some(8000 + index));
        assert_eq!(reply.frame.metadata()["part"], index);
        match (index, &reply.frame) {
            (0, FrameEnum::LLMFullResponseStart(f)) => assert_eq!(f.skip_tts, Some(true)),
            (1, FrameEnum::LLMText(f)) => {
                assert_eq!(f.text, "answer");
                assert_eq!(f.skip_tts, Some(false));
                assert!(!f.append_to_context);
                assert!(!f.includes_inter_frame_spaces);
            }
            (2, FrameEnum::LLMFullResponseEnd(f)) => assert_eq!(f.skip_tts, None),
            (_, frame) => panic!("unexpected stream echo at {index}: {frame:?}"),
        }
        index += 1;
    }
    bus.queue_text(
        "rs-worker",
        "py-worker",
        TextFrame::new("finish"),
        FrameDirection::Upstream,
    )
    .await?;
    assert!(python.wait().await?.success());
    local.end("rs-worker").await?;
    worker.join().await?;
    bus.shutdown().await?;
    mode.check_cleanup(&db, &channel).await?;
    drop(db);
    connection.await??;
    Ok(())
}

#[tokio::test]
#[ignore = "requires local PostgreSQL with pgmq and python3 with pipecat-ai[pgmq]==1.18.0"]
async fn official_pgmq_worker_requests_progress_and_cancels_native_named_jobs(
) -> Result<(), TestError> {
    incoming_jobs(Mode::Direct).await
}

#[tokio::test]
#[ignore = "requires PIPECAT_PGMQ_ISOLATED_DATABASE/USER and the official isolated PGMQ peer"]
async fn isolated_official_peer_requests_and_cancels_native_jobs() -> Result<(), TestError> {
    incoming_jobs(Mode::Isolated).await
}

async fn incoming_jobs(mode: Mode) -> Result<(), TestError> {
    use serde_json::{json, Value};
    use tokio_util::sync::CancellationToken;

    timeout(Duration::from_secs(45), async {
        let (client, connection) = mode.config()?.connect(NoTls).await?;
        let connection = tokio::spawn(connection);
        let local = WorkerBus::new("rs-runner");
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
        let exited = CancellationToken::new();
        let cancelled = exited.clone();
        options.jobs.insert("hang", move |job| {
            let cancelled = cancelled.clone();
            async move {
                assert_eq!(job.payload["marker"], "python-timeout");
                let _guard = cancelled.drop_guard();
                std::future::pending().await
            }
        });
        let waiting = CancellationToken::new();
        let started = waiting.clone();
        let stopped = CancellationToken::new();
        let acknowledged = stopped.clone();
        options.jobs.insert("until_shutdown", move |_| {
            let (started, acknowledged) = (started.clone(), acknowledged.clone());
            async move {
                let _guard = acknowledged.drop_guard();
                started.cancel();
                std::future::pending().await
            }
        });
        let mut worker = local.start("rs-worker", ChannelPipeline::new(vec![]), options)?;
        worker.wait_ready().await?;
        let channel = channel();
        let bus = mode
            .attach(local.clone(), Arc::new(client), &channel)
            .await?;
        let mut peer = mode.peer(&channel)?.arg("--jobs").spawn()?;
        let mut lines = BufReader::new(peer.stdout.take().unwrap()).lines();
        assert_eq!(lines.next_line().await?.as_deref(), Some("READY"));
        assert_eq!(bus.wait_for_worker("py-worker").await?.runner, "py-runner");
        waiting.cancelled().await;
        bus.shutdown().await?;
        assert!(
            stopped.is_cancelled(),
            "adapter shutdown must release active native handlers"
        );
        assert_eq!(lines.next_line().await?.as_deref(), Some("PASS"));
        assert!(peer.wait().await?.success());
        assert!(
            exited.is_cancelled(),
            "native handler must exit before CANCELLED is published"
        );
        local.end("rs-worker").await?;
        worker.join().await?;
        connection.await??;
        Ok(())
    })
    .await?
}

#[tokio::test]
#[ignore = "requires local PostgreSQL with pgmq and python3 with pipecat-ai[pgmq]==1.18.0"]
async fn native_pgmq_requester_runs_and_cancels_official_python_jobs() -> Result<(), TestError> {
    outgoing_jobs(Mode::Direct).await
}

#[tokio::test]
#[ignore = "requires PIPECAT_PGMQ_ISOLATED_DATABASE/USER and the official isolated PGMQ peer"]
async fn isolated_native_requester_runs_and_cancels_official_jobs() -> Result<(), TestError> {
    outgoing_jobs(Mode::Isolated).await
}

async fn outgoing_jobs(mode: Mode) -> Result<(), TestError> {
    use pipecat::worker::PgmqJobStatus;
    use serde_json::json;
    use tokio::io::AsyncWriteExt;

    timeout(Duration::from_secs(90), async {
        let channel = channel();
        let (client, connection) = mode.config()?.connect(NoTls).await?;
        let connection = tokio::spawn(connection);
        let db = Arc::new(client);
        let local = WorkerBus::new("rs-runner");
        let mut worker = local.start(
            "rs-worker",
            ChannelPipeline::new(vec![]),
            WorkerOptions::default(),
        )?;
        worker.wait_ready().await?;
        let bus = mode.attach(local.clone(), db.clone(), &channel).await?;
        let mut peer = mode
            .peer(&channel)?
            .arg("--respond")
            .stdin(Stdio::piped())
            .spawn()?;
        let mut lines = BufReader::new(peer.stdout.take().unwrap()).lines();
        assert_eq!(lines.next_line().await?.as_deref(), Some("READY"));
        assert_eq!(bus.wait_for_worker("py-worker").await?.runner, "py-runner");

        let object = Map::from_iter([("nested".to_owned(), json!([1,null,{"text":"hello"}]))]);
        let deadline = Some(Duration::from_secs(15));
        for (name, payload, status, response) in [
            (
                "echo",
                Some(object.clone()),
                PgmqJobStatus::Completed,
                json!(object),
            ),
            ("echo", None, PgmqJobStatus::Completed, Value::Null),
            (
                "fail",
                None,
                PgmqJobStatus::Failed,
                json!({"error":"rejected"}),
            ),
            (
                "error",
                None,
                PgmqJobStatus::Error,
                json!({"error":"broken"}),
            ),
            ("cancelled", None, PgmqJobStatus::Cancelled, Value::Null),
        ] {
            let result = bus
                .start_job(
                    "rs-worker",
                    "py-worker",
                    name,
                    job_options(payload, deadline),
                )
                .await?
                .wait()
                .await?;
            assert_eq!(result.status, status);
            assert_eq!(json!(result.response), response);
        }

        let (job, mut updates) = bus
            .start_job_with_updates(
                "rs-worker",
                "py-worker",
                "progress",
                NetworkJobOptions {
                    timeout: deadline,
                    update_capacity: 4,
                    ..Default::default()
                },
            )
            .await?;
        for (urgent, expected) in [(false, json!({"phase":"started"})), (true, Value::Null)] {
            let update = updates.recv().await.expect("official worker's progress");
            assert_eq!(update.urgent, urgent);
            assert_eq!(json!(update.update), expected);
            job.request_update().await?;
        }
        let result = job.wait().await?;
        assert_eq!(result.status, PgmqJobStatus::Completed);
        assert_eq!(json!(result.response), json!({"done":true}));
        assert!(updates.recv().await.is_none());

        // Wait for the actual remote handler before each cancellation and for the
        // official responder's cancellation hook before advancing to the next job.
        for path in ["explicit", "drop", "timeout"] {
            let deadline = (path == "timeout").then_some(Duration::from_secs(3));
            let job = bus
                .start_job(
                    "rs-worker",
                    "py-worker",
                    "hang",
                    job_options(None, deadline),
                )
                .await?;
            let id = job.id().to_owned();
            assert_eq!(lines.next_line().await?, Some(format!("START {id}")));
            if path == "drop" {
                drop(job);
            } else {
                let explicit = path == "explicit";
                if explicit {
                    job.cancel();
                }
                let error = job.wait().await.expect_err("local cancellation");
                assert!(
                    match error {
                        BusError::Cancelled => explicit,
                        BusError::JobTimeout => !explicit,
                        _ => false,
                    },
                    "{path}: {error}"
                );
            }
            assert_eq!(lines.next_line().await?, Some(format!("CANCEL {id}")));
        }
        let job = bus
            .start_job(
                "rs-worker",
                "py-worker",
                "hang",
                NetworkJobOptions::default(),
            )
            .await?;
        let id = job.id().to_owned();
        assert_eq!(lines.next_line().await?, Some(format!("START {id}")));
        bus.shutdown().await?;
        let error = job.wait().await.expect_err("local adapter closed");
        assert!(matches!(error, BusError::Disconnected), "{error}");
        assert_eq!(lines.next_line().await?, Some(format!("CANCEL {id}")));
        peer.stdin.take().unwrap().write_all(b"QUIT\n").await?;
        assert!(peer.wait().await?.success());

        local.end("rs-worker").await?;
        worker.join().await?;
        mode.check_cleanup(&db, &channel).await?;
        drop(db);
        connection.await??;
        Ok(())
    })
    .await?
}

#[tokio::test]
#[ignore = "requires local PostgreSQL with pgmq"]
async fn native_pgmq_jobs_dispatch_immediately_after_runner_or_source_discovery(
) -> Result<(), TestError> {
    use pipecat::worker::PgmqJobStatus;
    use serde_json::{json, Map};

    timeout(Duration::from_secs(30), async {
        let config = database()?;
        let (left, right) = tokio::try_join!(config.connect(NoTls), config.connect(NoTls))?;
        let (left_connection, right_connection) = (tokio::spawn(left.1), tokio::spawn(right.1));
        let channel = channel();
        let deadline = Some(Duration::from_secs(6));

        let local = WorkerBus::new("caller-runner");
        let mut source = local.start("source", ChannelPipeline::new(vec![]), Default::default())?;
        source.wait_ready().await?;
        let caller = PgmqWorkerBus::attach(local.clone(), Arc::new(left.0), &channel).await?;
        let remote = WorkerBus::new("responder-runner");
        let mut options = WorkerOptions::default();
        options
            .jobs
            .insert("echo", |job| async move { Ok(job.payload) });
        let mut responder = remote.start("responder", ChannelPipeline::new(vec![]), options)?;
        responder.wait_ready().await?;

        // The caller starts discovery before the responder's queue exists.
        let (job, adapter) = tokio::try_join!(
            caller.start_job("source", "responder", "echo", job_options(None, deadline)),
            PgmqWorkerBus::attach(remote.clone(), Arc::new(right.0), &channel),
        )?;
        assert_eq!(job.wait().await?.status, PgmqJobStatus::Completed);

        // The second generation reuses the first generation's name as soon as its
        // local mailbox is ready, without waiting for a remote registry snapshot.
        for generation in 1..=2 {
            let mut late = local.start("late", ChannelPipeline::new(vec![]), Default::default())?;
            late.wait_ready().await?;
            let payload = Map::from_iter([("generation".to_owned(), json!(generation))]);
            let job = caller
                .start_job(
                    "late",
                    "responder",
                    "echo",
                    job_options(Some(payload.clone()), deadline),
                )
                .await?;
            let response = job.wait().await?;
            assert_eq!(response.status, PgmqJobStatus::Completed);
            assert_eq!(response.response, Some(payload));
            local.end("late").await?;
            late.join().await?;
        }

        adapter.shutdown().await?;
        caller.shutdown().await?;
        remote.end("responder").await?;
        responder.join().await?;
        local.end("source").await?;
        source.join().await?;
        left_connection.await??;
        right_connection.await??;
        Ok(())
    })
    .await?
}

#[tokio::test]
#[ignore = "requires PIPECAT_PGMQ_ISOLATED_DATABASE/USER with the five gateway functions"]
async fn isolated_opaque_channels_keep_similar_names_separate() -> Result<(), TestError> {
    async fn attach(bus: WorkerBus, channel: &str) -> Result<PgmqWorkerBus, TestError> {
        let (writer, task) = Mode::Isolated.config()?.connect(NoTls).await?;
        tokio::spawn(task);
        Mode::Isolated.attach(bus, Arc::new(writer), channel).await
    }
    timeout(Duration::from_secs(20), async {
        // Both capabilities have the same direct-mode sanitized 30-character prefix.
        let common = format!("pipecat/isolated/backend/long-channel/{}", channel());
        let first = format!("{common}/日:a");
        let second = format!("{common}/日-a");
        let left = WorkerBus::new("left-runner");
        let right = WorkerBus::new("right-runner");
        let observer = WorkerBus::new("observer-runner");
        let mut here = left.start("left", ChannelPipeline::new(vec![]), Default::default())?;
        let mut there = right.start("right", ChannelPipeline::new(vec![]), Default::default())?;
        here.wait_ready().await?;
        there.wait_ready().await?;
        let (bus_a, bus_b) =
            tokio::try_join!(attach(left.clone(), &first), attach(right.clone(), &second))?;
        let witness = attach(observer, &second).await?;
        assert_eq!(
            witness.wait_for_worker("right").await?.runner,
            "right-runner"
        );
        assert!(
            timeout(Duration::from_secs(2), bus_a.wait_for_worker("right"))
                .await
                .is_err()
        );
        assert!(!bus_b
            .ready_workers()
            .iter()
            .any(|w| w.worker_name == "left"));
        assert!(!witness
            .ready_workers()
            .iter()
            .any(|w| w.worker_name == "left"));
        tokio::try_join!(bus_a.shutdown(), bus_b.shutdown(), witness.shutdown())?;
        left.end("left").await?;
        right.end("right").await?;
        here.join().await?;
        there.join().await?;
        Ok(())
    })
    .await?
}
