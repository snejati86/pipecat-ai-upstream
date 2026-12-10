// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use std::time::Duration;

use pipecat::prelude::*;
use pipecat::worker::{
    HeartbeatOptions, JobCancellation, JobDispatch, JobError, JobFailure, JobGroupOptions,
    OnJobError, WorkerBus, WorkerError, WorkerEvent, WorkerOptions,
};
use serde_json::json;
use tokio::sync::Notify;

struct Filter {
    id: u64,
    name: &'static str,
    drop_start: bool,
}

impl_processor!(Filter);

#[async_trait]
impl Processor for Filter {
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
        if matches!(frame, FrameEnum::Heartbeat(_))
            || (self.drop_start && matches!(frame, FrameEnum::Start(_)))
        {
            return;
        }
        ctx.send(frame, direction);
    }
}

fn filter(drop_start: bool) -> ChannelPipeline {
    ChannelPipeline::new(vec![Box::new(Filter {
        id: obj_id(),
        name: "filter",
        drop_start,
    })])
}

#[tokio::test]
async fn start_requires_start_frame_at_sink_and_releases_worker_name() {
    let bus = WorkerBus::default();
    let options = WorkerOptions {
        start_timeout: Duration::from_millis(25),
        ..Default::default()
    };
    let mut worker = bus.start("voice", filter(true), options).unwrap();
    assert_eq!(worker.wait_ready().await, Err(WorkerError::StartTimeout));
    assert_eq!(worker.join().await, Err(WorkerError::StartTimeout));
    let mut next = bus
        .start("voice", filter(false), WorkerOptions::default())
        .unwrap();
    next.wait_ready().await.unwrap();
    bus.end("voice").await.unwrap();
    next.join().await.unwrap();
}

#[tokio::test]
async fn routes_both_directions_and_repeats_heartbeat_timeouts() {
    let bus = WorkerBus::default();
    let options = WorkerOptions {
        heartbeats: Some(HeartbeatOptions {
            period: Duration::from_millis(5),
            monitor_timeout: Duration::from_millis(25),
        }),
        ..Default::default()
    };
    let mut worker = bus.start("voice", filter(false), options).unwrap();
    for direction in [FrameDirection::Downstream, FrameDirection::Upstream] {
        bus.queue_frame("voice", TextFrame::new("queued").into(), direction)
            .await
            .unwrap();
    }
    tokio::time::timeout(Duration::from_secs(2), async {
        let mut timeouts = 0;
        let mut directions = Vec::new();
        while timeouts < 2 || directions.len() < 2 {
            match &*worker.events.recv().await.unwrap() {
                WorkerEvent::Frame(frame) if matches!(&frame.frame, FrameEnum::Text(text) if text.text == "queued") => directions.push(frame.direction),
                WorkerEvent::HeartbeatTimeout => timeouts += 1,
                _ => {}
            }
        }
        assert!(directions.contains(&FrameDirection::Upstream));
        assert!(directions.contains(&FrameDirection::Downstream));
    }).await.unwrap();
    bus.cancel("voice").unwrap();
    assert_eq!(worker.join().await, Err(WorkerError::Cancelled));
}

#[tokio::test]
async fn heartbeats_cross_the_live_pipeline() {
    let bus = WorkerBus::default();
    let options = WorkerOptions {
        heartbeats: Some(HeartbeatOptions::default()),
        ..Default::default()
    };
    let mut worker = bus
        .start("echo", ChannelPipeline::new(vec![]), options)
        .unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if matches!(
                &*worker.events.recv().await.unwrap(),
                WorkerEvent::Heartbeat { .. }
            ) {
                break;
            }
        }
    })
    .await
    .unwrap();
    bus.end("echo").await.unwrap();
    worker.join().await.unwrap();
}

#[tokio::test]
async fn named_job_groups_collect_results_and_share_ids() {
    let bus = WorkerBus::default();
    let mut workers = Vec::new();
    for name in ["left", "right"] {
        let mut options = WorkerOptions::default();
        options.jobs.insert("echo", |req| async move {
            Ok(json!({"id": req.id, "payload": req.payload}))
        });
        workers.push(
            bus.start(name, ChannelPipeline::new(vec![]), options)
                .unwrap(),
        );
    }
    let group = bus
        .job_group(
            &["right", "left", "missing"],
            "echo",
            json!(123),
            JobGroupOptions {
                on_error: OnJobError::Continue,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        group.responses["left"],
        Ok(json!({"id": group.id, "payload": 123}))
    );
    assert_eq!(group.responses["right"], group.responses["left"]);
    assert!(
        matches!(&group.responses["missing"], Err(WorkerError::Unavailable(name)) if name == "missing")
    );
    for name in ["left", "right"] {
        bus.end(name).await.unwrap();
    }
    for worker in workers {
        worker.join().await.unwrap();
    }
}

#[tokio::test]
async fn failing_group_cancels_running_siblings() {
    struct SignalDrop(Arc<Notify>);
    impl Drop for SignalDrop {
        fn drop(&mut self) {
            self.0.notify_one();
        }
    }

    let bus = WorkerBus::default();
    let running = Arc::new(Notify::new());
    let dropped = Arc::new(Notify::new());
    let mut blocked = WorkerOptions::default();
    let started = running.clone();
    let stopped = dropped.clone();
    blocked.jobs.insert("group", move |_| {
        let started = started.clone();
        let stopped = stopped.clone();
        async move {
            let _on_drop = SignalDrop(stopped);
            started.notify_one();
            std::future::pending().await
        }
    });
    let mut error = WorkerOptions::default();
    error.jobs.insert("group", move |_| {
        let running = running.clone();
        async move {
            running.notified().await;
            Err("rejected".into())
        }
    });
    let worker_a = bus.start("a", filter(false), blocked).unwrap();
    let worker_b = bus.start("b", filter(false), error).unwrap();
    let result = bus
        .job_group(
            &["a", "b"],
            "group",
            json!(null),
            JobGroupOptions {
                timeout: Some(Duration::from_secs(2)),
                on_error: OnJobError::CancelGroup,
                ..Default::default()
            },
        )
        .await;
    let Err(WorkerError::Job(JobFailure::Worker { worker, source })) = result else {
        panic!("expected the failing worker's error, got {result:?}");
    };
    assert_eq!(worker, "b");
    assert_eq!(
        *source,
        WorkerError::Job(JobFailure::Handler(JobError::new("rejected")))
    );
    tokio::time::timeout(Duration::from_secs(2), dropped.notified())
        .await
        .unwrap();
    bus.end("a").await.unwrap();
    bus.end("b").await.unwrap();
    worker_a.join().await.unwrap();
    worker_b.join().await.unwrap();
}

#[tokio::test]
async fn broadcasts_and_honors_graceful_stop_requests_from_either_end() {
    use pipecat::frames::EndTaskFrame;
    let bus = WorkerBus::default();
    let mut workers = vec![];
    for name in ["alpha", "beta"] {
        workers.push((
            name,
            bus.start(name, filter(false), Default::default()).unwrap(),
        ));
    }
    let deliveries = bus
        .broadcast_frame(FrameDirection::Downstream, |target| {
            TextFrame::new(target).into()
        })
        .await;
    assert_eq!(deliveries.len(), 2);
    assert!(deliveries.values().all(Result::is_ok));
    tokio::time::timeout(Duration::from_secs(2), async {
        for (name, worker) in &mut workers {
            loop {
                let event = worker.events.recv().await.unwrap();
                if let WorkerEvent::Frame(frame) = &*event {
                    if let FrameEnum::Text(text) = &frame.frame {
                        assert_eq!(text.text, *name);
                        break;
                    }
                }
            }
        }
        for ((name, worker), direction) in workers
            .into_iter()
            .zip([FrameDirection::Upstream, FrameDirection::Downstream])
        {
            bus.queue_frame(name, EndTaskFrame::default().into(), direction)
                .await
                .unwrap();
            worker.join().await.unwrap();
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn job_deadline_includes_waiting_for_worker_readiness() {
    use std::sync::atomic::{AtomicBool, Ordering};
    let ran = Arc::new(AtomicBool::new(false));
    let flag = ran.clone();
    let mut options = WorkerOptions {
        start_timeout: Duration::from_secs(20),
        ..Default::default()
    };
    options.jobs.insert("queued", move |_| {
        flag.store(true, Ordering::SeqCst);
        async { Ok(json!(true)) }
    });
    let bus = WorkerBus::default();
    let worker = bus.start("blocked-start", filter(true), options).unwrap();
    let result = bus
        .job(
            "blocked-start",
            "queued",
            json!(null),
            JobGroupOptions {
                timeout: Some(Duration::from_millis(25)),
                ..Default::default()
            },
        )
        .await;
    assert_eq!(result, Err(WorkerError::JobTimeout));
    bus.cancel("blocked-start").unwrap();
    assert_eq!(worker.join().await, Err(WorkerError::Cancelled));
    assert!(!ran.load(Ordering::SeqCst));
}

#[tokio::test]
async fn streaming_job_events_reach_the_requester_before_completion() {
    use pipecat::worker::JobEventKind;
    let bus = WorkerBus::default();
    let mut options = WorkerOptions::default();
    options.jobs.insert("stream", |request| async move {
        for kind in [
            JobEventKind::Update,
            JobEventKind::StreamStart,
            JobEventKind::StreamData,
            JobEventKind::StreamEnd,
        ] {
            request.emit(kind, json!("chunk")).await;
        }
        Ok(json!("done"))
    });
    let worker = bus.start("streamer", filter(false), options).unwrap();
    let (events, mut receiver) = tokio::sync::mpsc::channel(1);
    let request = bus.job_group(
        &["streamer"],
        "stream",
        json!(null),
        JobGroupOptions {
            timeout: Some(Duration::from_secs(2)),
            events: Some(events),
            ..Default::default()
        },
    );
    let (group, observed) = tokio::join!(request, async {
        let mut observed = vec![];
        while let Some(event) = receiver.recv().await {
            observed.push(event);
        }
        observed
    });
    let group = group.unwrap();
    assert_eq!(group.responses["streamer"], Ok(json!("done")));
    assert_eq!(
        observed.iter().map(|e| e.kind).collect::<Vec<_>>(),
        [
            JobEventKind::Update,
            JobEventKind::StreamStart,
            JobEventKind::StreamData,
            JobEventKind::StreamEnd
        ]
    );
    assert!(observed
        .iter()
        .all(|e| e.id == group.id && e.worker == "streamer" && e.data == json!("chunk")));
    bus.end("streamer").await.unwrap();
    worker.join().await.unwrap();
}

#[tokio::test]
async fn external_job_cancellation_honors_the_cancellable_flag_and_retires_ids() {
    let bus = WorkerBus::default();
    let mut options = WorkerOptions::default();
    options.jobs.insert("never", |_| std::future::pending());
    let worker = bus.start("target", filter(false), options).unwrap();
    for cancellation in [JobCancellation::ById, JobCancellation::OwnerOnly] {
        let handle = bus
            .start_job_group(
                &["target"],
                "never",
                json!(null),
                JobGroupOptions {
                    cancellation,
                    ..Default::default()
                },
            )
            .unwrap();
        let id = handle.id;
        let cancellable = cancellation == JobCancellation::ById;
        assert_eq!(bus.request_cancel_job(id), cancellable);
        if !cancellable {
            handle.cancel();
        }
        assert!(
            matches!(handle.wait().await, Err(WorkerError::JobCancelled(cancelled)) if id == cancelled)
        );
        assert!(!bus.request_cancel_job(id));
    }
    bus.end("target").await.unwrap();
    worker.join().await.unwrap();
}

struct DrainProcessor {
    id: u64,
    name: &'static str,
    keep_probe: bool,
    held: Option<FrameEnum>,
}
impl_processor!(DrainProcessor);

#[async_trait]
impl Processor for DrainProcessor {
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
        if matches!(&frame, FrameEnum::Text(text) if text.text == "release probe") {
            if let Some(probe) = self.held.take() {
                self.keep_probe = false;
                ctx.send_downstream(probe);
            }
        }
        if self.keep_probe && matches!(frame, FrameEnum::PipelineFlush(_)) {
            self.held = Some(frame);
            return;
        }
        if matches!(frame, FrameEnum::Text(_)) {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        ctx.send(frame, direction);
    }
}

#[tokio::test]
async fn flush_deadline_extends_on_real_output_and_excludes_heartbeats() {
    use pipecat::pipeline::FlushError;
    let bus = WorkerBus::default();
    for keep_probe in [false, true] {
        let processor = DrainProcessor {
            id: obj_id(),
            name: "drain",
            keep_probe,
            held: None,
        };
        let options = WorkerOptions {
            heartbeats: Some(HeartbeatOptions {
                period: Duration::from_millis(15),
                monitor_timeout: Duration::from_secs(1),
            }),
            ..Default::default()
        };
        let mut worker = bus
            .start(
                "voice",
                ChannelPipeline::new(vec![Box::new(processor)]),
                options,
            )
            .unwrap();
        worker.wait_ready().await.unwrap();
        for _ in 0..8 {
            bus.queue_frame(
                "voice",
                TextFrame::new("work").into(),
                FrameDirection::Downstream,
            )
            .await
            .unwrap();
        }
        let result = tokio::time::timeout(
            Duration::from_secs(3),
            bus.flush("voice", Duration::from_millis(130)),
        )
        .await
        .unwrap();
        assert_eq!(
            result,
            if keep_probe {
                Err(WorkerError::Flush(FlushError::TimedOut))
            } else {
                Ok(())
            }
        );
        bus.end("voice").await.unwrap();
        worker.join().await.unwrap();
    }
}

#[tokio::test]
async fn named_bridge_routes_both_ways_and_extends_foreign_flush_deadline() {
    let bus = WorkerBus::default();
    let (left, right) = bus.bridge_pair("input", "assistant", "speech");
    let mut input = bus
        .start(
            "input",
            ChannelPipeline::new(vec![Box::new(left)]),
            Default::default(),
        )
        .unwrap();
    let slow = DrainProcessor {
        id: obj_id(),
        name: "slow",
        keep_probe: false,
        held: None,
    };
    let mut assistant = bus
        .start(
            "assistant",
            ChannelPipeline::new(vec![Box::new(right), Box::new(slow)]),
            Default::default(),
        )
        .unwrap();
    input.wait_ready().await.unwrap();
    assistant.wait_ready().await.unwrap();

    // These frames all exit at the assistant sink. Only its foreign-probe
    // progress can keep the input worker's flush alive for the full backlog.
    for index in 0..8 {
        bus.queue_frame(
            "input",
            TextFrame::new(index.to_string()).into(),
            FrameDirection::Downstream,
        )
        .await
        .unwrap();
    }
    tokio::time::timeout(
        Duration::from_secs(4),
        bus.flush("input", Duration::from_millis(130)),
    )
    .await
    .unwrap()
    .unwrap();
    let mut seen = vec![];
    for _ in 0..8 {
        loop {
            let event = tokio::time::timeout(Duration::from_secs(2), assistant.events.recv())
                .await
                .unwrap()
                .unwrap();
            if let WorkerEvent::Frame(frame) = &*event {
                if let FrameEnum::Text(text) = &frame.frame {
                    seen.push(text.text.clone());
                    break;
                }
            }
        }
    }
    assert_eq!(seen, (0..8).map(|i| i.to_string()).collect::<Vec<_>>());
    bus.queue_frame(
        "assistant",
        TextFrame::new("back").into(),
        FrameDirection::Upstream,
    )
    .await
    .unwrap();
    loop {
        let event = tokio::time::timeout(Duration::from_secs(2), input.events.recv())
            .await
            .unwrap()
            .unwrap();
        if let WorkerEvent::Frame(frame) = &*event {
            if let FrameEnum::Text(text) = &frame.frame {
                assert_eq!(frame.direction, FrameDirection::Upstream);
                assert_eq!(text.text, "back");
                break;
            }
        }
    }
    bus.end("input").await.unwrap();
    input.join().await.unwrap();
    bus.end("assistant").await.unwrap();
    assistant.join().await.unwrap();
}

#[tokio::test]
async fn solicited_urgent_updates_preempt_queued_stream_events() {
    use pipecat::worker::JobEventKind;
    let bus = WorkerBus::default();
    let queued = Arc::new(Notify::new());
    let started = queued.clone();
    let mut options = WorkerOptions::default();
    options.jobs.insert("progress", move |job| {
        let queued = queued.clone();
        async move {
            job.emit(JobEventKind::StreamData, json!("stream")).await;
            queued.notify_one();
            for step in 0..2 {
                assert!(job.update_requested().await);
                job.emit(JobEventKind::UrgentUpdate, json!(step)).await;
            }
            Ok(json!("done"))
        }
    });
    let worker = bus.start("research", filter(false), options).unwrap();
    let (options, mut events) = JobGroupOptions::default().with_priority_events(2);
    let group = bus
        .start_job_group(&["research"], "progress", json!(null), options)
        .unwrap();
    let id = group.id;
    tokio::time::timeout(Duration::from_secs(2), async {
        started.notified().await;
        assert!(!bus.request_job_update(id, "wrong-worker"));
        assert!(bus.request_job_update(id, "research"));
        assert!(bus.request_job_update(id, "research"));
        let result = group.wait().await.unwrap();
        assert_eq!(result.responses["research"], Ok(json!("done")));
        for step in 0..2 {
            let update = events.recv().await.unwrap();
            assert_eq!(update.kind, JobEventKind::UrgentUpdate);
            assert_eq!(update.id, id);
            assert_eq!(update.worker, "research");
            assert_eq!(update.data, json!(step));
        }
        assert_eq!(events.recv().await.unwrap().kind, JobEventKind::StreamData);
        assert!(events.recv().await.is_none());
    })
    .await
    .unwrap();
    assert!(!bus.request_job_update(id, "research"));
    bus.end("research").await.unwrap();
    worker.join().await.unwrap();
}

#[tokio::test]
async fn completed_flushes_report_distinct_ids() {
    let bus = WorkerBus::default();
    let mut worker = bus
        .start("voice", filter(false), WorkerOptions::default())
        .unwrap();
    worker.wait_ready().await.unwrap();
    let (left, right) = tokio::join!(
        bus.flush_with_id("voice", Duration::from_secs(2)),
        bus.flush_with_id("voice", Duration::from_secs(2))
    );
    let mut expected = [left.unwrap(), right.unwrap()];
    assert_ne!(expected[0], expected[1]);
    let mut observed = tokio::time::timeout(Duration::from_secs(2), async {
        let mut ids = vec![];
        while ids.len() < 2 {
            if let WorkerEvent::Flushed { id } = &*worker.events.recv().await.unwrap() {
                ids.push(*id);
            }
        }
        ids
    })
    .await
    .unwrap();
    expected.sort();
    observed.sort();
    assert_eq!(observed, expected);
    bus.end("voice").await.unwrap();
    worker.join().await.unwrap();
}

#[tokio::test]
async fn completed_probe_emits_event_after_the_requester_times_out() {
    use pipecat::pipeline::FlushError;
    let bus = WorkerBus::default();
    let gate = DrainProcessor {
        id: obj_id(),
        name: "gate",
        keep_probe: true,
        held: None,
    };
    let mut worker = bus
        .start(
            "voice",
            ChannelPipeline::new(vec![Box::new(gate)]),
            WorkerOptions::default(),
        )
        .unwrap();
    worker.wait_ready().await.unwrap();
    assert_eq!(
        bus.flush("voice", Duration::from_millis(60)).await,
        Err(WorkerError::Flush(FlushError::TimedOut))
    );
    bus.queue_frame(
        "voice",
        TextFrame::new("release probe").into(),
        FrameDirection::Downstream,
    )
    .await
    .unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if let WorkerEvent::Flushed { .. } = &*worker.events.recv().await.unwrap() {
                break;
            }
        }
    })
    .await
    .unwrap();
    bus.end("voice").await.unwrap();
    worker.join().await.unwrap();
}

#[tokio::test]
async fn watches_discover_ready_workers_before_or_after_registration_and_on_restart() {
    use pipecat::worker::WorkerReadyData;

    let bus = WorkerBus::new("test-runner");
    let expected = WorkerReadyData {
        worker_name: "voice".into(),
        runner: "test-runner".into(),
    };
    let mut watch = bus.watch_worker("voice");
    assert!(matches!(
        bus.subscribe_worker_events("voice"),
        Err(WorkerError::Unavailable(_))
    ));
    let options = WorkerOptions {
        start_timeout: Duration::from_millis(30),
        ..Default::default()
    };
    let failed = bus.start("voice", filter(true), options).unwrap();
    assert_eq!(failed.join().await, Err(WorkerError::StartTimeout));
    assert!(bus.ready_workers().is_empty());
    let other = bus
        .start("other", filter(false), Default::default())
        .unwrap();
    assert_eq!(
        bus.wait_for_worker("other").await.unwrap().runner,
        "test-runner"
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(25), watch.recv())
            .await
            .is_err()
    );

    for _ in 0..2 {
        let mut worker = bus
            .start("voice", filter(false), Default::default())
            .unwrap();
        worker.wait_ready().await.unwrap();
        assert_eq!(watch.recv().await, Some(expected.clone()));
        assert_eq!(bus.wait_for_worker("voice").await.unwrap(), expected);
        assert_eq!(
            bus.ready_workers()
                .iter()
                .map(|entry| entry.worker_name.as_str())
                .collect::<Vec<_>>(),
            ["other", "voice"]
        );
        assert!(
            tokio::time::timeout(Duration::from_millis(25), watch.recv())
                .await
                .is_err()
        );
        let mut events = bus.subscribe_worker_events("voice").unwrap();
        bus.end("voice").await.unwrap();
        worker.join().await.unwrap();
        assert!(matches!(
            &*events.recv().await.unwrap(),
            WorkerEvent::Finished(Ok(()))
        ));
        assert!(matches!(
            events.recv().await,
            Err(tokio::sync::broadcast::error::RecvError::Closed)
        ));
        assert_eq!(bus.ready_workers().len(), 1);
    }
    bus.end("other").await.unwrap();
    other.join().await.unwrap();
    drop(bus);
    assert!(watch.recv().await.is_none());
}

#[tokio::test]
async fn discovered_group_waits_for_every_target_and_includes_registration_in_deadline() {
    let bus = WorkerBus::default();
    let invoked = Arc::new(Notify::new());
    let mut handlers = WorkerOptions::default();
    let signal = invoked.clone();
    handlers.jobs.insert("echo", move |request| {
        signal.notify_one();
        async move { Ok(request.payload) }
    });
    let mut first = bus.start("first", filter(false), handlers).unwrap();
    first.wait_ready().await.unwrap();
    let group_options = || JobGroupOptions {
        dispatch: JobDispatch::WhenAllReady,
        ..Default::default()
    };
    let make_group = |options| {
        bus.start_job_group(&["first", "later"], "echo", json!(42), options)
            .unwrap()
    };

    let expired = make_group(JobGroupOptions {
        timeout: Some(Duration::from_millis(35)),
        ..group_options()
    });
    assert!(matches!(expired.wait().await, Err(WorkerError::JobTimeout)));
    let cancelled = make_group(group_options());
    assert!(bus.request_cancel_job(cancelled.id));
    assert!(matches!(
        cancelled.wait().await,
        Err(WorkerError::JobCancelled(_))
    ));

    let group = make_group(group_options());
    assert!(
        tokio::time::timeout(Duration::from_millis(35), invoked.notified())
            .await
            .is_err()
    );
    let mut handlers = WorkerOptions::default();
    handlers
        .jobs
        .insert("echo", |request| async move { Ok(request.payload) });
    let second = bus.start("later", filter(false), handlers).unwrap();
    let group = tokio::time::timeout(Duration::from_secs(2), group.wait())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(group.responses["first"], Ok(json!(42)));
    assert_eq!(group.responses["later"], Ok(json!(42)));
    bus.end("first").await.unwrap();
    bus.end("later").await.unwrap();
    first.join().await.unwrap();
    second.join().await.unwrap();
}

#[tokio::test]
async fn inactive_workers_remain_discoverable_and_only_accept_bus_work_after_activation() {
    use pipecat::worker::WorkerActivation;

    let bus = WorkerBus::default();
    let mut options = WorkerOptions {
        start_active: false,
        ..Default::default()
    };
    options
        .jobs
        .insert("echo", |job| async move { Ok(job.payload) });
    let mut worker = bus.start("review", filter(false), options).unwrap();
    worker.wait_ready().await.unwrap();
    assert_eq!(
        bus.wait_for_worker("review").await.unwrap().worker_name,
        "review"
    );
    assert_eq!(
        bus.activation("review").unwrap(),
        WorkerActivation::Inactive
    );
    let mut events = bus.subscribe_worker_events("review").unwrap();
    bus.broadcast_frame(FrameDirection::Downstream, |_| {
        TextFrame::new("inactive").into()
    })
    .await;
    assert_eq!(
        bus.job("review", "echo", json!(1), JobGroupOptions::default())
            .await,
        Err(WorkerError::Inactive("review".into()))
    );
    let args = serde_json::Map::from_iter([("language".into(), json!("en"))]);
    bus.activate("review", Some(args.clone())).await.unwrap();
    assert_eq!(
        bus.activation("review").unwrap(),
        WorkerActivation::Active {
            args: Some(args.clone())
        }
    );
    assert!(
        matches!(&*events.recv().await.unwrap(), WorkerEvent::ActivationChanged(WorkerActivation::Active { args: actual }) if actual.as_ref() == Some(&args))
    );
    assert_eq!(
        bus.job("review", "echo", json!(2), JobGroupOptions::default())
            .await
            .unwrap(),
        json!(2)
    );
    bus.queue_frame(
        "review",
        TextFrame::new("active").into(),
        FrameDirection::Downstream,
    )
    .await
    .unwrap();
    let observed = tokio::time::timeout(Duration::from_secs(2), events.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(&*observed, WorkerEvent::Frame(frame) if matches!(&frame.frame, FrameEnum::Text(text) if text.text == "active"))
    );
    bus.deactivate("review").await.unwrap();
    assert!(matches!(
        &*events.recv().await.unwrap(),
        WorkerEvent::ActivationChanged(WorkerActivation::Inactive)
    ));
    assert_eq!(
        bus.activation("review").unwrap(),
        WorkerActivation::Inactive
    );
    bus.queue_frame(
        "review",
        TextFrame::new("hidden").into(),
        FrameDirection::Downstream,
    )
    .await
    .unwrap();
    bus.end("review").await.unwrap();
    worker.join().await.unwrap();
    assert!(matches!(
        &*events.recv().await.unwrap(),
        WorkerEvent::Finished(Ok(()))
    ));
}
