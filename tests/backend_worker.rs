// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use pipecat::{
    pipeline::ChannelPipeline,
    worker::{
        backend::{BackendActivity, BackendError, BackendEvent, ToolPhase},
        JobEventKind, WorkerBus, WorkerOptions,
    },
};
use serde_json::{json, Value};
use std::{future::pending, sync::Arc, time::Duration};
use tokio::sync::{mpsc, Notify};
use tokio::time::timeout;

type TestError = Box<dyn std::error::Error + Send + Sync>;

const LIMIT: Duration = Duration::from_secs(5);
struct OnDrop(mpsc::UnboundedSender<&'static str>, &'static str);
impl Drop for OnDrop {
    fn drop(&mut self) {
        let _ = self.0.send(self.1);
    }
}

#[tokio::test]
async fn attached_events_preserve_outputs_and_all_tool_phases_before_a_final(
) -> Result<(), TestError> {
    timeout(LIMIT, async {
        let bus = WorkerBus::default();
        let release = Arc::new(Notify::new());
        let gate = release.clone();
        let mut options = WorkerOptions::default();
        options.jobs.insert("attach", move |job| {
            let gate = gate.clone();
            async move {
                let handshake = json!({"type":"attached", "capabilities":{"steering":true, "progress":true}});
                job.emit(JobEventKind::Update, handshake).await;
                gate.notified().await;
                for data in [
                    json!({"type":"future-protocol"}),
                    json!({"text":"out"}),
                    json!({"type":"output","text":"summary","is_thought":true,"prefers_spoken":false}),
                ] {
                    job.emit(JobEventKind::Update, data).await;
                }
                for phase in ["started", "in_progress", "result", "cancelled"] {
                    let data = json!({
                        "type":"tool_call", "phase":phase, "function_name":"lookup",
                        "tool_call_id":"call-b", "arguments":{"id":5}, "result":[1,2], "is_final":false,
                    });
                    job.emit(JobEventKind::Update, data).await;
                }
                job.emit(JobEventKind::Update, json!({"type":"error","error":"tool offline"})).await;
                job.emit(JobEventKind::Update, json!({"type":"idle"})).await;
                Ok(Value::Null)
            }
        });
        options.jobs.insert("message", |job| async move {
            assert_eq!(job.payload, json!({"request":"check"}));
            Ok(json!({"backend":"working"}))
        });
        let worker = bus.start("backend", ChannelPipeline::new(vec![]), options)?;
        let mut session = bus.attach_backend("backend", Some(LIMIT)).await?;
        assert!(session.capabilities().steering);
        let sender = session.sender();
        assert_eq!(sender.send("check").await?, BackendActivity::Working);
        release.notify_one();
        for (text, is_thought, prefers_spoken) in [("out", false, true), ("summary", true, false)] {
            assert_eq!(session.next_event().await?, Some(BackendEvent::Output {
                text: text.to_owned(), is_thought, prefers_spoken,
            }));
        }
        for expected in [ToolPhase::Started, ToolPhase::InProgress, ToolPhase::Result, ToolPhase::Cancelled] {
            let Some(BackendEvent::ToolCall {phase, function_name, tool_call_id, arguments, result, is_final}) = session.next_event().await? else {
                panic!("expected backend tool event");
            };
            assert_eq!(phase, expected);
            assert_eq!(function_name, "lookup");
            assert_eq!(tool_call_id, "call-b");
            assert_eq!(Value::Object(arguments.unwrap()), json!({"id":5}));
            assert_eq!(result, json!([1,2]));
            assert!(!is_final);
        }
        assert_eq!(session.next_event().await?, Some(BackendEvent::Error { error: "tool offline".into() }));
        assert_eq!(session.next_event().await?, Some(BackendEvent::Idle));
        assert_eq!(session.next_event().await?, None);
        assert_eq!(session.next_event().await?, None);
        assert!(sender.send("late").await.is_err());
        session.close().await?;
        bus.end("backend").await?;
        worker.join().await?;
        Ok(())
    }).await?
}

#[tokio::test]
async fn close_cancels_a_concurrent_message_and_detaches_its_sender() -> Result<(), TestError> {
    timeout(LIMIT, async {
        let bus = WorkerBus::default();
        let mut options = WorkerOptions::default();
        let (notes, mut observed) = mpsc::unbounded_channel();
        let track = notes.clone();
        options.jobs.insert("attach", move |job| {
            let notes = track.clone();
            async move {
                let _end = OnDrop(notes, "detached");
                job.emit(JobEventKind::Update, json!({"type":"attached"}))
                    .await;
                pending().await
            }
        });
        options.jobs.insert("message", move |_| {
            let notes = notes.clone();
            async move {
                let _end = OnDrop(notes.clone(), "message cancelled");
                notes.send("message started").unwrap();
                pending().await
            }
        });
        let worker = bus.start("backend", ChannelPipeline::new(vec![]), options)?;
        let session = bus.attach_backend("backend", Some(LIMIT)).await?;
        let sender = session.sender();
        let in_flight = tokio::spawn(async move { sender.send("pending").await });
        assert_eq!(observed.recv().await, Some("message started"));
        session.close().await?;
        assert!(matches!(in_flight.await?, Err(BackendError::Detached)));
        let mut notes = [
            observed.recv().await.unwrap(),
            observed.recv().await.unwrap(),
        ];
        notes.sort();
        assert_eq!(notes, ["detached", "message cancelled"]);
        let session = bus.attach_backend("backend", Some(LIMIT)).await?;
        let late = session.sender();
        drop(session);
        assert!(matches!(
            late.send("too late").await,
            Err(BackendError::Detached)
        ));
        assert_eq!(observed.recv().await, Some("detached"));
        bus.end("backend").await?;
        worker.join().await?;
        Ok(())
    })
    .await?
}

#[tokio::test]
async fn timed_out_handshake_cancels_handler_and_preserves_refusal_reason() -> Result<(), TestError>
{
    timeout(LIMIT, async {
        let bus = WorkerBus::default();
        let mut options = WorkerOptions::default();
        let (notes, mut observed) = mpsc::unbounded_channel();
        options.jobs.insert("attach", move |_| {
            let notes = notes.clone();
            async move {
                let _drop = OnDrop(notes, "released");
                pending().await
            }
        });
        let mut worker = bus.start("backend", ChannelPipeline::new(vec![]), options)?;
        worker.wait_ready().await?;
        let err = bus
            .attach_backend("backend", Some(Duration::from_millis(150)))
            .await
            .err()
            .unwrap();
        assert!(matches!(err, BackendError::AttachTimeout));
        assert_eq!(observed.recv().await, Some("released"));
        bus.end("backend").await?;
        worker.join().await?;
        let mut options = WorkerOptions::default();
        options.jobs.insert("attach", |_| async {
            Err("a frontend is already attached".into())
        });
        let worker = bus.start("backend", ChannelPipeline::new(vec![]), options)?;
        assert!(bus
            .attach_backend("backend", Some(LIMIT))
            .await
            .err()
            .unwrap()
            .to_string()
            .contains("already attached"));
        bus.end("backend").await?;
        worker.join().await?;
        Ok(())
    })
    .await?
}

#[tokio::test]
async fn native_backend_bounds_its_queue_and_releases_one_attachment_on_detach(
) -> Result<(), TestError> {
    use pipecat::worker::backend::backend_jobs;
    timeout(LIMIT, async {
        let bus = WorkerBus::default();
        let (logged, mut events) = mpsc::unbounded_channel();
        let gate = Arc::new(Notify::new());
        let jobs = backend_jobs(move |request| {
            let logged = logged.clone();
            let gate = gate.clone();
            async move {
                if request.text == "hold" {
                    let _drop = OnDrop(logged.clone(), "hold released");
                    logged.send("hold started").unwrap();
                    gate.notified().await;
                }
                if request.text == "queued" {
                    logged.send("queued started").unwrap();
                }
                request
                    .emit(BackendEvent::Output {
                        text: request.text.clone(),
                        is_thought: false,
                        prefers_spoken: true,
                    })
                    .await;
                Ok(())
            }
        });
        let worker = bus.start(
            "backend",
            ChannelPipeline::new(vec![]),
            WorkerOptions {
                jobs,
                ..Default::default()
            },
        )?;
        let session = bus.attach_backend("backend", Some(LIMIT)).await?;
        assert!(!session.capabilities().steering);
        assert!(session.capabilities().progress);
        assert!(session.capabilities().other.is_empty());
        assert!(bus
            .attach_backend("backend", Some(LIMIT))
            .await
            .err()
            .unwrap()
            .to_string()
            .contains("already attached"));
        let sender = session.sender();
        assert!(sender
            .send("  ")
            .await
            .unwrap_err()
            .to_string()
            .contains("no request"));
        assert_eq!(sender.send("hold").await?, BackendActivity::Idle);
        assert_eq!(events.recv().await, Some("hold started"));
        for _ in 0..64 {
            assert_eq!(sender.send("queued").await?, BackendActivity::Working);
        }
        assert!(sender
            .send("overflow")
            .await
            .unwrap_err()
            .to_string()
            .contains("full"));
        session.close().await?;
        assert_eq!(events.recv().await, Some("hold released"));
        assert!(matches!(
            sender.send("stale").await,
            Err(BackendError::Detached)
        ));
        let mut session = bus.attach_backend("backend", Some(LIMIT)).await?;
        assert_eq!(session.sender().send("new").await?, BackendActivity::Idle);
        assert_eq!(
            session.next_event().await?,
            Some(BackendEvent::Output {
                text: "new".into(),
                is_thought: false,
                prefers_spoken: true
            })
        );
        assert_eq!(session.next_event().await?, Some(BackendEvent::Idle));
        assert!(events.try_recv().is_err());
        session.close().await?;
        bus.end("backend").await?;
        worker.join().await?;
        Ok(())
    })
    .await?
}
