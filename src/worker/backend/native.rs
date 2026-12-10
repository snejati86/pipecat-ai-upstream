// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use serde_json::{json, Value};
use std::{
    future::Future,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, Mutex,
    },
};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use super::updates::{Handshake, MessageAck};
use super::{BackendActivity, BackendCapabilities, BackendEvent};
use crate::worker::{JobError, JobEventKind, JobHandlers, JobRequest};

/// One message accepted by a native backend. Emit events from the handler as
/// work progresses. The backend signals idle after its last request finishes.
pub struct BackendRequest {
    pub text: String,
    attach: JobRequest,
    detached: CancellationToken,
}

impl BackendRequest {
    pub async fn emit(&self, event: BackendEvent) {
        tokio::select! {
            biased;
            _ = self.detached.cancelled() => {}
            _ = self.attach.emit(JobEventKind::Update, json!(event)) => {}
        }
    }
}

struct Inbox {
    messages: mpsc::Sender<String>,
    outstanding: Arc<AtomicUsize>,
}

type Slot = Arc<Mutex<Option<Inbox>>>;

struct Attached {
    slot: Slot,
    detached: CancellationToken,
}

impl Drop for Attached {
    fn drop(&mut self) {
        self.detached.cancel();
        self.slot.lock().unwrap().take();
    }
}

/// Build `attach` and `message` handlers for a Pipecat backend worker. Install
/// them in `WorkerOptions::jobs`. A single attached frontend receives progress
/// while the callback processes requests in arrival order, with 64 queued
/// requests in addition to the running one. Detaching drops the callback's
/// running future and the queued requests. This backend advertises progress
/// and sequential execution (`steering=false`). An error the callback returns
/// reaches the frontend as an error event carrying its message.
pub fn backend_jobs<F, Fut>(handler: F) -> JobHandlers
where
    F: Fn(BackendRequest) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<(), JobError>> + Send + 'static,
{
    let slot: Slot = Arc::new(Mutex::new(None));
    let callback = Arc::new(handler);
    let current = slot.clone();
    let mut handlers = JobHandlers::default();
    handlers.insert("attach", move |job| {
        let current = current.clone();
        let callback = callback.clone();
        async move {
            let (messages, mut received) = mpsc::channel(64);
            let outstanding = Arc::new(AtomicUsize::new(0));
            {
                let mut slot = current.lock().unwrap();
                if slot.is_some() {
                    return Err("a frontend is already attached".into());
                }
                *slot = Some(Inbox {
                    messages,
                    outstanding: outstanding.clone(),
                });
            }
            let attachment = Attached {
                slot: current,
                detached: CancellationToken::new(),
            };
            let capabilities = BackendCapabilities {
                steering: false,
                progress: true,
                ..Default::default()
            };
            let handshake = Handshake::Attached {
                capabilities: Some(capabilities),
            };
            job.emit(JobEventKind::Update, json!(handshake)).await;
            while let Some(text) = received.recv().await {
                let request = BackendRequest {
                    text,
                    attach: job.clone(),
                    detached: attachment.detached.clone(),
                };
                if let Err(error) = callback(request).await {
                    let event = BackendEvent::Error {
                        error: error.to_string(),
                    };
                    job.emit(JobEventKind::Update, json!(event)).await;
                }
                if outstanding.fetch_sub(1, Ordering::AcqRel) == 1 {
                    job.emit(JobEventKind::Update, json!(BackendEvent::Idle))
                        .await;
                }
            }
            Ok(Value::Null)
        }
    });
    handlers.insert("message", move |job| {
        let slot = slot.clone();
        async move {
            let text = job
                .payload
                .get("request")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .trim();
            let slot = slot.lock().unwrap();
            let inbox = slot
                .as_ref()
                .ok_or("no frontend is attached; open an attach job first")?;
            if text.is_empty() {
                return Err("the message has no request".into());
            }
            let permit = inbox
                .messages
                .try_reserve()
                .map_err(|_| "backend message queue is unavailable or full")?;
            let prior = inbox.outstanding.fetch_add(1, Ordering::AcqRel);
            permit.send(text.to_owned());
            let activity = if prior == 0 {
                BackendActivity::Idle
            } else {
                BackendActivity::Working
            };
            Ok(json!(MessageAck::new(activity)))
        }
    });
    handlers
}
