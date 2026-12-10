// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use crate::services::shared::{
    llm_protocol::ChatCompletionChunk,
    sse::{SseEvent, SseParser},
};
use crate::{
    frames::{FrameEnum, UserTurnResponseCancelFrame},
    processors::ProcessorContext,
    turns::eager::Prediction,
};
use reqwest::{RequestBuilder, Response};
use serde_json::Value;
use std::time::{Duration, Instant};
use tokio::{sync::mpsc::UnboundedSender, task::JoinHandle};
use tokio_util::sync::CancellationToken;

pub(super) struct BufferedResponse {
    pub response: Response,
    pub prefix: Vec<u8>,
    pub sent_at: Instant,
    pub ttfb: Option<Duration>,
}

#[derive(Clone)]
struct Withdrawal {
    down: UnboundedSender<FrameEnum>,
    up: UnboundedSender<FrameEnum>,
    life: CancellationToken,
}
impl Withdrawal {
    fn notify(&self, p: &Prediction) {
        if p.withdraw() && !self.life.is_cancelled() {
            let _ = self
                .down
                .send(UserTurnResponseCancelFrame::for_prediction(p.id).into());
            let _ = self
                .up
                .send(UserTurnResponseCancelFrame::for_prediction(p.id).into());
        }
    }
}

pub(super) struct Pending {
    pub prediction: Prediction,
    pub body: Value,
    pub url: String,
    job: JoinHandle<Option<BufferedResponse>>,
    withdrawal: Withdrawal,
}

impl Pending {
    pub fn start(
        prediction: Prediction,
        url: String,
        body: Value,
        request: RequestBuilder,
        ctx: &ProcessorContext,
    ) -> Self {
        let p = prediction.clone();
        let withdrawal = Withdrawal {
            down: ctx.downstream_sender(),
            up: ctx.upstream_sender(),
            life: ctx.cancel_token().clone(),
        };
        let notify = withdrawal.clone();
        let job = tokio::spawn(async move {
            let result = tokio::select! {
                biased;
                _ = notify.life.cancelled() => return None,
                result = prefetch(&p, request) => result,
            };
            if result.is_none() {
                notify.notify(&p);
            }
            result
        });
        Self {
            prediction,
            url,
            body,
            job,
            withdrawal,
        }
    }
    pub async fn finish(mut self) -> Option<BufferedResponse> {
        (&mut self.job).await.ok().flatten()
    }
}
impl Drop for Pending {
    fn drop(&mut self) {
        self.job.abort();
        self.withdrawal.notify(&self.prediction);
    }
}

async fn prefetch(p: &Prediction, request: RequestBuilder) -> Option<BufferedResponse> {
    let sent_at = Instant::now();
    let mut ttfb = None;
    let mut send = std::pin::pin!(request.send());
    let mut response = tokio::select! {
        biased;
        _ = p.resolved() => {
            if !p.confirmed() { return None; }
            send.await.ok()?
        }
        _ = tokio::time::sleep_until(p.deadline) => return None,
        result = &mut send => result.ok()?,
    };
    if !response.status().is_success() {
        return None;
    }
    let mut prefix = Vec::new();
    let mut parser = SseParser::new();
    let mut finished = false;
    loop {
        let chunk = tokio::select! {
            biased;
            _ = p.resolved() => return p.confirmed().then_some(BufferedResponse {
                response, prefix, sent_at, ttfb,
            }),
            _ = tokio::time::sleep_until(p.deadline) => return None,
            chunk = response.chunk(), if !finished => chunk.ok()?,
        };
        let Some(chunk) = chunk else {
            finished = true;
            continue;
        };
        if chunk.len() > p.config.max_buffer_bytes.saturating_sub(prefix.len()) {
            return None;
        }
        prefix.extend_from_slice(&chunk);
        for event in parser.feed_bytes(&chunk).ok()? {
            let SseEvent::Data { data, .. } = event else {
                finished = true;
                break;
            };
            let delta: ChatCompletionChunk = serde_json::from_str(&data).ok()?;
            if !delta.choices.is_empty() && ttfb.is_none() {
                ttfb = Some(sent_at.elapsed());
            }
            let calls_tool = delta.choices.iter().any(|choice| {
                choice
                    .delta
                    .as_ref()
                    .and_then(|d| d.tool_calls.as_ref())
                    .is_some_and(|calls| !calls.is_empty())
            });
            if calls_tool && !p.confirmed() {
                return None;
            }
        }
    }
}
