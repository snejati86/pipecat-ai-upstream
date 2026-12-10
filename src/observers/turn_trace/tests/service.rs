// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use super::*;
use crate::frames::{FrameEnum, LLMMessagesUpdateFrame, StartFrame};
use crate::pipeline::ChannelPipeline;
use crate::services::openai::OpenAILLMService;
use serde_json::{json, Value};
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use tokio::sync::{oneshot, Notify};

const MODEL: &str = "trace-test-model";
const KEY: &str = "private-api-key-993a";
const PROMPT: &str = "private-prompt-482c";
const REPLY: &str = "private-response-771b";

#[derive(Default)]
struct HoldStart {
    held: AtomicBool,
    entered: Notify,
    release: Notify,
}

#[async_trait]
impl Observer for HoldStart {
    async fn on_push_frame(&self, frame: &FramePushed) {
        if frame.frame_type == crate::frames::FrameType::Start
            && !self.held.swap(true, Ordering::AcqRel)
        {
            self.entered.notify_one();
            self.release.notified().await;
        }
    }
}

async fn serve_model(
    listener: TcpListener,
    arrived: oneshot::Sender<()>,
    reply: oneshot::Receiver<()>,
) {
    let (mut stream, _) = listener.accept().await.unwrap();
    let mut reader = BufReader::new(&mut stream);
    let mut line = String::new();
    reader.read_line(&mut line).await.unwrap();
    assert!(line.starts_with("POST /v1/chat/completions "));
    let mut content_length = None;
    loop {
        line.clear();
        assert_ne!(reader.read_line(&mut line).await.unwrap(), 0);
        if line == "\r\n" {
            break;
        }
        if let Some((name, value)) = line.split_once(':') {
            if name.eq_ignore_ascii_case("content-length") {
                content_length = Some(value.trim().parse::<usize>().unwrap());
            }
        }
    }
    let mut bytes = vec![0; content_length.expect("content-length")];
    reader.read_exact(&mut bytes).await.unwrap();
    let body: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(body["model"], MODEL);
    assert_eq!(body["messages"][0]["content"], PROMPT);
    arrived.send(()).unwrap();
    if reply.await.is_ok() {
        let chunk = json!({"choices":[{"index":0,"delta":{"content":REPLY}}]});
        let body = format!("data: {chunk}\n\ndata: [DONE]\n\n");
        let response = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        );
        stream.write_all(response.as_bytes()).await.unwrap();
    }
}

fn assert_spans(captured: &Captured, closed: bool) {
    let spans = captured.0.lock().unwrap();
    let mut requests = spans.values().filter(|s| s.name == "llm");
    let request = requests.next().expect("LLM request span");
    assert!(requests.next().is_none());
    let parent = &spans[request.parent.as_ref().expect("explicit request parent")];
    assert_eq!(parent.name, "conversation");
    assert_eq!(parent.fields.0["conversation.id"], "\"service-test\"");
    assert_eq!(
        spans.values().filter(|s| s.name == "conversation").count(),
        1
    );
    assert_eq!(parent.closed, closed);
    assert_eq!(request.closed, closed);
    assert_eq!(request.fields.0.len(), 2);
    assert_eq!(request.fields.0["service.name"], "\"OpenAI\"");
    assert_eq!(
        request.fields.0["gen_ai.request.model"].trim_matches('"'),
        MODEL
    );
    for fields in [&request.fields, &parent.fields] {
        for value in fields.0.values() {
            assert!([KEY, PROMPT, REPLY].iter().all(|s| !value.contains(*s)));
        }
    }
}

enum Response {
    Stream,
    Hold,
}

async fn check_trace(response: Response) {
    let captured = Captured::default();
    let subscriber = Registry::default().with(captured.clone());
    let exchange = async {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let url = format!("http://{}/v1", listener.local_addr().unwrap());
        let (arrived, request) = oneshot::channel();
        let (reply, release) = oneshot::channel();
        let server = tokio::spawn(serve_model(listener, arrived, release));
        let service = OpenAILLMService::new(KEY, MODEL).with_base_url(url);
        let gate = Arc::new(HoldStart::default());
        let observer = Arc::new(TurnTraceObserver::new("service-test"));
        let context = observer.context();
        let mut pipeline = ChannelPipeline::with_options(
            vec![Box::new(service)],
            PipelineOptions {
                observers: vec![gate.clone(), observer],
                ..Default::default()
            },
        );
        let mut output = pipeline.take_output().unwrap();
        pipeline.send(StartFrame::default().into()).await;
        gate.entered.notified().await;
        let mut messages =
            LLMMessagesUpdateFrame::new(vec![json!({"role":"user", "content":PROMPT})]);
        messages.run_llm = Some(true);
        pipeline.send(messages.into()).await;
        request.await.unwrap();
        assert_spans(&captured, false);
        match response {
            Response::Stream => {
                reply.send(()).unwrap();
                let mut text = String::new();
                loop {
                    match output.recv().await.expect("pipeline output").frame {
                        FrameEnum::LLMText(frame) => text.push_str(&frame.text),
                        FrameEnum::LLMFullResponseEnd(_) => break,
                        _ => {}
                    }
                }
                assert_eq!(text, REPLY);
                gate.release.notify_one();
                pipeline.send(EndFrame::new().into()).await;
                wait_for(|| context.parent_span().is_none()).await;
                pipeline.shutdown().await;
            }
            Response::Hold => {
                pipeline.shutdown().await;
                // The service must close its request while the server still holds the HTTP response.
                assert_spans(&captured, true);
                drop(reply);
            }
        }
        server.await.unwrap();
        assert!(context.parent_span().is_none());
        assert_spans(&captured, true);
    };
    tokio::time::timeout(
        Duration::from_secs(10),
        exchange.with_subscriber(subscriber),
    )
    .await
    .expect("HTTP exchange and pipeline shutdown deadline");
}

#[tokio::test]
async fn real_llm_request_is_traced_before_the_start_observer_runs() {
    check_trace(Response::Stream).await;
}

#[tokio::test]
async fn shutdown_closes_inflight_llm_span_and_clears_its_conversation() {
    check_trace(Response::Hold).await;
}
