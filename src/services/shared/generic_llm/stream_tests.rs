// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! Streaming behaviour against a loopback chat-completions endpoint.

use std::time::Duration;

use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc::{self, UnboundedReceiver};
use tokio_util::sync::CancellationToken;

use crate::frames::{ErrorFrame, FrameEnum, FunctionCallFromLLM, LLMMessagesAppendFrame};
use crate::processors::{FrameDirection, Processor, ProcessorContext};
use crate::services::openai::OpenAILLMService;

/// How the loopback provider answers a request.
enum Reply<'a> {
    /// The whole event stream arrives and the response ends cleanly.
    Complete(&'a str),
    /// The connection drops before the promised body length arrives.
    Truncated(&'a str),
    /// A JSON body under this status line.
    Json(&'a str, &'a str),
}

async fn read_request(stream: &mut TcpStream) -> Value {
    let mut reader = BufReader::new(stream);
    let mut content_length = 0;
    loop {
        let mut line = String::new();
        assert!(reader.read_line(&mut line).await.unwrap() > 0);
        if line == "\r\n" {
            break;
        }
        if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
            content_length = value.trim().parse().unwrap();
        }
    }
    let mut body = vec![0; content_length];
    reader.read_exact(&mut body).await.unwrap();
    serde_json::from_slice(&body).unwrap()
}

async fn serve(listener: &TcpListener, reply: Reply<'_>) -> Value {
    let (mut stream, _) = listener.accept().await.unwrap();
    let request = read_request(&mut stream).await;
    let (status, content_type, body, promised) = match reply {
        Reply::Complete(body) => ("200 OK", "text/event-stream", body, body.len()),
        Reply::Truncated(body) => ("200 OK", "text/event-stream", body, body.len() + 4096),
        Reply::Json(status, body) => (status, "application/json", body, body.len()),
    };
    let response = format!(
        "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nConnection: close\r\nContent-Length: {promised}\r\n\r\n{body}"
    );
    // A client that gives up on the response may hang up before it is all written.
    let _ = stream.write_all(response.as_bytes()).await;
    let _ = stream.shutdown().await;
    request
}

/// Frames one inference pushed in each direction, and the request that started it.
struct Exchange {
    downstream: Vec<FrameEnum>,
    upstream: Vec<FrameEnum>,
    request: Value,
}

impl Exchange {
    fn started_calls(&self) -> Vec<&FunctionCallFromLLM> {
        self.downstream
            .iter()
            .filter_map(|frame| match frame {
                FrameEnum::FunctionCallsStarted(started) => Some(&started.function_calls),
                _ => None,
            })
            .flatten()
            .collect()
    }

    fn errors(&self) -> Vec<&ErrorFrame> {
        self.upstream
            .iter()
            .filter_map(|frame| match frame {
                FrameEnum::Error(error) => Some(error),
                _ => None,
            })
            .collect()
    }

    fn count(&self, matches: impl Fn(&FrameEnum) -> bool) -> usize {
        self.downstream.iter().filter(|f| matches(f)).count()
    }

    fn assert_one_balanced_response(&self) {
        assert_eq!(
            self.count(|f| matches!(f, FrameEnum::LLMFullResponseStart(_))),
            1
        );
        assert_eq!(
            self.count(|f| matches!(f, FrameEnum::LLMFullResponseEnd(_))),
            1
        );
        assert!(matches!(
            self.downstream.last(),
            Some(FrameEnum::LLMFullResponseEnd(_))
        ));
    }
}

fn drain(mut receiver: UnboundedReceiver<FrameEnum>) -> Vec<FrameEnum> {
    std::iter::from_fn(|| receiver.try_recv().ok()).collect()
}

/// Run one user turn through `service` against a provider that answers with `reply`.
async fn exchange(
    service: &mut OpenAILLMService,
    listener: &TcpListener,
    reply: Reply<'_>,
) -> Exchange {
    let (down, downstream) = mpsc::unbounded_channel();
    let (up, upstream) = mpsc::unbounded_channel();
    let ctx = ProcessorContext::new(down, up, CancellationToken::new(), 1);
    let turn = LLMMessagesAppendFrame::new(vec![json!({"role":"user","content":"go"})]);
    let (request, ()) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(
            serve(listener, reply),
            service.process(turn.into(), FrameDirection::Downstream, &ctx)
        )
    })
    .await
    .expect("the exchange completes");
    drop(ctx);
    Exchange {
        downstream: drain(downstream),
        upstream: drain(upstream),
        request,
    }
}

async fn loopback() -> (TcpListener, String) {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let url = format!("http://{}/v1", listener.local_addr().unwrap());
    (listener, url)
}

fn tool_delta(index: usize, id: &str, name: &str, arguments: &str) -> String {
    let chunk = json!({"choices":[{"index":0,"delta":{"tool_calls":[
        {"index":index,"id":id,"type":"function","function":{"name":name,"arguments":arguments}}
    ]}}]});
    format!("data: {chunk}\n\n")
}

#[tokio::test]
async fn stream_failure_after_a_partial_tool_call_dispatches_nothing() {
    let (listener, url) = loopback().await;
    let mut service = OpenAILLMService::new("key", "model").with_base_url(url);
    let partial = tool_delta(0, "call-1", "transfer_funds", "{\"amount\":");

    let result = exchange(&mut service, &listener, Reply::Truncated(&partial)).await;

    assert!(result.started_calls().is_empty());
    let errors = result.errors();
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert!(errors[0].error.contains("SSE stream read error"));
    assert!(!errors[0].fatal);
    result.assert_one_balanced_response();
    assert_eq!(service.messages, [json!({"role":"user","content":"go"})]);
}

#[tokio::test]
async fn stream_failure_keeps_the_text_that_already_reached_the_pipeline() {
    let (listener, url) = loopback().await;
    let mut service = OpenAILLMService::new("key", "model").with_base_url(url);
    let partial = format!(
        "data: {}\n\n{}",
        json!({"choices":[{"delta":{"content":"One moment"}}]}),
        tool_delta(0, "call-1", "lookup", "{\"q\":")
    );

    let result = exchange(&mut service, &listener, Reply::Truncated(&partial)).await;

    assert!(result.started_calls().is_empty());
    assert_eq!(result.errors().len(), 1);
    result.assert_one_balanced_response();
    assert_eq!(
        service.messages,
        [
            json!({"role":"user","content":"go"}),
            json!({"role":"assistant","content":"One moment"})
        ]
    );
}

#[tokio::test]
async fn malformed_tool_arguments_are_reported_and_that_call_is_skipped() {
    let (listener, url) = loopback().await;
    let mut service = OpenAILLMService::new("key", "model").with_base_url(url);
    let reply = format!(
        "{}{}data: [DONE]\n\n",
        tool_delta(0, "call-good", "lookup", "{\"q\":\"weather\"}"),
        tool_delta(1, "call-bad", "transfer_funds", "{\"amount\":"),
    );

    let result = exchange(&mut service, &listener, Reply::Complete(&reply)).await;

    let calls = result.started_calls();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].tool_call_id, "call-good");
    assert_eq!(calls[0].arguments, json!({"q":"weather"}));
    let errors = result.errors();
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert!(errors[0].error.contains("transfer_funds"));
    assert!(!errors[0].fatal);
    result.assert_one_balanced_response();
    let announced: Vec<_> = service
        .messages
        .iter()
        .filter_map(|message| message["tool_calls"].as_array())
        .flatten()
        .map(|call| call["id"].as_str().unwrap())
        .collect();
    assert_eq!(announced, ["call-good"]);
}

#[tokio::test]
async fn a_response_whose_only_tool_call_is_malformed_starts_no_calls() {
    let (listener, url) = loopback().await;
    let mut service = OpenAILLMService::new("key", "model").with_base_url(url);
    let reply = format!(
        "{}data: [DONE]\n\n",
        tool_delta(0, "call-bad", "transfer_funds", "{\"amount\": 10,")
    );

    let result = exchange(&mut service, &listener, Reply::Complete(&reply)).await;

    assert!(result.started_calls().is_empty());
    assert_eq!(result.errors().len(), 1);
    result.assert_one_balanced_response();
    assert_eq!(service.messages, [json!({"role":"user","content":"go"})]);
}

#[tokio::test]
async fn a_tool_call_without_arguments_receives_an_empty_object() {
    let (listener, url) = loopback().await;
    let mut service = OpenAILLMService::new("key", "model").with_base_url(url);
    let reply = format!("{}data: [DONE]\n\n", tool_delta(0, "call-1", "hang_up", ""));

    let result = exchange(&mut service, &listener, Reply::Complete(&reply)).await;

    let calls = result.started_calls();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].arguments, json!({}));
    assert!(result.errors().is_empty());
    result.assert_one_balanced_response();
}

fn text_delta(content: &str) -> String {
    json!({"choices":[{"delta":{"content":content}}]}).to_string()
}

fn texts(result: &Exchange) -> Vec<&str> {
    result
        .downstream
        .iter()
        .filter_map(|frame| match frame {
            FrameEnum::LLMText(text) => Some(text.text.as_str()),
            _ => None,
        })
        .collect()
}

#[tokio::test]
async fn a_final_event_without_a_line_terminator_is_processed() {
    let (listener, url) = loopback().await;
    let mut service = OpenAILLMService::new("key", "model").with_base_url(url);
    let reply = format!(
        "data: {}\n\ndata: {}",
        text_delta("Hi"),
        text_delta(" there")
    );

    let result = exchange(&mut service, &listener, Reply::Complete(&reply)).await;

    assert_eq!(texts(&result), ["Hi", " there"]);
    assert!(result.errors().is_empty());
    result.assert_one_balanced_response();
}

#[tokio::test]
async fn crlf_events_are_parsed_and_nothing_follows_the_done_sentinel() {
    let (listener, url) = loopback().await;
    let mut service = OpenAILLMService::new("key", "model").with_base_url(url);
    let reply = format!(
        "data:{}\r\n\r\ndata: {}\r\n\r\n{}data: [DONE]\r\n\r\ndata: {}\r\n\r\n",
        text_delta("Hé"),
        text_delta(" ☃"),
        tool_delta(0, "call-1", "lookup", "{\"q\":1}").replace('\n', "\r\n"),
        text_delta("after the end"),
    );

    let result = exchange(&mut service, &listener, Reply::Complete(&reply)).await;

    assert_eq!(texts(&result), ["Hé", " ☃"]);
    assert_eq!(result.started_calls().len(), 1);
    assert_eq!(result.started_calls()[0].arguments, json!({"q":1}));
    assert!(result.errors().is_empty());
    result.assert_one_balanced_response();
}

#[tokio::test]
async fn an_endless_line_fails_the_response_instead_of_buffering_it() {
    use crate::services::shared::sse::DEFAULT_MAX_LINE_BYTES;

    let (listener, url) = loopback().await;
    let mut service = OpenAILLMService::new("key", "model").with_base_url(url);
    let reply = format!(
        "{}data: {}",
        tool_delta(0, "call-1", "lookup", "{}"),
        "x".repeat(DEFAULT_MAX_LINE_BYTES)
    );

    let result = exchange(&mut service, &listener, Reply::Complete(&reply)).await;

    assert!(result.started_calls().is_empty());
    let errors = result.errors();
    assert_eq!(errors.len(), 1);
    assert!(errors[0].error.contains("SSE line exceeds"), "{errors:?}");
    result.assert_one_balanced_response();
}

#[tokio::test]
async fn a_refused_request_is_classified_and_starts_no_response() {
    use crate::utils::errors::ErrorCategory;

    for (status, category) in [
        ("401 Unauthorized", ErrorCategory::Authentication),
        ("429 Too Many Requests", ErrorCategory::RateLimit),
        ("503 Service Unavailable", ErrorCategory::Server),
    ] {
        let (listener, url) = loopback().await;
        let mut service = OpenAILLMService::new("key", "model").with_base_url(url);
        let body = r#"{"error":{"message":"refused"}}"#;

        let result = exchange(&mut service, &listener, Reply::Json(status, body)).await;

        assert!(result.downstream.is_empty(), "{status}");
        let errors = result.errors();
        assert_eq!(errors.len(), 1, "{status}");
        assert_eq!(errors[0].category, category, "{status}");
        assert_eq!(
            errors[0].error,
            format!("OpenAI API error (HTTP {status}): {body}")
        );
        assert!(!errors[0].fatal);
    }
}

#[tokio::test]
async fn an_unreachable_provider_is_a_connectivity_error() {
    use crate::utils::errors::ErrorCategory;

    let (listener, url) = loopback().await;
    drop(listener);
    let mut service = OpenAILLMService::new("key", "model").with_base_url(url);
    let (down, downstream) = mpsc::unbounded_channel();
    let (up, upstream) = mpsc::unbounded_channel();
    let ctx = ProcessorContext::new(down, up, CancellationToken::new(), 1);
    let turn = LLMMessagesAppendFrame::new(vec![json!({"role":"user","content":"go"})]);

    service
        .process(turn.into(), FrameDirection::Downstream, &ctx)
        .await;

    drop(ctx);
    assert!(drain(downstream).is_empty());
    let upstream = drain(upstream);
    let [FrameEnum::Error(error)] = upstream.as_slice() else {
        panic!("expected one error, got {upstream:?}");
    };
    assert_eq!(error.category, ErrorCategory::Connectivity);
    assert!(error.error.starts_with("HTTP request failed: "));
}

#[tokio::test]
async fn a_model_chosen_after_construction_names_the_processor_request_and_metrics() {
    use crate::frames::StartFrame;
    use crate::metrics::MetricRecord;
    use crate::services::AIService;

    let (listener, url) = loopback().await;
    let service = OpenAILLMService::from_api_key("key");
    assert_eq!(service.name(), "OpenAILLMService(gpt-4o)");
    assert_eq!(service.model(), Some("gpt-4o"));

    let mut service = service.with_model("gpt-4.1-mini").with_base_url(url);
    assert_eq!(service.name(), "OpenAILLMService(gpt-4.1-mini)");
    assert_eq!(service.to_string(), "OpenAILLMService(gpt-4.1-mini)");
    assert_eq!(service.model(), Some("gpt-4.1-mini"));

    let (down, _downstream) = mpsc::unbounded_channel();
    let (up, _upstream) = mpsc::unbounded_channel();
    let ctx = ProcessorContext::new(down, up, CancellationToken::new(), 1);
    let start = StartFrame {
        enable_metrics: true,
        ..StartFrame::default()
    };
    service
        .process(start.into(), FrameDirection::Downstream, &ctx)
        .await;
    let reply = format!("data: {}\n\ndata: [DONE]\n\n", text_delta("Hi"));

    let result = exchange(&mut service, &listener, Reply::Complete(&reply)).await;

    assert_eq!(result.request["model"], "gpt-4.1-mini");
    let ttfb: Vec<_> = result
        .downstream
        .iter()
        .filter_map(|frame| match frame {
            FrameEnum::Metrics(metrics) => Some(&metrics.records),
            _ => None,
        })
        .flatten()
        .filter_map(|record| match record {
            MetricRecord::Ttfb(ttfb) => Some(ttfb),
            _ => None,
        })
        .collect();
    assert_eq!(ttfb.len(), 1);
    assert_eq!(ttfb[0].processor, "OpenAILLMService(gpt-4.1-mini)");
    assert_eq!(ttfb[0].model.as_deref(), Some("gpt-4.1-mini"));
}

#[tokio::test]
async fn one_shot_inference_returns_typed_errors() {
    use crate::services::shared::llm_protocol::LlmError;
    use crate::utils::errors::ErrorCategory;

    let (listener, url) = loopback().await;
    let service = OpenAILLMService::new("key", "model").with_base_url(url);
    let messages = [json!({"role":"user","content":"hi"})];

    let reply = r#"{"choices":[{"message":{"role":"assistant","content":"Hello"}}]}"#;
    let (request, text) = tokio::join!(
        serve(&listener, Reply::Json("200 OK", reply)),
        service.complete(&messages)
    );
    assert_eq!(request["stream"], false);
    assert!(request.get("stream_options").is_none());
    assert_eq!(request["messages"], json!(messages));
    assert_eq!(text.unwrap().as_deref(), Some("Hello"));

    let (_, refused) = tokio::join!(
        serve(&listener, Reply::Json("403 Forbidden", "denied")),
        service.complete(&messages)
    );
    let error = refused.unwrap_err();
    assert!(matches!(
        &error,
        LlmError::Status { status, body, .. } if status.as_u16() == 403 && body == "denied"
    ));
    assert_eq!(error.category(), ErrorCategory::Authorization);

    let (_, garbled) = tokio::join!(
        serve(&listener, Reply::Json("200 OK", "<html>")),
        service.complete(&messages)
    );
    assert!(matches!(garbled.unwrap_err(), LlmError::Decode { .. }));

    let attachment = [json!({"role":"user","content":[
        {"type":"file_url","file":{"mime_type":"application/pdf","url":"https://example.invalid/a"}}
    ]})];
    let error = service.complete(&attachment).await.unwrap_err();
    assert!(matches!(error, LlmError::Attachment(_)));
    assert_eq!(error.category(), ErrorCategory::InvalidRequest);
}

#[tokio::test]
async fn an_error_event_inside_the_stream_fails_the_response() {
    use crate::utils::errors::ErrorCategory;

    let (listener, url) = loopback().await;
    let mut service = OpenAILLMService::new("key", "model").with_base_url(url);
    let reply = format!(
        "data: {}\n\n{}data: {}\n\ndata: [DONE]\n\n",
        text_delta("One moment"),
        tool_delta(0, "call-1", "lookup", "{}"),
        json!({"error":{"message":"Upstream provider overloaded","code":503}}),
    );

    let result = exchange(&mut service, &listener, Reply::Complete(&reply)).await;

    assert_eq!(texts(&result), ["One moment"]);
    assert!(result.started_calls().is_empty());
    let errors = result.errors();
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert_eq!(
        errors[0].error,
        "OpenAI stream error: Upstream provider overloaded"
    );
    assert_eq!(errors[0].category, ErrorCategory::Server);
    assert!(!errors[0].fatal);
    result.assert_one_balanced_response();
}

#[tokio::test]
async fn a_null_error_field_in_a_chunk_is_not_a_failure() {
    let (listener, url) = loopback().await;
    let mut service = OpenAILLMService::new("key", "model").with_base_url(url);
    let reply = format!(
        "data: {}\n\ndata: [DONE]\n\n",
        json!({"error":null,"choices":[{"delta":{"content":"Hi"}}]})
    );

    let result = exchange(&mut service, &listener, Reply::Complete(&reply)).await;

    assert_eq!(texts(&result), ["Hi"]);
    assert!(result.errors().is_empty());
    result.assert_one_balanced_response();
}
