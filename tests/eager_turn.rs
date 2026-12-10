// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use std::{sync::Arc, time::Duration};

use pipecat::{
    frames::{
        EagerTranscriptionFrame, FrameType, TranscriptionFrame, UserStartedSpeakingFrame,
        UserStoppedSpeakingFrame, UserTurnResponseCancelFrame, VADUserStartedSpeakingFrame,
    },
    observers::{FrameProcessed, Observer},
    pipeline::{ChannelPipeline, PipelineOptions},
    prelude::{async_trait, FrameEnum, StartFrame},
    processors::aggregators::{
        llm_context::LLMContext,
        llm_response::{LLMAssistantContextAggregator, LLMUserContextAggregator},
    },
    processors::FrameDirection,
    services::openai::OpenAILLMService,
    turns::EagerTurnConfig,
};
use serde_json::{json, Value};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::TcpListener,
    sync::{mpsc, Mutex, Notify},
    time::timeout,
};

#[derive(Copy, Clone, PartialEq)]
enum Case {
    Match,
    Mismatch,
    Tool,
    Timeout,
    Overflow,
    Withdraw,
    Resume,
    ConfirmBeforeBody,
}

impl Case {
    fn final_text(self) -> &'static str {
        if self == Self::Mismatch {
            "Take the ferry."
        } else {
            "Take the bus!"
        }
    }
    fn requests(self) -> usize {
        if matches!(self, Self::Match | Self::ConfirmBeforeBody) {
            1
        } else {
            2
        }
    }
}

async fn model(
    listener: TcpListener,
    case: Case,
    observed: mpsc::UnboundedSender<Value>,
    release: Arc<Notify>,
) {
    let mut count = 0;
    loop {
        let (stream, _) = listener.accept().await.unwrap();
        let mut reader = BufReader::new(stream);
        let mut headers = String::new();
        while !headers.ends_with("\r\n\r\n") {
            assert_ne!(reader.read_line(&mut headers).await.unwrap(), 0);
        }
        assert!(headers.starts_with("POST /v1/chat/completions "));
        let length: usize = headers
            .lines()
            .find_map(|line| {
                let (name, value) = line.split_once(':')?;
                name.eq_ignore_ascii_case("content-length")
                    .then(|| value.trim().parse().unwrap())
            })
            .unwrap();
        let mut body = vec![0; length];
        reader.read_exact(&mut body).await.unwrap();
        let req: Value = serde_json::from_slice(&body).unwrap();
        count += 1;
        let delta = if count == 1 && case == Case::Tool {
            json!({"tool_calls":[{"index":0,"id":"speculative-tool","type":"function","function":{"name":"lookup","arguments":"{}"}}]})
        } else if count == 1 && case == Case::Overflow {
            json!({"content":"stale ".repeat(256)})
        } else {
            let text = if count == 1 {
                "early answer"
            } else {
                "fresh answer"
            };
            json!({"content":text})
        };
        let reason = if count == 1 && case == Case::Tool {
            "tool_calls"
        } else {
            "stop"
        };
        let chunk = json!({"choices":[{"index":0,"delta":delta,"finish_reason":reason}]});
        let data = format!("data: {chunk}\n\ndata: [DONE]\n\n");
        let headers = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\nContent-Length: {}\r\n\r\n",
            data.len()
        );
        let stream = reader.get_mut();
        stream.write_all(headers.as_bytes()).await.unwrap();
        if count == 1 && case == Case::ConfirmBeforeBody {
            observed.send(req).unwrap();
            release.notified().await;
            stream.write_all(data.as_bytes()).await.unwrap();
        } else {
            stream.write_all(data.as_bytes()).await.unwrap();
            observed.send(req).unwrap();
        }
    }
}

#[derive(Default)]
struct CommittedTranscript(Notify);

#[async_trait]
impl Observer for CommittedTranscript {
    async fn on_process_frame(&self, event: &FrameProcessed) {
        if &*event.processor_name == "LLMUserContextAggregator"
            && event.frame_type == FrameType::Transcription
        {
            self.0.notify_one();
        }
    }
}

async fn exercise(case: Case) {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let url = format!("http://{}/v1", listener.local_addr().unwrap());
    let (requests, mut seen) = mpsc::unbounded_channel();
    let release = Arc::new(Notify::new());
    let endpoint = tokio::spawn(model(listener, case, requests, release.clone()));
    let initial = json!({"role":"system","content":"Use transit."});
    let history = Arc::new(Mutex::new(LLMContext::with_messages(vec![initial.clone()])));
    let defaults = EagerTurnConfig::default();
    let config = match case {
        Case::Timeout => EagerTurnConfig {
            timeout: Duration::from_millis(250),
            ..defaults
        },
        Case::Overflow => EagerTurnConfig {
            max_buffer_bytes: 256,
            ..defaults
        },
        _ => defaults,
    };
    let user = LLMUserContextAggregator::new(history.clone()).with_eager_turns(config);
    let service = OpenAILLMService::new("test-key", "local-test").with_base_url(url);
    let assistant = LLMAssistantContextAggregator::new(history.clone());
    let transcription = Arc::new(CommittedTranscript::default());
    let mut pipeline = ChannelPipeline::with_options(
        vec![Box::new(user), Box::new(service), Box::new(assistant)],
        PipelineOptions {
            observers: vec![transcription.clone()],
            ..Default::default()
        },
    );
    let mut output = pipeline.take_output().unwrap();
    let mut upstream = pipeline.take_upstream().unwrap();
    pipeline.send(StartFrame::default().into()).await;
    pipeline.send(UserStartedSpeakingFrame::new().into()).await;
    pipeline
        .send(EagerTranscriptionFrame::new("take the bus", "caller", "0").into())
        .await;
    let early = seen
        .recv()
        .await
        .expect("model must receive speculative request while the turn is open");
    assert_eq!(
        early["messages"],
        json!([initial,{"role":"user","content":"take the bus"}])
    );
    assert_eq!(
        history.lock().await.get_messages(),
        std::slice::from_ref(&initial)
    );

    // For a tool call wait for the decisive cancellation. For text, observe a
    // quiet interval after the complete SSE response was written.
    if case == Case::Withdraw {
        pipeline
            .send(UserTurnResponseCancelFrame::new().into())
            .await;
    } else if case == Case::Resume {
        pipeline
            .send(VADUserStartedSpeakingFrame::new(0.2, 1.0).into())
            .await;
    }
    let before_commit = async {
        loop {
            let frame = output.recv().await.unwrap().frame;
            assert!(
                !matches!(
                    frame,
                    FrameEnum::LLMFullResponseStart(_)
                        | FrameEnum::LLMText(_)
                        | FrameEnum::LLMFullResponseEnd(_)
                        | FrameEnum::FunctionCallsStarted(_)
                ),
                "speculative output escaped: {}",
                frame.name()
            );
            if frame.frame_type() == FrameType::UserTurnResponseCancel {
                break;
            }
        }
    };
    if matches!(
        case,
        Case::Tool | Case::Timeout | Case::Overflow | Case::Withdraw | Case::Resume
    ) {
        before_commit.await;
    } else {
        assert!(timeout(Duration::from_millis(100), before_commit)
            .await
            .is_err());
    }
    let committed = case.final_text();
    let mut final_transcript = TranscriptionFrame::new(committed, "caller", "1");
    final_transcript.finalized = true;
    pipeline.send(final_transcript.into()).await;
    // The system-priority stop may overtake a data-queue transcript if both
    // are enqueued before the user aggregator has seen that committed text.
    transcription.0.notified().await;
    if case == Case::Match {
        pipeline
            .queue_frame(
                UserStoppedSpeakingFrame::new().into(),
                FrameDirection::Upstream,
            )
            .await;
        while !matches!(
            upstream.recv().await.unwrap().frame,
            FrameEnum::UserStoppedSpeaking(_)
        ) {}
        assert_eq!(
            history.lock().await.get_messages(),
            std::slice::from_ref(&initial),
            "an upstream copy of the stop must leave the downstream turn open"
        );
    }
    if matches!(case, Case::Withdraw | Case::Resume) {
        assert!(
            timeout(Duration::from_millis(80), seen.recv())
                .await
                .is_err(),
            "a finalized transcript after withdrawal must still wait for the actual stop"
        );
    }
    pipeline.send(UserStoppedSpeakingFrame::new().into()).await;
    let mut stopped = false;
    if case == Case::ConfirmBeforeBody {
        loop {
            let frame = output.recv().await.unwrap().frame;
            if matches!(frame, FrameEnum::UserStoppedSpeaking(_)) {
                stopped = true;
                break;
            }
            assert!(!matches!(
                frame,
                FrameEnum::LLMText(_) | FrameEnum::LLMFullResponseEnd(_)
            ));
        }
        release.notify_one();
    }
    if case.requests() == 2 {
        let retry = seen.recv().await.expect("committed turn must be retried");
        assert_eq!(
            retry["messages"],
            json!([initial,{"role":"user","content":committed}])
        );
    }
    let mut start_count = 0;
    let mut answer = String::new();
    loop {
        match output.recv().await.unwrap().frame {
            FrameEnum::UserStoppedSpeaking(_) => stopped = true,
            FrameEnum::LLMFullResponseStart(_) => {
                assert!(stopped);
                start_count += 1;
            }
            FrameEnum::LLMText(chunk) => {
                assert!(stopped);
                answer.push_str(&chunk.text);
            }
            FrameEnum::LLMFullResponseEnd(_) => break,
            FrameEnum::FunctionCallsStarted(_) => panic!("speculative tool was dispatched"),
            _ => {}
        }
    }
    let expected = if case.requests() == 1 {
        "early answer"
    } else {
        "fresh answer"
    };
    assert_eq!((start_count, answer.as_str()), (1, expected));
    assert_eq!(
        history.lock().await.get_messages(),
        [
            initial,
            json!({"role":"user","content":committed}),
            json!({"role":"assistant","content":expected})
        ]
    );
    pipeline.shutdown().await;
    assert!(seen.try_recv().is_err(), "unexpected additional inference");
    endpoint.abort();
    let _ = endpoint.await;
}

#[tokio::test]
async fn matching_eager_answer_is_released_after_user_stop() {
    timeout(Duration::from_secs(8), exercise(Case::Match))
        .await
        .unwrap();
}
#[tokio::test]
async fn mismatched_eager_answer_is_replaced_by_a_committed_request() {
    timeout(Duration::from_secs(8), exercise(Case::Mismatch))
        .await
        .unwrap();
}
#[tokio::test]
async fn speculative_tool_is_cancelled_and_retried_after_commit() {
    timeout(Duration::from_secs(8), exercise(Case::Tool))
        .await
        .unwrap();
}

#[tokio::test]
async fn timed_out_prediction_retries_the_committed_turn() {
    timeout(Duration::from_secs(8), exercise(Case::Timeout))
        .await
        .unwrap();
}

#[tokio::test]
async fn oversized_speculative_body_retries_the_committed_turn() {
    timeout(Duration::from_secs(8), exercise(Case::Overflow))
        .await
        .unwrap();
}

#[tokio::test]
async fn explicit_withdrawal_retries_even_a_matching_committed_turn() {
    timeout(Duration::from_secs(8), exercise(Case::Withdraw))
        .await
        .unwrap();
}

#[tokio::test]
async fn resumed_speech_withdraws_and_waits_for_actual_stop() {
    timeout(Duration::from_secs(8), exercise(Case::Resume))
        .await
        .unwrap();
}

#[tokio::test]
async fn confirmation_before_the_sse_body_reuses_the_open_request() {
    timeout(Duration::from_secs(8), exercise(Case::ConfirmBeforeBody))
        .await
        .unwrap();
}
