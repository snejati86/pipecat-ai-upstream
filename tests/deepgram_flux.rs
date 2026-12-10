// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use std::{
    collections::BTreeMap,
    sync::{Arc, OnceLock},
    time::Duration,
};

use futures_util::{SinkExt, StreamExt};
use pipecat::{
    frames::{FrameType, InputAudioRawFrame, UserTurnResponseCancelFrame},
    observers::{FramePushed, Observer},
    pipeline::{ChannelPipeline, PipelineOptions},
    prelude::{
        async_trait, impl_processor, obj_id, FrameDirection, FrameEnum, Processor,
        ProcessorContext, StartFrame,
    },
    processors::aggregators::{
        llm_context::LLMContext,
        llm_response::{LLMAssistantContextAggregator, LLMUserContextAggregator},
    },
    services::{deepgram::DeepgramSTTService, openai::OpenAILLMService},
};
use serde_json::{json, Value};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    sync::{mpsc, Mutex, Notify},
    time::timeout,
};
use tokio_tungstenite::{
    accept_hdr_async,
    tungstenite::{
        handshake::server::{Request, Response},
        Message,
    },
    WebSocketStream,
};

const RATE: u32 = 16_000;
const EAGER: &str = "buy milk";
const FINAL: &str = "buy oat milk";

async fn model(listener: TcpListener, requests: mpsc::UnboundedSender<Value>) {
    loop {
        let (stream, _) = listener.accept().await.unwrap();
        let mut reader = BufReader::new(stream);
        let mut headers = String::new();
        while !headers.ends_with("\r\n\r\n") {
            assert_ne!(reader.read_line(&mut headers).await.unwrap(), 0);
        }
        assert!(headers.starts_with("POST /v1/chat/completions "));
        let bytes: usize = headers
            .lines()
            .find_map(|line| {
                let (key, value) = line.split_once(':')?;
                key.eq_ignore_ascii_case("content-length")
                    .then(|| value.trim().parse().unwrap())
            })
            .unwrap();
        let mut bytes = vec![0; bytes];
        reader.read_exact(&mut bytes).await.unwrap();
        let body: Value = serde_json::from_slice(&bytes).unwrap();
        let transcript = body["messages"].as_array().unwrap().last().unwrap()["content"]
            .as_str()
            .unwrap();
        let answer = match transcript {
            EAGER => "withdrawn answer",
            FINAL => "confirmed answer",
            other => panic!("unexpected model input {other:?}"),
        };
        let chunk =
            json!({"choices":[{"index":0,"delta":{"content":answer},"finish_reason":"stop"}]});
        let data = format!("data: {chunk}\n\ndata: [DONE]\n\n");
        let response = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{data}",
            data.len()
        );
        reader
            .get_mut()
            .write_all(response.as_bytes())
            .await
            .unwrap();
        requests.send(body["messages"].clone()).unwrap();
    }
}

async fn turn(peer: &mut WebSocketStream<TcpStream>, event: &str, transcript: &str) {
    let value = json!({"type":"TurnInfo","event":event,"turn_index":0,"sequence_id":0,
        "transcript":transcript,"words":[],"end_of_turn_confidence":0.99,
        "audio_window_start":0.0,"audio_window_end":0.08});
    peer.send(Message::Text(value.to_string())).await.unwrap();
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Case {
    Disabled,
    Enabled,
    QueuedWithdrawal,
}

const HOLD: &str = "pause the processor";
const AFTER_RESUME: &str = "withdrawal received";

#[derive(Default)]
struct Backlog {
    held: Notify,
    resume: Notify,
    marker_transformed: Notify,
    cancel_queued: Notify,
    marker_processed: Notify,
    withdrawn_id: OnceLock<u64>,
}

#[async_trait]
impl Observer for Backlog {
    async fn on_push_frame(&self, transfer: &FramePushed) {
        if transfer.destination.name() == "Flux backlog"
            && transfer.frame_type == FrameType::UserTurnResponseCancel
            && transfer.direction == FrameDirection::Downstream
        {
            self.cancel_queued.notify_one();
        }
    }
}

struct HoldInterim {
    id: u64,
    name: &'static str,
    backlog: Arc<Backlog>,
}
impl_processor!(HoldInterim);

#[async_trait]
impl Processor for HoldInterim {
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
        if direction == FrameDirection::Downstream {
            match &frame {
                FrameEnum::InterimTranscription(text) if text.text == HOLD => {
                    self.backlog.held.notify_one();
                    self.backlog.resume.notified().await;
                }
                FrameEnum::UserTurnResponseCancel(cancel) => {
                    if let Some(id) = cancel.prediction_id {
                        self.backlog.withdrawn_id.get_or_init(|| id);
                    }
                }
                FrameEnum::EagerTranscription(prediction) if prediction.text == EAGER => {
                    // The priority cancellation actually overtook its queued prediction.
                    assert_eq!(self.backlog.withdrawn_id.get(), Some(&prediction.fields.id));
                }
                FrameEnum::InterimTranscription(text) if text.text == AFTER_RESUME => {
                    self.backlog.marker_processed.notify_one();
                }
                _ => {}
            }
        }
        ctx.send(frame, direction);
    }
}

async fn check_flux(case: Case) {
    let eager = case != Case::Disabled;

    let ws_listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let ws_root = format!("ws://{}", ws_listener.local_addr().unwrap());
    let http = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let base_url = format!("http://{}/v1", http.local_addr().unwrap());
    let (tx, mut requests) = mpsc::unbounded_channel();
    let model_task = tokio::spawn(model(http, tx));
    let system = json!({"role":"system","content":"Keep a shopping list."});
    let history = Arc::new(Mutex::new(LLMContext::with_messages(vec![system.clone()])));
    let stt = DeepgramSTTService::flux("test-key")
        .with_base_url(ws_root)
        .with_eager_end_of_turn(eager);
    let user = LLMUserContextAggregator::new(history.clone())
        .with_external_turn_completion(true)
        .with_eager_turns(Default::default());
    let llm = OpenAILLMService::new("local-key", "local-model").with_base_url(base_url);
    let assistant = LLMAssistantContextAggregator::new(history.clone());
    let backlog = Arc::new(Backlog::default());
    let mut processors: Vec<Box<dyn Processor>> = Vec::new();
    let mut options = PipelineOptions::default();
    if case == Case::QueuedWithdrawal {
        let signals = backlog.clone();
        stt.transcription_transforms().add(None, move |text, _| {
            let signals = signals.clone();
            async move {
                if text == AFTER_RESUME {
                    signals.marker_transformed.notify_one();
                }
                text
            }
        });
        options.observers.push(backlog.clone());
    }
    processors.push(Box::new(stt));
    if case == Case::QueuedWithdrawal {
        processors.push(Box::new(HoldInterim {
            id: obj_id(),
            name: "Flux backlog",
            backlog: backlog.clone(),
        }));
    }
    processors.push(Box::new(user));
    processors.push(Box::new(llm));
    processors.push(Box::new(assistant));
    let mut pipeline = ChannelPipeline::with_options(processors, options);
    let mut output = pipeline.take_output().unwrap();
    pipeline
        .send(
            StartFrame {
                audio_in_sample_rate: RATE,
                ..Default::default()
            }
            .into(),
        )
        .await;

    let (socket, _) = ws_listener.accept().await.unwrap();
    let mut peer = accept_hdr_async(socket, |request: &Request, response: Response| {
        assert_eq!(request.uri().path(), "/v2/listen");
        assert_eq!(request.headers()["authorization"], "Token test-key");
        let url = reqwest::Url::parse(&format!("http://test{}", request.uri())).unwrap();
        let query: BTreeMap<_, _> = url.query_pairs().into_owned().collect();
        assert_eq!(query["model"], "flux-general-en");
        assert_eq!(query["encoding"], "linear16");
        assert_eq!(query["sample_rate"], RATE.to_string());
        assert_eq!(
            query.get("eager_eot_threshold").map(String::as_str),
            eager.then_some("0.5")
        );
        Ok(response)
    })
    .await
    .unwrap();
    peer.send(Message::Text(
        json!({"type":"Connected","request_id":"flux-test","sequence_id":0}).to_string(),
    ))
    .await
    .unwrap();
    // Eighty milliseconds of real PCM16; accept packetization in smaller WS frames.
    let pcm = [0x12, 0x34].repeat(1280);
    pipeline
        .send(InputAudioRawFrame::new(pcm.clone(), RATE, 1).into())
        .await;
    let mut audio = Vec::new();
    while audio.len() < pcm.len() {
        if let Message::Binary(chunk) = peer.next().await.unwrap().unwrap() {
            audio.extend(chunk);
        }
    }
    assert_eq!(audio, pcm);

    turn(&mut peer, "StartOfTurn", "").await;
    if case == Case::Enabled {
        turn(&mut peer, "Update", EAGER).await;
        turn(&mut peer, "EagerEndOfTurn", EAGER).await;
        assert_eq!(
            requests.recv().await.unwrap(),
            json!([system,{"role":"user","content":EAGER}])
        );
        assert_eq!(
            history.lock().await.get_messages(),
            std::slice::from_ref(&system)
        );
        turn(&mut peer, "TurnResumed", "").await;
    } else if case == Case::QueuedWithdrawal {
        turn(&mut peer, "Update", HOLD).await;
        backlog.held.notified().await;
        turn(&mut peer, "EagerEndOfTurn", EAGER).await;
        turn(&mut peer, "TurnResumed", "").await;
        turn(&mut peer, "Update", AFTER_RESUME).await;
        // The STT reader has handled both prior packets, and the withdrawal is
        // in the blocked processor's priority queue before it resumes.
        backlog.marker_transformed.notified().await;
        backlog.cancel_queued.notified().await;
        backlog.resume.notify_one();
        backlog.marker_processed.notified().await;
        // An unmarked public cancellation for a different prediction cannot
        // reserve future connection-local IDs.
        pipeline
            .send(UserTurnResponseCancelFrame::for_prediction(u64::MAX).into())
            .await;
        pipeline
            .flush_pipeline(Duration::from_secs(2))
            .await
            .unwrap();
        assert!(
            timeout(Duration::from_millis(250), requests.recv())
                .await
                .is_err(),
            "withdrawn queued prediction issued an HTTP request"
        );
    } else {
        turn(&mut peer, "Update", EAGER).await;
    }
    if eager {
        turn(&mut peer, "Update", FINAL).await;
        turn(&mut peer, "EagerEndOfTurn", FINAL).await;
        assert_eq!(
            requests.recv().await.unwrap(),
            json!([system,{"role":"user","content":FINAL}])
        );
        assert_eq!(
            history.lock().await.get_messages(),
            std::slice::from_ref(&system)
        );
    } else {
        turn(&mut peer, "Update", FINAL).await;
        assert!(timeout(Duration::from_millis(120), requests.recv())
            .await
            .is_err());
    }
    if case == Case::QueuedWithdrawal {
        // A late duplicate naming the old prediction cannot withdraw its successor.
        let old = *backlog.withdrawn_id.get().unwrap();
        pipeline
            .send(UserTurnResponseCancelFrame::for_prediction(old).into())
            .await;
        pipeline
            .flush_pipeline(Duration::from_secs(2))
            .await
            .unwrap();
    }
    turn(&mut peer, "EndOfTurn", FINAL).await;
    if !eager {
        assert_eq!(
            requests.recv().await.unwrap(),
            json!([system,{"role":"user","content":FINAL}])
        );
    }
    let mut withdrawn = false;
    let mut stopped = false;
    let mut starts = 0;
    let mut answer = String::new();
    loop {
        match output.recv().await.unwrap().frame {
            FrameEnum::UserTurnResponseCancel(_) => withdrawn = true,
            FrameEnum::UserStoppedSpeaking(_) => stopped = true,
            FrameEnum::LLMFullResponseStart(_) => {
                assert!(stopped);
                starts += 1;
            }
            FrameEnum::LLMText(chunk) => {
                assert!(stopped);
                answer.push_str(&chunk.text);
            }
            FrameEnum::LLMFullResponseEnd(_) => break,
            other => assert!(
                !matches!(other, FrameEnum::Error(_)),
                "Flux or LLM error: {other:?}"
            ),
        }
    }
    assert_eq!(withdrawn, eager);
    assert_eq!(starts, 1);
    assert_eq!(answer, "confirmed answer");
    assert_eq!(
        history.lock().await.get_messages(),
        [
            system,
            json!({"role":"user","content":FINAL}),
            json!({"role":"assistant","content":answer}),
        ]
    );
    pipeline.shutdown().await;
    assert!(
        requests.try_recv().is_err(),
        "unexpected extra LLM inference"
    );
    model_task.abort();
    let _ = model_task.await;
}

#[tokio::test]
async fn flux_websocket_resume_withdraws_first_sse_inference_and_confirms_the_second() {
    timeout(Duration::from_secs(12), check_flux(Case::Enabled))
        .await
        .unwrap();
}

#[tokio::test]
async fn flux_without_eager_turns_runs_only_the_committed_inference() {
    timeout(Duration::from_secs(12), check_flux(Case::Disabled))
        .await
        .unwrap();
}

#[tokio::test]
async fn flux_queued_withdrawal_overtakes_prediction_and_leaves_next_prediction_intact() {
    timeout(Duration::from_secs(12), check_flux(Case::QueuedWithdrawal))
        .await
        .unwrap();
}
