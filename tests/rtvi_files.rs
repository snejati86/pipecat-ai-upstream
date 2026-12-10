// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use futures_util::{SinkExt, StreamExt};
use pipecat::{
    frames::{FileSource, Frame, OutputTransportMessageFrame},
    prelude::*,
    processors::aggregators::llm_response::{
        LLMAssistantContextAggregator, LLMUserContextAggregator,
    },
    serializers::{
        upstream_protobuf::UpstreamProtobufFrameSerializer, FrameSerializer, SerializedFrame,
        WireData,
    },
    services::openai::OpenAILLMService,
    session::websocket::{
        run_rtvi_websocket_session_with_options, run_rtvi_websocket_session_with_raw_files,
        RTVI_FILE_REQUEST_ID,
    },
};
use serde_json::{json, Value};
use std::{future::Future, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    sync::{oneshot, Mutex},
    time::timeout,
};
use tokio_tungstenite::{
    accept_async, connect_async,
    tungstenite::{error::ProtocolError, Error as WsError, Message},
    MaybeTlsStream, WebSocketStream,
};

const PNG: &str =
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGP4z8AAAAMBAQDJ/pLvAAAAAElFTkSuQmCC";

// A one-page PDF with a cross-reference table.
const PDF: &str = "JVBERi0xLjQKMSAwIG9iago8PCAvVHlwZSAvQ2F0YWxvZyAvUGFnZXMgMiAwIFIgPj4KZW5kb2JqCjIgMCBvYmoKPDwgL1R5cGUgL1BhZ2VzIC9LaWRzIFszIDAgUl0gL0NvdW50IDEgPj4KZW5kb2JqCjMgMCBvYmoKPDwgL1R5cGUgL1BhZ2UgL1BhcmVudCAyIDAgUiAvTWVkaWFCb3ggWzAgMCAxMCAxMF0gPj4KZW5kb2JqCnhyZWYKMCA0CjAwMDAwMDAwMDAgNjU1MzUgZiAKMDAwMDAwMDAwOSAwMDAwMCBuIAowMDAwMDAwMDU4IDAwMDAwIG4gCjAwMDAwMDAxMTUgMDAwMDAgbiAKdHJhaWxlcgo8PCAvU2l6ZSA0IC9Sb290IDEgMCBSID4+CnN0YXJ0eHJlZgoxODQKJSVFT0YK";
const PDF_NAME: &str = "agenda.pdf";
const CAPTION: &str = "Read the agenda.";

fn pdf_url() -> String {
    format!("data:application/pdf;base64,{PDF}")
}

fn image_message(text: &str) -> Value {
    json!({"role":"user","content":[{"type":"text","text":text},
        {"type":"image_url","image_url":{"url":format!("data:image/png;base64,{PNG}")}}]})
}

fn user_messages() -> Vec<Value> {
    let pdf = json!({"role":"user","content":[{"type":"text","text":CAPTION},
        {"type":"file","file":{"filename":PDF_NAME,"file_data":pdf_url()}}]});
    vec![pdf, image_message("first"), image_message("second")]
}

struct FileProbe {
    name: &'static str,
    id: u64,
}
impl_processor!(FileProbe);

#[async_trait]
impl Processor for FileProbe {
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
        let info = match &frame {
            FrameEnum::UserImageRaw(f) => Some(
                json!({"image":f.metadata()[RTVI_FILE_REQUEST_ID], "size":f.image.size, "run":f.run_llm}),
            ),
            FrameEnum::UserFileRaw(f) if self.name == "before" => {
                let (kind, reference) = match &f.source {
                    FileSource::Url(v) => ("url", v),
                    FileSource::Bytes(v) => ("bytes", v),
                };
                Some(
                    json!({"file": f.metadata()[RTVI_FILE_REQUEST_ID], "kind":kind, "source":reference,
                    "mime":f.format,"name":f.filename,"options":f.custom_options,"run":f.run_llm}),
                )
            }
            FrameEnum::InputTransportMessage(f) if f.message["type"] == "send-file" => {
                Some(json!({"raw": f.message}))
            }
            FrameEnum::LLMText(f) => Some(json!({"model": f.text, "skip_tts": f.skip_tts})),
            FrameEnum::LLMFullResponseEnd(_) if self.name == "after" => Some(json!({"done": true})),
            _ => None,
        };
        // Acknowledge the typed file after forwarding it. The client can then
        // issue its next upload knowing this attachment has passed the model.
        if matches!(&frame, FrameEnum::UserFileRaw(_)) {
            ctx.send(frame, direction);
            if let Some(info) = info {
                ctx.send_downstream(OutputTransportMessageFrame::new(info).into());
            }
            return;
        }
        if let Some(info) = info {
            ctx.send_downstream(OutputTransportMessageFrame::new(info).into());
        }
        if !matches!(frame, FrameEnum::InputTransportMessage(_)) {
            ctx.send(frame, direction);
        }
    }
}

fn probe(name: &'static str) -> Box<dyn Processor> {
    Box::new(FileProbe { name, id: obj_id() })
}

async fn check_provider(
    listener: TcpListener,
    expected: &[Value],
    finished: oneshot::Receiver<()>,
) {
    let (mut stream, _) = listener.accept().await.unwrap();
    let mut reader = BufReader::new(&mut stream);
    let mut length = None;
    let mut line = String::new();
    reader.read_line(&mut line).await.unwrap();
    assert!(line.starts_with("POST /v1/chat/completions "));
    loop {
        line.clear();
        reader.read_line(&mut line).await.unwrap();
        if line == "\r\n" {
            break;
        }
        if let Some((key, value)) = line.split_once(':') {
            if key.eq_ignore_ascii_case("content-length") {
                length = Some(value.trim().parse::<usize>().unwrap());
            }
        }
    }
    let mut body = vec![0; length.unwrap()];
    reader.read_exact(&mut body).await.unwrap();
    let body: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(body["messages"], json!(expected));
    let sse="data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"image received\"}}]}\n\ndata: [DONE]\n\n";
    stream.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{sse}",sse.len()).as_bytes()).await.unwrap();
    tokio::select! {
        biased;
        _ = listener.accept() => panic!("a deferred file caused an extra model request"),
        _ = finished => {}
    }
}

async fn run_files<F: Future<Output = ()>>(
    mut expected: Vec<Value>,
    client: impl FnOnce(String, String) -> F,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let provider = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let model = OpenAILLMService::new("loopback", "vision")
        .with_base_url(format!("http://{}/v1", provider.local_addr().unwrap()));
    let context = Arc::new(Mutex::new(LLMContext::new()));
    let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ref_url = format!("http://{}/reference.pdf", origin.local_addr().unwrap());
    let (finished, done) = oneshot::channel();
    let server = async {
        let (stream, _) = listener.accept().await.unwrap();
        run_rtvi_websocket_session_with_options(
            accept_async(stream).await.unwrap(),
            UpstreamProtobufFrameSerializer::new(),
            vec![
                probe("before"),
                Box::new(LLMUserContextAggregator::new(context.clone())),
                Box::new(model),
                Box::new(LLMAssistantContextAggregator::new(context.clone())),
                probe("after"),
            ],
            SessionParams::default(),
            Default::default(),
        )
        .await
        .unwrap();
        finished.send(()).unwrap();
    };
    timeout(Duration::from_secs(30), async {
        tokio::join!(
            server,
            check_provider(provider, &expected, done),
            client(url, ref_url)
        )
    })
    .await
    .expect("RTVI file session timed out");
    assert!(
        timeout(Duration::from_millis(25), origin.accept())
            .await
            .is_err(),
        "file URL was fetched"
    );
    for message in &mut expected {
        for part in message["content"].as_array_mut().unwrap() {
            if part["type"] == "file" {
                part["type"] = json!("file_base64");
                part["file"]["mime_type"] = json!("application/pdf");
            }
        }
    }
    expected.push(json!({"role":"assistant","content":"image received"}));
    assert_eq!(context.lock().await.get_messages(), expected);
}

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;
async fn send(ws: &mut Socket, ty: &str, id: &str, data: Value) {
    let frame =
        OutputTransportMessageFrame::new(json!({"label":"rtvi-ai","type":ty,"id":id,"data":data}));
    let Some(SerializedFrame::Binary(bytes)) =
        UpstreamProtobufFrameSerializer::new().serialize(&frame.into())
    else {
        panic!("protobuf encode")
    };
    ws.send(Message::Binary(bytes)).await.unwrap();
}
async fn receive(ws: &mut Socket) -> Value {
    loop {
        let bytes = ws.next().await.unwrap().unwrap().into_data();
        if let Some(FrameEnum::InputTransportMessage(message)) =
            decode(&mut UpstreamProtobufFrameSerializer::new(), &bytes)
        {
            return message.message;
        }
    }
}
async fn disconnect(ws: &mut Socket) {
    send(ws, "disconnect-bot", "exit", json!({})).await;
    while let Some(message) = ws.next().await {
        match message {
            Ok(Message::Close(_))
            | Err(
                WsError::ConnectionClosed
                | WsError::Protocol(ProtocolError::ResetWithoutClosingHandshake),
            ) => break,
            Err(error) => panic!("WebSocket close failed: {error}"),
            Ok(_) => {}
        }
    }
}

fn image(text: &str, bytes: &str, immediate: bool) -> Value {
    json!({"content":text, "file":{"format":"image/png","source":{"type":"bytes","bytes":bytes,"width":1,"height":1}},
        "options":{"run_immediately":immediate,"audio_response":false}})
}
#[tokio::test]
async fn inline_images_reach_openai_and_other_files_reach_the_application() {
    run_files(user_messages(), |url, ref_url| async move {
        let (mut ws, _) = connect_async(url).await.unwrap();
        let invalid = [
            json!({"bytes": PNG}),
            json!({"type": "reference", "url": "unused"}),
            json!({"type": "bytes", "bytes": "!!"}),
            json!({"type": "bytes", "bytes": "data:image/jpeg;base64,aGk="}),
            json!({"type": "bytes", "bytes": "data:image/png,aGk="}),
        ];
        for (i, source) in invalid.into_iter().enumerate() {
            let id = format!("invalid-{i}");
            let data = json!({"content": "", "file": {"format": "image/png", "source": source}});
            send(&mut ws, "send-file", &id, data).await;
            let error = receive(&mut ws).await;
            assert_eq!(error["type"], "error-response");
            assert_eq!(error["id"], id);
        }

        let file = json!({
            "content": "unresolved",
            "file": {"name": "ref.pdf", "format": "application/pdf", "source": {"type": "url", "url": ref_url}},
            "options": {"run_immediately": false, "custom_options": {"citations": true}}
        });
        send(&mut ws, "send-file", "stored", file).await;
        let expected = json!({
            "file": "stored", "kind": "url", "source": ref_url, "mime": "application/pdf",
            "name": "ref.pdf", "options": {"citations": true}, "run": false
        });
        assert_eq!(receive(&mut ws).await, expected);

        let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let source = format!("http://{}/private.png", origin.local_addr().unwrap());
        let remote = json!({
            "content": "", "file": {"format": "image/png", "source": {"type": "url", "url": source}},
            "options": {"run_immediately": false}
        });
        send(&mut ws, "send-file", "url-image", remote).await;
        let reference = receive(&mut ws).await;
        assert_eq!(reference["source"], source);
        assert_eq!(reference["kind"], "url");

        let pdf = json!({
            "content": CAPTION, "file": {"name": PDF_NAME, "format": "application/pdf", "source": {"type": "bytes", "bytes": PDF}},
            "options": {"run_immediately": false}
        });
        send(&mut ws, "send-file", "pdf", pdf).await;
        assert_eq!(receive(&mut ws).await, json!({
            "file":"pdf","kind":"bytes","source":pdf_url(),"mime":"application/pdf",
            "name":PDF_NAME,"options":null,"run":false
        }));

        send(&mut ws, "send-file", "one", image("first", PNG, false)).await;
        assert_eq!(receive(&mut ws).await, json!({"image": "one", "size": [1, 1], "run": false}));

        let second = image("second", &format!("data:image/png;base64,{PNG}"), true);
        send(&mut ws, "send-file", "two", second).await;
        assert_eq!(receive(&mut ws).await, json!({"image": "two", "size": [1, 1], "run": true}));
        assert_eq!(receive(&mut ws).await, json!({"model": "image received", "skip_tts": true}));
        assert_eq!(receive(&mut ws).await, json!({"done":true}));
        assert!(timeout(Duration::from_millis(25), origin.accept()).await.is_err());

        disconnect(&mut ws).await;
    }).await;
}

#[tokio::test]
async fn immediate_unnamed_pdf_keeps_the_preceding_image_and_returns_text_only() {
    let document = json!({"role":"user","content":[
        {"type":"file","file":{"filename":"","file_data":pdf_url()}}
    ]});
    run_files(
        vec![image_message("first"), document],
        |url, _| async move {
            let (mut ws, _) = connect_async(url).await.unwrap();
            let pdf = json!({
                "content": "",
                "file": {"format":"application/pdf","source":{"type":"bytes","bytes":PDF}},
                "options":{"run_immediately":true,"audio_response":false}
            });
            // Send both Protobuf records before reading any reply. The document
            // triggers the single inference and selects text-only output for it.
            send(&mut ws, "send-file", "first", image("first", PNG, false)).await;
            send(&mut ws, "send-file", "now", pdf).await;
            let mut tokens = Vec::new();
            loop {
                let record = receive(&mut ws).await;
                if record.get("model").is_some() {
                    tokens.push(record);
                } else if record.get("done") == Some(&Value::Bool(true)) {
                    break;
                }
            }
            assert_eq!(tokens, [json!({"model":"image received","skip_tts":true})]);
            disconnect(&mut ws).await;
        },
    )
    .await;
}

#[tokio::test]
async fn application_can_keep_raw_send_file_envelopes() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let server = async {
        let (stream, _) = listener.accept().await.unwrap();
        run_rtvi_websocket_session_with_raw_files(
            accept_async(stream).await.unwrap(),
            UpstreamProtobufFrameSerializer::new(),
            vec![probe("raw")],
            SessionParams::default(),
            Default::default(),
        )
        .await
        .unwrap();
    };
    let client = async {
        let (mut ws, _) = connect_async(url).await.unwrap();
        let data = json!({"custom":"app"});
        send(&mut ws, "send-file", "original", data.clone()).await;
        assert_eq!(
            receive(&mut ws).await["raw"],
            json!({"label":"rtvi-ai","type":"send-file","id":"original","data":data})
        );
        disconnect(&mut ws).await;
    };
    timeout(Duration::from_secs(5), async {
        tokio::join!(server, client)
    })
    .await
    .unwrap();
}

#[tokio::test]
#[ignore = "requires python3 with pipecat-ai==1.18.0 and aiohttp"]
async fn official_rtvi_file_client_reaches_openai() {
    run_files(user_messages(), |url, ref_url| async move {
        let child = tokio::process::Command::new("python3")
            .arg(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/tests/upstream_rtvi_files_peer.py"
            ))
            .arg(url)
            .arg(ref_url)
            .kill_on_drop(true)
            .output()
            .await
            .unwrap();
        assert!(
            child.status.success(),
            "{}",
            String::from_utf8_lossy(&child.stderr)
        );
    })
    .await;
}

/// Decode a wire message that carries a single frame.
fn decode(serializer: &mut UpstreamProtobufFrameSerializer, bytes: &[u8]) -> Option<FrameEnum> {
    serializer
        .deserialize(WireData::Binary(bytes))
        .ok()?
        .frames
        .pop()
}
