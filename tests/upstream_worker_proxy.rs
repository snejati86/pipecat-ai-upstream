// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use std::{
    error::Error,
    io,
    sync::{Arc, Mutex},
    time::Duration,
};

use futures_util::{SinkExt, StreamExt};
use pipecat::{
    prelude::{
        async_trait, impl_processor, obj_id, ChannelPipeline, FrameDirection, FrameEnum, Processor,
        ProcessorContext, TextFrame,
    },
    worker::{PipelineWorker, WebSocketProxyServer, WorkerBus, WorkerOptions},
};
use serde_json::{json, Value};
use tokio::{net::TcpListener, process::Command, time::timeout};
use tokio_tungstenite::{accept_async_with_config, connect_async, tungstenite::Message};
use tokio_util::sync::CancellationToken;

type TestError = Box<dyn Error + Send + Sync>;

struct Reply {
    id: u64,
    name: &'static str,
    expected: FrameDirection,
    received: Arc<Mutex<Vec<FrameDirection>>>,
}
impl_processor!(Reply);
#[async_trait]
impl Processor for Reply {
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
        if direction != self.expected {
            ctx.send(frame, direction);
            return;
        }
        let reply = match frame {
            FrameEnum::Text(mut text) if text.text == "proxy ping" => {
                text.text = "proxy pong".into();
                text.into()
            }
            FrameEnum::LLMFullResponseStart(_)
            | FrameEnum::LLMText(_)
            | FrameEnum::LLMFullResponseEnd(_) => frame,
            _ => {
                ctx.send(frame, direction);
                return;
            }
        };
        self.received.lock().unwrap().push(direction);
        let return_direction = match direction {
            FrameDirection::Upstream => FrameDirection::Downstream,
            FrameDirection::Downstream => FrameDirection::Upstream,
        };
        ctx.send(reply, return_direction);
    }
}

fn pipeline(
    bus: &WorkerBus,
    llm: bool,
    hits: Arc<Mutex<Vec<FrameDirection>>>,
) -> io::Result<(ChannelPipeline, WebSocketProxyServer)> {
    let (bridge, proxy) = if llm {
        bus.websocket_llm_proxy("rs-proxy", "rs-worker", "py-worker")?
    } else {
        bus.websocket_text_proxy("rs-proxy", "rs-worker", "py-worker")?
    };
    let side = |expected| {
        Box::new(Reply {
            id: obj_id(),
            name: "proxy reply",
            expected,
            received: hits.clone(),
        }) as Box<dyn Processor>
    };
    Ok((
        ChannelPipeline::new(vec![
            side(FrameDirection::Upstream),
            Box::new(bridge),
            side(FrameDirection::Downstream),
        ]),
        proxy,
    ))
}

async fn serve(
    listener: TcpListener,
    proxy: WebSocketProxyServer,
    stop: CancellationToken,
) -> Result<(), TestError> {
    let (conn, _) = listener.accept().await?;
    let socket =
        accept_async_with_config(conn, Some(WebSocketProxyServer::socket_config())).await?;
    proxy.serve(socket, stop).await?;
    Ok(())
}

async fn finish(bus: &WorkerBus, worker: PipelineWorker) -> Result<(), TestError> {
    assert!(bus
        .ready_workers()
        .iter()
        .any(|w| w.worker_name == "rs-worker"));
    bus.end("rs-worker").await?;
    worker.join().await?;
    Ok(())
}

fn frame(source: &str, target: Value, frame_type: &str, direction: &str) -> Message {
    Message::Binary(serde_json::to_vec(&json!({
        "__type__": "pipecat.bus.messages.BusFrameMessage",
        "__data__": {"source":source,"target":target,
            "direction":{"__type__":"pipecat.processors.frame_processor.FrameDirection","__data__":direction},
            "frame":{"__type__":frame_type, "__data__":{"text":"proxy ping","skip_tts":true,"metadata":{"probe":37}}}
        }
    })).unwrap())
}

#[tokio::test]
async fn address_filters_and_both_bridge_directions_preserve_worker_lifecycle(
) -> Result<(), TestError> {
    timeout(Duration::from_secs(15), async {
        let bus = WorkerBus::new("rs-runner");
        let hits = Arc::new(Mutex::new(Vec::new()));
        let (pipeline, proxy) = pipeline(&bus, false, hits.clone())?;
        let listener = TcpListener::bind(("127.0.0.1", 0)).await?;
        let url = format!("ws://{}/worker", listener.local_addr()?);
        let task = tokio::spawn(serve(listener, proxy, CancellationToken::new()));
        let (mut peer, _) = connect_async(url).await?;
        let mut worker = bus.start("rs-worker", pipeline, WorkerOptions::default())?;
        worker.wait_ready().await?;
        let registry: Value = serde_json::from_slice(&peer.next().await.unwrap()?.into_data())?;
        assert_eq!(
            registry["__type__"],
            "pipecat.bus.messages.BusWorkerRegistryMessage"
        );
        assert_eq!(registry["__data__"]["source"], "rs-proxy");
        let text = "pipecat.frames.frames.TextFrame";
        for (source, target, kind) in [
            ("stranger", json!("rs-worker"), text),
            ("py-worker", json!("other"), text),
            ("py-worker", Value::Null, text),
            (
                "py-worker",
                json!("rs-worker"),
                "pipecat.frames.frames.LLMTextFrame",
            ),
            (
                "py-worker",
                json!("rs-worker"),
                "pipecat.frames.frames.EndFrame",
            ),
        ] {
            peer.send(frame(source, target, kind, "DOWNSTREAM")).await?;
        }
        for (direction, response) in [("DOWNSTREAM", "UPSTREAM"), ("UPSTREAM", "DOWNSTREAM")] {
            peer.send(frame("py-worker", json!("rs-worker"), text, direction))
                .await?;
            let payload: Value = serde_json::from_slice(&peer.next().await.unwrap()?.into_data())?;
            let data = &payload["__data__"];
            assert_eq!(data["source"], "rs-worker");
            assert_eq!(data["target"], "py-worker");
            assert_eq!(data["direction"]["__data__"], response);
            assert_eq!(data["frame"]["__data__"]["text"], "proxy pong");
            assert_eq!(data["frame"]["__data__"]["metadata"], json!({"probe":37}));
        }
        assert_eq!(
            *hits.lock().unwrap(),
            [FrameDirection::Downstream, FrameDirection::Upstream]
        );
        bus.queue_frame(
            "rs-worker",
            TextFrame::new("native").into(),
            FrameDirection::Downstream,
        )
        .await?;
        let payload: Value = serde_json::from_slice(&peer.next().await.unwrap()?.into_data())?;
        assert_eq!(payload["__data__"]["frame"]["__data__"]["text"], "native");
        bus.end("rs-worker").await?;
        worker.join().await?;
        assert!(matches!(
            peer.next().await.transpose()?,
            None | Some(Message::Close(_))
        ));
        task.await??;
        Ok(())
    })
    .await?
}

#[tokio::test]
async fn stop_before_local_readiness_closes_accepted_socket() -> Result<(), TestError> {
    timeout(Duration::from_secs(10), async {
        let bus = WorkerBus::new("rs-runner");
        let (_bridge, proxy) = bus.websocket_text_proxy("rs-proxy", "rs-worker", "py-worker")?;
        let listener = TcpListener::bind(("127.0.0.1", 0)).await?;
        let url = format!("ws://{}/worker", listener.local_addr()?);
        let stop = CancellationToken::new();
        let task = tokio::spawn(serve(listener, proxy, stop.clone()));
        let (mut peer, _) = connect_async(url).await?;
        stop.cancel();
        assert!(matches!(
            peer.next().await.transpose()?,
            None | Some(Message::Close(_))
        ));
        task.await??;
        Ok(())
    })
    .await?
}

#[tokio::test]
#[ignore = "requires Pipecat 1.18.0 with WebSocket proxy dependencies"]
async fn official_python_proxy_activates_discovers_and_exchanges_addressed_text(
) -> Result<(), TestError> {
    timeout(Duration::from_secs(35), async {
        let bus = WorkerBus::new("rs-runner");
        let hits = Arc::new(Mutex::new(Vec::new()));
        let (pipeline, proxy) = pipeline(&bus, true, hits.clone())?;
        let mut worker = bus.start("rs-worker", pipeline, WorkerOptions::default())?;
        worker.wait_ready().await?;
        let listener = TcpListener::bind(("127.0.0.1", 0)).await?;
        let url = format!("ws://{}/worker", listener.local_addr()?);
        let task = tokio::spawn(serve(listener, proxy, CancellationToken::new()));
        let output = Command::new(
            std::env::var_os("PIPECAT_PROXY_PYTHON").unwrap_or_else(|| "python3".into()),
        )
        .arg(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/upstream_worker_proxy_peer.py"
        ))
        .arg(url)
        .kill_on_drop(true)
        .output()
        .await?;
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(String::from_utf8_lossy(&output.stdout).contains("PASS"));
        task.await??;
        assert_eq!(*hits.lock().unwrap(), [FrameDirection::Downstream; 5]);
        finish(&bus, worker).await?;
        Ok(())
    })
    .await?
}

#[tokio::test]
#[ignore = "requires Pipecat 1.18.0, Starlette, and uvicorn"]
async fn native_client_reactivates_against_official_python_proxy_server() -> Result<(), TestError> {
    use std::process::Stdio;

    use pipecat::{
        frames::{Frame, LLMFullResponseEndFrame, LLMFullResponseStartFrame, LLMTextFrame},
        worker::WorkerEvent,
    };
    use tokio::io::{AsyncBufReadExt, BufReader};
    use tokio_tungstenite::tungstenite::client::IntoClientRequest;

    timeout(Duration::from_secs(45), async {
        let bus = WorkerBus::new("rs-runner");
        let (bridge, mut client) =
            bus.websocket_llm_proxy_client("rs-proxy", "rs-worker", "py-worker")?;
        let mut worker = bus.start(
            "rs-worker",
            ChannelPipeline::new(vec![Box::new(bridge)]),
            WorkerOptions::default(),
        )?;
        worker.wait_ready().await?;
        let mut events = bus.subscribe_worker_events("rs-worker")?;
        let mut python = Command::new(
            std::env::var_os("PIPECAT_PROXY_PYTHON").unwrap_or_else(|| "python3".into()),
        )
        .arg(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/upstream_worker_proxy_server.py"
        ))
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()?;
        let mut lines = BufReader::new(python.stdout.take().unwrap()).lines();
        let ready = lines.next_line().await?.expect("Python listener readiness");
        let url = ready.strip_prefix("READY ").expect("listener URL");

        for sequence in 1..=2 {
            assert!(client.ready_worker().is_none());
            assert_eq!(
                client.wait_for_worker().await.unwrap_err().kind(),
                io::ErrorKind::NotConnected
            );
            let mut request = url.into_client_request()?;
            request
                .headers_mut()
                .insert("x-proxy-test", "activation".parse()?);
            client.activate(request).await?;
            let remote = client.wait_for_worker().await?;
            assert_eq!(remote.runner, "py-runner");
            assert_eq!(remote.worker_name, "py-worker");
            assert_eq!(client.ready_worker(), Some(remote));

            let mut ping = TextFrame::new(format!("proxy ping {sequence}"));
            ping.skip_tts = Some(true);
            ping.includes_inter_frame_spaces = true;
            ping.append_to_context = false;
            ping.metadata_mut().insert("probe".into(), json!(sequence));
            bus.queue_frame("rs-worker", ping.into(), FrameDirection::Downstream)
                .await?;
            loop {
                let event = events.recv().await?;
                let WorkerEvent::Frame(event) = event.as_ref() else {
                    continue;
                };
                let FrameEnum::Text(reply) = &event.frame else {
                    continue;
                };
                assert_eq!(event.direction, FrameDirection::Upstream);
                assert_eq!(reply.text, format!("proxy pong {sequence}"));
                assert_eq!(reply.skip_tts, Some(true));
                assert!(reply.includes_inter_frame_spaces);
                assert!(!reply.append_to_context);
                assert_eq!(reply.metadata().len(), 1);
                assert_eq!(reply.metadata()["probe"], sequence);
                break;
            }

            if sequence == 2 {
                let mut token = LLMTextFrame::new(" native token".into());
                token.skip_tts = Some(true);
                token.append_to_context = false;
                let span: [FrameEnum; 3] = [
                    LLMFullResponseStartFrame::new().into(),
                    token.into(),
                    LLMFullResponseEndFrame::new().into(),
                ];
                for (position, mut frame) in span.into_iter().enumerate() {
                    frame
                        .metadata_mut()
                        .insert("position".into(), json!(position));
                    bus.queue_frame("rs-worker", frame, FrameDirection::Downstream)
                        .await?;
                }
                for position in 0..3 {
                    let reply = loop {
                        let event = events.recv().await?;
                        if let WorkerEvent::Frame(frame) = event.as_ref() {
                            assert_eq!(frame.direction, FrameDirection::Upstream);
                            break frame
                                .frame
                                .try_clone()
                                .expect("clone received LLM response frame");
                        }
                    };
                    assert_eq!(reply.metadata()["position"], position);
                    assert_eq!(reply.metadata()["reply"], "py-worker");
                    match (position, reply) {
                        (0, FrameEnum::LLMFullResponseStart(f)) => assert_eq!(f.skip_tts, None),
                        (1, FrameEnum::LLMText(f)) => {
                            assert_eq!(f.text, " native token");
                            assert_eq!(f.skip_tts, Some(true));
                            assert!(!f.append_to_context);
                        }
                        (2, FrameEnum::LLMFullResponseEnd(f)) => assert_eq!(f.skip_tts, None),
                        _ => panic!("unexpected proxy response at LLM span position {position}"),
                    }
                }
            }

            client.shutdown().await?;
            assert!(client.ready_worker().is_none());
            assert_eq!(lines.next_line().await?, Some(format!("CLOSED {sequence}")));
        }
        assert_eq!(lines.next_line().await?.as_deref(), Some("PASS"));
        assert!(python.wait().await?.success());
        finish(&bus, worker).await?;
        Ok(())
    })
    .await?
}
