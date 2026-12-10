// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use std::future::Future;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use pipecat::frames::{
    AggregatedTextFrame, AggregatedTextProgressFrame, OutputTransportMessageFrame,
};
use pipecat::prelude::*;
use pipecat::serializers::upstream_protobuf::UpstreamProtobufFrameSerializer;
use pipecat::serializers::WireData;
use pipecat::session::websocket::{
    run_rtvi_websocket_session, run_websocket_session, RtviClientMessage,
};
use tokio::net::TcpListener;
use tokio_tungstenite::{accept_async, connect_async, tungstenite::Message};

struct PeakMeter {
    id: u64,
    name: &'static str,
}

impl_processor!(PeakMeter);

#[async_trait]
impl Processor for PeakMeter {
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
        match frame {
            FrameEnum::InputAudioRaw(input) => {
                let peak = input
                    .audio
                    .audio
                    .as_chunks::<2>()
                    .0
                    .iter()
                    .map(|&bytes| i16::from_le_bytes(bytes).unsigned_abs())
                    .max()
                    .unwrap_or(0);
                ctx.send_downstream(
                    OutputTransportMessageFrame::new(serde_json::json!({ "peak": peak })).into(),
                );
            }
            FrameEnum::InputTransportMessage(input) => {
                if let Some(request) = RtviClientMessage::from_message(&input.message) {
                    if request.kind == "measure" {
                        use pipecat::metrics::{MetricRecord, TTFBMetricsData};
                        ctx.send_downstream(
                            MetricsFrame::from_records(vec![MetricRecord::Ttfb(TTFBMetricsData {
                                processor: "Meter".into(),
                                model: None,
                                value: 0.25,
                            })])
                            .into(),
                        );
                    }
                    if request.kind == "beep" {
                        ctx.send_downstream(OutputAudioRawFrame::new(vec![0, 64], 16000, 1).into());
                    }
                    if request.kind == "progress" {
                        let segment =
                            AggregatedTextFrame::new("Hello world".into(), "sentence".into(), true);
                        let mut partial =
                            AggregatedTextProgressFrame::new(&segment, "Hello", " world");
                        partial.delivery = Some(vec!["warm".into()]);
                        let complete =
                            AggregatedTextProgressFrame::new(&segment, "Hello world", "");
                        ctx.send_downstream(segment.into());
                        ctx.send_downstream(partial.into());
                        ctx.send_downstream(complete.into());
                    }
                    ctx.send_downstream(
                        request
                            .respond(serde_json::json!({"echo": request.data}))
                            .into(),
                    );
                }
            }
            FrameEnum::InputDTMF(key) => {
                ctx.send_downstream(
                    OutputTransportMessageFrame::new(
                        serde_json::json!({"button": key.button.to_string()}),
                    )
                    .into(),
                );
            }
            FrameEnum::LLMMessagesAppend(text) => {
                let prompt = text.messages[0]["content"].as_str().unwrap();
                ctx.send_downstream(
                    AggregatedTextFrame::new(format!("Heard {prompt}"), "sentence".into(), false)
                        .into(),
                );
            }
            other => ctx.send(other, direction),
        }
    }
}

async fn run_session<F: Future<Output = ()>>(
    processor: impl Processor + 'static,
    params: SessionParams,
    rtvi: bool,
    client: impl FnOnce(String) -> F,
) {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let server = async {
        let (tcp, _) = listener.accept().await.unwrap();
        let ws = accept_async(tcp).await.unwrap();
        let serializer = UpstreamProtobufFrameSerializer::new();
        let processors: Vec<Box<dyn Processor>> = vec![Box::new(processor)];
        if rtvi {
            run_rtvi_websocket_session(ws, serializer, processors, params)
                .await
                .unwrap();
        } else {
            run_websocket_session(ws, serializer, processors, params)
                .await
                .unwrap();
        }
    };
    tokio::time::timeout(Duration::from_secs(30), async {
        tokio::join!(server, client(url));
    })
    .await
    .expect("Pipecat peer and Rust pipeline must finish");
}

#[tokio::test]
async fn python_audio_to_rust_pipeline_and_back() {
    // Frames generated by the Python pipecat-ai 1.18.0 wheel. The request is
    // OutputAudioRawFrame(id=91, name="Microphone", sample_rate=16000,
    // num_channels=1, pts=42) with little-endian PCM samples 1 and -32768.
    // The response is frames_pb2.Frame(message=MessageFrame(data='{"peak":32768}')).
    const AUDIO: &[u8] =
        b"\x12\x1b\x08\x5b\x12\x0aMicrophone\x1a\x04\x01\x00\x00\x80\x20\x80\x7d\x28\x01\x30\x2a";
    const PEAK: &[u8] = b"\x22\x10\x0a\x0e{\"peak\":32768}";
    run_session(
        PeakMeter {
            id: obj_id(),
            name: "PeakMeter",
        },
        SessionParams::default(),
        false,
        |url| async move {
            let (mut ws, _) = connect_async(url.as_str()).await.unwrap();
            ws.send(Message::Binary(AUDIO.to_vec())).await.unwrap();
            assert_eq!(
                ws.next().await.unwrap().unwrap(),
                Message::Binary(PEAK.to_vec())
            );
            ws.close(None).await.unwrap();
        },
    )
    .await;
}

struct StalledSetup {
    id: u64,
    name: &'static str,
}

impl_processor!(StalledSetup);

#[async_trait]
impl Processor for StalledSetup {
    fn name(&self) -> &str {
        self.name
    }

    fn id(&self) -> u64 {
        self.id
    }

    async fn setup(&mut self) {
        std::future::pending().await
    }

    async fn process(
        &mut self,
        frame: FrameEnum,
        direction: FrameDirection,
        ctx: &ProcessorContext,
    ) {
        ctx.send(frame, direction);
    }
}

#[tokio::test]
async fn fatal_setup_error_reaches_rtvi_client_before_close() {
    run_session(
        StalledSetup {
            id: obj_id(),
            name: "stalled setup",
        },
        SessionParams {
            pipeline_options: PipelineOptions {
                setup_timeout: Some(Duration::from_millis(50)),
                ..PipelineOptions::default()
            },
            ..SessionParams::default()
        },
        true,
        |url| async move {
            let (mut ws, _) = connect_async(url).await.unwrap();
            let next = ws.next().await.unwrap().unwrap();
            let Message::Binary(bytes) = next else {
                panic!("expected error event")
            };
            let mut serializer = UpstreamProtobufFrameSerializer::new();
            let Some(FrameEnum::InputTransportMessage(frame)) = decode(&mut serializer, &bytes)
            else {
                panic!("expected incoming RTVI message");
            };
            assert_eq!(frame.message["type"], "error");
            assert_eq!(frame.message["data"]["fatal"], true);
            assert!(frame.message["data"]["error"]
                .as_str()
                .unwrap()
                .contains("stalled setup"));
            assert!(matches!(
                ws.next().await.unwrap().unwrap(),
                Message::Close(_)
            ));
        },
    )
    .await;
}

#[tokio::test]
#[ignore = "requires pipecat-ai==1.18.0 installed for python3"]
async fn live_python_peer() {
    run_session(
        PeakMeter {
            id: obj_id(),
            name: "PeakMeter",
        },
        SessionParams {
            enable_metrics: true,
            ..SessionParams::default()
        },
        true,
        |url| async move {
            let status = tokio::process::Command::new("python3")
                .arg(concat!(
                    env!("CARGO_MANIFEST_DIR"),
                    "/tests/upstream_protobuf_peer.py"
                ))
                .arg(url)
                .kill_on_drop(true)
                .status()
                .await
                .expect("could not start Python peer");
            assert!(status.success(), "Python Pipecat peer exited with {status}");
        },
    )
    .await;
}

struct Playback {
    speaking_updates: tokio::sync::mpsc::UnboundedSender<bool>,
    id: u64,
    name: &'static str,
}

impl_processor!(Playback);

#[async_trait]
impl Processor for Playback {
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
        if direction == FrameDirection::Upstream {
            match &frame {
                FrameEnum::BotStartedSpeaking(_) => self.speaking_updates.send(true).unwrap(),
                FrameEnum::BotStoppedSpeaking(_) => self.speaking_updates.send(false).unwrap(),
                _ => {}
            }
        }
        if let FrameEnum::Text(_) = frame {
            let samples = [24000i16, -24000];
            let pcm: Vec<u8> = samples.into_iter().flat_map(i16::to_le_bytes).collect();
            let mut tts = TTSAudioRawFrame::new(pcm.clone(), 16_000, 1);
            tts.fields.pts = Some(91);
            ctx.send_downstream(tts.into());
            ctx.send_downstream(VolumeFrame::new(1.0).into());
            ctx.send_downstream(VolumeGainFrame::new(2.0).into());
            ctx.send_downstream(OutputAudioRawFrame::new(pcm, 16_000, 1).into());
        } else {
            ctx.send(frame, direction);
        }
    }
}

#[tokio::test]
async fn websocket_applies_playback_volume_in_audio_order() {
    let latency = Arc::new(pipecat::observers::UserBotLatencyObserver::new());
    let mut latencies = latency.subscribe();
    let params = SessionParams {
        pipeline_options: pipecat::pipeline::PipelineOptions {
            observers: vec![latency],
            ..Default::default()
        },
        audio_out_volume: 0.5,
        silence_timeout_ms: 100,
        ..Default::default()
    };
    let (speaking_updates, mut speaking) = tokio::sync::mpsc::unbounded_channel();
    run_session(
        Playback {
            speaking_updates,
            id: obj_id(),
            name: "Playback",
        },
        params,
        false,
        |url| async move {
            let (mut ws, _) = connect_async(url.as_str()).await.unwrap();
            let mut serializer = UpstreamProtobufFrameSerializer::new();
            let Some(SerializedFrame::Binary(start)) =
                serializer.serialize(&TextFrame::new("play").into())
            else {
                panic!("expected text wire frame");
            };
            ws.send(Message::Binary(start)).await.unwrap();
            for (expected, pts) in [
                ([12_000i16, -12_000], Some(91)),
                ([i16::MAX, i16::MIN], None),
            ] {
                let Message::Binary(bytes) = ws.next().await.unwrap().unwrap() else {
                    panic!("expected audio on the wire");
                };
                let Some(FrameEnum::InputAudioRaw(received)) = decode(&mut serializer, &bytes)
                else {
                    panic!("expected audio frame");
                };
                let expected: Vec<u8> = expected.into_iter().flat_map(i16::to_le_bytes).collect();
                assert_eq!(received.audio.audio, expected);
                assert_eq!(received.fields.pts, pts);
            }
            assert_eq!(speaking.recv().await, Some(true));
            assert_eq!(speaking.recv().await, Some(false));
            let turn = latencies.recv().await.unwrap();
            assert_eq!(
                turn.measured_from,
                pipecat::observers::MeasuredFrom::ClientConnected
            );
            assert!(turn.first_audio.is_some());
            ws.close(None).await.unwrap();
        },
    )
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
