// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use std::{future::pending, time::Duration};

use pipecat::{
    frames::{RtviFlowNode, RtviFlowNodeEnteredFrame},
    prelude::*,
    serializers::upstream_protobuf::UpstreamProtobufFrameSerializer,
    session::websocket::{
        run_rtvi_websocket_session_with_config, RtviAudioLevelOptions, RtviSessionOptions,
        RtviUiCommand,
    },
    worker::{
        JobEventKind, JobGroupOptions, RtviUiJobHandle, WorkerBus, WorkerError, WorkerOptions,
    },
};
use serde_json::json;
use tokio::{net::TcpListener, process::Command, time::timeout};
use tokio_tungstenite::accept_async;

struct UiProcessor {
    id: u64,
    name: &'static str,
    bus: WorkerBus,
    active: Option<RtviUiJobHandle>,
}

impl_processor!(UiProcessor);

#[async_trait]
impl Processor for UiProcessor {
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
        assert!(
            frame.is_system_frame()
                || !matches!(
                    frame,
                    FrameEnum::RtviUiEvent(_)
                        | FrameEnum::RtviUiSnapshot(_)
                        | FrameEnum::RtviUiCancelJobGroup(_)
                )
        );
        match frame {
            FrameEnum::RtviUiEvent(event) => {
                let mut group = self
                    .bus
                    .start_ui_job_group(
                        &["renderer"],
                        "render",
                        json!(null),
                        JobGroupOptions::default(),
                        Some("Rendering".into()),
                    )
                    .unwrap();
                ctx.send_downstream(RtviUiCommand {
                    command: "ack".into(),
                    payload: Some(json!({"request": event.msg_id, "event": event.event, "payload": event.payload})),
                }.into_frame().into());
                ctx.send_downstream(
                    RtviFlowNodeEnteredFrame::new(RtviFlowNode {
                        node: "rendering.active".into(),
                        previous_node: Some("idle".into()),
                        function: None,
                        metadata: Some(serde_json::Map::from_iter([(
                            "mode".into(),
                            json!("render"),
                        )])),
                        function_metadata: None,
                        parent: Some("rendering".into()),
                    })
                    .into(),
                );
                for _ in 0..2 {
                    ctx.send_downstream(group.recv().await.unwrap().into_frame().into());
                }
                self.active = Some(group);
            }
            FrameEnum::RtviUiSnapshot(snapshot) => {
                ctx.send_downstream(
                    RtviUiCommand {
                        command: "snapshot".into(),
                        payload: Some(json!({"request": snapshot.msg_id, "tree": snapshot.tree})),
                    }
                    .into_frame()
                    .into(),
                );
            }
            FrameEnum::RtviUiCancelJobGroup(cancel) => {
                let accepted = self
                    .active
                    .as_ref()
                    .is_some_and(|group| group.request_cancel(&cancel));
                ctx.send_downstream(RtviUiCommand {
                    command: "cancellation".into(),
                    payload: Some(json!({"request": cancel.msg_id, "accepted": accepted, "reason": cancel.reason})),
                }.into_frame().into());
                if accepted {
                    let mut group = self.active.take().unwrap();
                    let id = group.id();
                    while let Some(event) = group.recv().await {
                        ctx.send_downstream(event.into_frame().into());
                    }
                    assert!(
                        matches!(group.wait().await, Err(WorkerError::JobCancelled(cancelled)) if cancelled == id)
                    );
                }
            }
            FrameEnum::InputAudioRaw(audio) => {
                let audio = audio.audio;
                ctx.send_downstream(
                    TTSAudioRawFrame::new(audio.audio, audio.sample_rate, audio.num_channels)
                        .into(),
                );
            }
            other => ctx.send(other, direction),
        }
    }
}

#[tokio::test]
#[ignore = "requires official pipecat-ai==1.18.0 and aiohttp"]
async fn official_ui_client_exchanges_snapshots_commands_and_job_cancellation() {
    timeout(Duration::from_secs(35), async {
        let bus = WorkerBus::default();
        let mut options = WorkerOptions::default();
        options.jobs.insert("render", |job| async move {
            job.emit(JobEventKind::Update, json!({"fraction": 0.25}))
                .await;
            pending::<Result<serde_json::Value, pipecat::worker::JobError>>().await
        });
        let mut worker = bus
            .start("renderer", ChannelPipeline::new(vec![]), options)
            .unwrap();
        worker.wait_ready().await.unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let python = std::env::var_os("PIPECAT_RTVI_PYTHON").unwrap_or_else(|| "python3".into());
        let mut client = Command::new(python)
            .arg(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/tests/upstream_rtvi_ui_peer.py"
            ))
            .arg(format!("ws://{}", listener.local_addr().unwrap()))
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let server = async {
            let (stream, _) = listener.accept().await.unwrap();
            run_rtvi_websocket_session_with_config(
                accept_async(stream).await.unwrap(),
                UpstreamProtobufFrameSerializer::new(),
                vec![Box::new(UiProcessor {
                    id: obj_id(),
                    name: "RTVI UI test",
                    bus: bus.clone(),
                    active: None,
                })],
                SessionParams::default(),
                RtviSessionOptions::default().with_audio_levels(RtviAudioLevelOptions {
                    user: true,
                    bot: true,
                    period: Duration::ZERO,
                }),
            )
            .await
            .unwrap();
        };
        let verify = async {
            assert!(client.wait().await.unwrap().success());
        };
        tokio::join!(server, verify);
        bus.end("renderer").await.unwrap();
        worker.join().await.unwrap();
    })
    .await
    .expect("RTVI UI interoperability deadline");
}
