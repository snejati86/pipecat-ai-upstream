// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use std::collections::HashMap;
use std::time::Duration;

use pipecat::frames::{
    LLMMessagesUpdateFrame, LLMUpdateSettingsFrame, ManuallySwitchServiceFrame, STTMetadataFrame,
};
use pipecat::pipeline::parallel::{FrameOrder, ParallelPipeline, SyncParallelPipeline};
use pipecat::pipeline::service_switcher::{ServiceSwitcher, ServiceSwitcherStrategy};
use pipecat::prelude::*;
use serde_json::{json, Value};

struct Label {
    id: u64,
    name: &'static str,
    slow: bool,
}

impl_processor!(Label);

#[async_trait]
impl Processor for Label {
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
        if matches!(frame, FrameEnum::Text(_)) {
            if self.slow {
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            ctx.send(TextFrame::new(self.name).into(), direction);
        }
        ctx.send(frame, direction);
    }
}

struct Gate {
    id: u64,
    name: &'static str,
    open: Option<Arc<tokio::sync::Notify>>,
}

impl_processor!(Gate);

#[async_trait]
impl Processor for Gate {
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
        match &frame {
            FrameEnum::Start(_) => ctx.send(TextFrame::new("ready").into(), direction),
            FrameEnum::Text(_) => {
                if let Some(open) = &self.open {
                    open.notified().await;
                    ctx.send(TextFrame::new("finished").into(), direction);
                }
            }
            _ => {}
        }
        ctx.send(frame, direction);
    }
}

#[tokio::test]
async fn streaming_parallel_releases_ready_branch_before_the_other_finishes() {
    let open = Arc::new(tokio::sync::Notify::new());
    let parallel = ParallelPipeline::new(vec![
        vec![Box::new(Gate {
            id: 1,
            name: "gated",
            open: Some(open.clone()),
        })],
        vec![Box::new(Gate {
            id: 2,
            name: "ready",
            open: None,
        })],
    ]);
    let mut pipeline = ChannelPipeline::new(vec![Box::new(parallel)]);
    let mut output = pipeline.take_output().unwrap();
    pipeline.send(StartFrame::default().into()).await;

    tokio::time::timeout(Duration::from_secs(2), async {
        assert!(matches!(output.recv().await.unwrap().frame, FrameEnum::Start(_)));
        for _ in 0..2 {
            assert!(matches!(output.recv().await.unwrap().frame, FrameEnum::Text(text) if text.text == "ready"));
        }

        pipeline.send(TextFrame::new("shared").into()).await;
        assert!(matches!(output.recv().await.unwrap().frame, FrameEnum::Text(text) if text.text == "shared"));
        open.notify_one();
        pipeline.flush_pipeline(Duration::from_secs(1)).await.unwrap();
        assert!(matches!(output.try_recv().unwrap().frame, FrameEnum::Text(text) if text.text == "finished"));
        assert!(output.try_recv().is_none());
    }).await.unwrap();
    pipeline.shutdown().await;
}

#[tokio::test]
async fn parallel_round_joins_branches_in_order_and_deduplicates_shared_frames() {
    for (order, expected) in [
        (FrameOrder::Arrival, ["fast", "slow"]),
        (FrameOrder::Pipeline, ["slow", "fast"]),
    ] {
        let parallel = SyncParallelPipeline::new(vec![
            vec![Box::new(Label {
                id: 1,
                name: "slow",
                slow: true,
            })],
            vec![Box::new(Label {
                id: 2,
                name: "fast",
                slow: false,
            })],
        ])
        .with_frame_order(order)
        .with_sync_timeout(Duration::from_secs(1));
        let mut pipeline = ChannelPipeline::new(vec![Box::new(parallel)]);
        let mut output = pipeline.take_output().unwrap();
        pipeline.send(StartFrame::default().into()).await;
        pipeline.send(TextFrame::new("shared").into()).await;
        pipeline
            .flush_pipeline(Duration::from_secs(2))
            .await
            .unwrap();

        assert!(matches!(
            output.try_recv().unwrap().frame,
            FrameEnum::Start(_)
        ));
        let mut texts = Vec::new();
        while let Some(frame) = output.try_recv() {
            let FrameEnum::Text(text) = frame.frame else {
                panic!("unexpected frame");
            };
            texts.push(text.text);
        }
        assert_eq!(
            texts
                .iter()
                .filter(|text| text.as_str() == "shared")
                .count(),
            1
        );
        texts.retain(|text| text != "shared");
        assert_eq!(texts, expected);
        pipeline.shutdown().await;
    }
}

struct MockService {
    id: u64,
    name: &'static str,
    reject: bool,
    model: String,
    context: Vec<Value>,
}

impl_processor!(MockService);

#[async_trait]
impl Processor for MockService {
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
            FrameEnum::Start(_) => {
                ctx.send_downstream(
                    STTMetadataFrame::new(self.name.into(), self.id as f64 / 10.0).into(),
                );
                ctx.send(frame, direction);
            }
            FrameEnum::LLMUpdateSettings(update) => {
                if let Some(model) = update.settings.get("model").and_then(Value::as_str) {
                    self.model = model.into();
                }
            }
            FrameEnum::LLMMessagesUpdate(update) => {
                self.context = update.messages;
            }
            FrameEnum::Text(_) if self.reject => {
                ctx.send_upstream(
                    ErrorFrame::non_fatal("rejected")
                        .with_category(ErrorCategory::Authentication)
                        .into(),
                );
            }
            FrameEnum::Text(_) => {
                ctx.send_downstream(
                    TextFrame::new(format!("{}/{}", self.model, self.context.len())).into(),
                );
            }
            other => ctx.send(other, direction),
        }
    }
}

async fn receive(receiver: &mut pipecat::pipeline::PriorityReceiver, expected: &str) -> FrameEnum {
    tokio::time::timeout(Duration::from_secs(2), receiver.recv())
        .await
        .unwrap_or_else(|_| panic!("timed out waiting for {expected}"))
        .unwrap_or_else(|| panic!("pipeline closed before {expected}"))
        .frame
}

#[tokio::test]
async fn failover_preserves_standby_settings_and_routes_future_work() {
    let service = |id, name, reject| MockService {
        id,
        name,
        reject,
        model: name.into(),
        context: Vec::new(),
    };
    let switcher = ServiceSwitcher::new(
        vec![
            Box::new(service(1, "primary", true)),
            Box::new(service(2, "backup", false)),
        ],
        ServiceSwitcherStrategy::Failover,
    );
    let handle = switcher.handle();
    let mut pipeline = ChannelPipeline::new(vec![Box::new(switcher)]);
    let mut output = pipeline.take_output().unwrap();
    let mut upstream = pipeline.take_upstream().unwrap();

    pipeline.send(StartFrame::default().into()).await;
    assert!(matches!(
        receive(&mut output, "start").await,
        FrameEnum::Start(_)
    ));
    assert!(
        matches!(receive(&mut output, "primary metadata").await, FrameEnum::STTMetadata(meta) if meta.service_name == "primary")
    );
    pipeline
        .send(
            LLMUpdateSettingsFrame::new(HashMap::from([("model".into(), json!("standby-ready"))]))
                .for_service(2)
                .into(),
        )
        .await;
    pipeline
        .send(LLMMessagesUpdateFrame::new(vec![json!({"role": "user", "content": "hello"})]).into())
        .await;
    pipeline
        .send(TextFrame::new("fail the primary").into())
        .await;

    let FrameEnum::ServiceSwitched(event) = receive(&mut output, "failover notification").await
    else {
        panic!("expected service failover");
    };
    assert_eq!((event.previous_service_id, event.active_service_id), (1, 2));
    assert_eq!(handle.active_service_id(), Some(2));
    assert!(
        matches!(receive(&mut output, "standby metadata").await, FrameEnum::STTMetadata(meta) if meta.service_name == "backup" && meta.ttfs_p99_latency == 0.2)
    );

    pipeline.send(TextFrame::new("use the backup").into()).await;
    let FrameEnum::Text(backup) = receive(&mut output, "standby text").await else {
        panic!("expected backup output");
    };
    assert_eq!(backup.text, "standby-ready/1");

    pipeline
        .send(ManuallySwitchServiceFrame::new(1).into())
        .await;
    assert!(matches!(
        receive(&mut upstream, "unavailable error").await,
        FrameEnum::Error(_)
    ));
    assert_eq!(handle.active_service_id(), Some(2));
    assert!(handle.set_usable(1, true));
    pipeline
        .send(ManuallySwitchServiceFrame::new(1).into())
        .await;
    assert!(
        matches!(receive(&mut output, "manual notification").await, FrameEnum::ServiceSwitched(switched) if switched.active_service_id == 1)
    );
    assert!(
        matches!(receive(&mut output, "restored metadata").await, FrameEnum::STTMetadata(meta) if meta.service_name == "primary")
    );
    pipeline.send(EndFrame::new().into()).await;
    assert!(matches!(
        receive(&mut output, "end").await,
        FrameEnum::End(_)
    ));
    pipeline.shutdown().await;
}
