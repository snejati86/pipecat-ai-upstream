// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use super::*;
use crate::frames::{
    AggregatedTextFrame, AggregatedTextProgressFrame, InterimTranscriptionFrame, RtviFlowNode,
    RtviFlowNodeEnteredFrame,
};

fn events(rtvi: &Rtvi, frame: &FrameEnum) -> Vec<Value> {
    rtvi.output_events(frame)
        .iter()
        .map(ServerMessage::to_value)
        .collect()
}

#[tokio::test]
async fn flow_transitions_require_a_negotiated_rtvi_24_client() {
    let mut pipeline = ChannelPipeline::new(vec![]);
    let mut output = pipeline.take_output().unwrap();
    let rtvi = Rtvi::new(false, RtviOptions::default());
    let flow: FrameEnum = RtviFlowNodeEnteredFrame::new(RtviFlowNode {
        node: "welcome.confirm".into(),
        previous_node: None,
        function: None,
        metadata: None,
        function_metadata: None,
        parent: Some("welcome".into()),
    })
    .into();
    assert!(events(&rtvi, &flow).is_empty());
    for (version, sends_flow) in [("2.3.1", false), ("2.4.0", true)] {
        rtvi.receive(
            &pipeline,
            InputTransportMessageFrame::new(json!({
                "label": "rtvi-ai", "type": "client-ready", "id": "ready",
                "data": {"version": version}
            }))
            .into(),
        )
        .await;
        let ready = output.recv().await.unwrap();
        rtvi.output_events(&ready.frame);
        let events = events(&rtvi, &flow);
        if sends_flow {
            assert_eq!(
                events,
                [
                    json!({"label":"rtvi-ai", "type":"flow-node-entered", "data":{"node":"welcome.confirm", "parent":"welcome"}})
                ]
            );
        } else {
            assert!(events.is_empty());
        }
    }
    pipeline.shutdown().await;
}

#[tokio::test]
async fn typed_ui_preserves_sender_and_raw_dispatch_preserves_the_envelope() {
    let pipeline = ChannelPipeline::new(vec![]);
    let mut input = InputTransportMessageFrame::new(json!({
        "label": "rtvi-ai", "type": "ui-event", "id": "button-1",
        "data": {"event": "click", "extra": "app value"},
    }));
    input.set_transport_source(Some("participant".into()));
    let decoded = Rtvi::new(false, RtviOptions::default())
        .receive(&pipeline, input.clone().into())
        .await
        .unwrap();
    assert_eq!(decoded.id(), input.id());
    assert_eq!(decoded.transport_source(), Some("participant"));
    let FrameEnum::RtviUiEvent(event) = decoded else {
        panic!("expected a typed UI event");
    };
    assert_eq!(event.msg_id, "button-1");
    assert_eq!(event.event, "click");
    assert_eq!(event.payload, None);

    let raw = Rtvi::new(
        false,
        RtviOptions::default()
            .with_raw_file_envelopes()
            .with_raw_ui_envelopes(),
    )
    .receive(&pipeline, input.clone().into())
    .await;
    let Some(FrameEnum::InputTransportMessage(raw)) = raw else {
        panic!("expected the unmodified UI envelope");
    };
    assert_eq!(raw.message, input.message);
    assert_eq!(raw.transport_source(), input.transport_source());
    pipeline.shutdown().await;
}

#[test]
fn negotiation_gates_segment_fields_and_optional_transcripts() {
    let rtvi = Rtvi::new(
        false,
        RtviOptions {
            stt_raw_text: true,
            ..RtviOptions::default()
        },
    );
    let segment: FrameEnum =
        AggregatedTextFrame::new("hello".into(), "sentence".into(), true).into();
    assert!(events(&rtvi, &segment).is_empty());
    rtvi.ready.store(true, Ordering::Release);
    let output = events(&rtvi, &segment);
    assert_eq!(output[0]["data"]["segment_id"], segment.id());
    assert_eq!(
        output[0]["data"]["spoken_progress"]["remaining_text"],
        "hello"
    );
    assert!(output[0]["data"].get("spoken").is_none());

    let transcript = InterimTranscriptionFrame::new("wo", "user", "now").into();
    let output = events(&rtvi, &transcript);
    assert_eq!(output.len(), 3);
    assert_eq!(output[0]["type"], "user-input");
    assert_eq!(output[0]["data"]["final"], false);
    assert_eq!(output[1]["type"], "stt-raw-text");

    rtvi.level.store(ProtocolLevel::V1);
    let output = events(&rtvi, &segment);
    assert_eq!(output[0]["data"]["spoken"], false);
    assert!(output[0]["data"].get("spoken_status").is_none());
    assert!(events(&rtvi, &transcript)
        .iter()
        .all(|event| event["type"] != "stt-raw-text"));
}

#[test]
fn progress_keeps_segment_identity_and_reports_the_spoken_boundary() {
    let rtvi = Rtvi::new(false, RtviOptions::default());
    rtvi.ready.store(true, Ordering::Release);
    let text = AggregatedTextFrame::new("Hello world".into(), "sentence".into(), true);
    let mut progress = AggregatedTextProgressFrame::new(&text, "Hello", " world");
    progress.delivery = Some(vec!["warm".into()]);
    let progress = FrameEnum::from(progress);
    let complete = AggregatedTextProgressFrame::new(&text, "Hello world", "").into();
    let output = events(&rtvi, &progress);
    assert_eq!(output[0]["type"], "bot-output");
    assert_eq!(output[0]["data"]["segment_id"], text.id());
    assert_eq!(output[0]["data"]["spoken_status"], "in-progress");
    assert_eq!(
        output[0]["data"]["spoken_progress"]["accumulated_text"],
        "Hello"
    );
    assert_eq!(
        output[0]["data"]["spoken_progress"]["remaining_text"],
        " world"
    );
    assert_eq!(output[0]["data"]["delivery"], json!(["warm"]));
    let output = events(&rtvi, &complete);
    assert_eq!(output[0]["data"]["segment_id"], text.id());
    assert_eq!(output[0]["data"]["spoken_status"], "completed");
    rtvi.level.store(ProtocolLevel::V1);
    assert!(events(&rtvi, &progress).is_empty());
}

#[test]
fn protocol_levels_are_ordered_and_survive_atomic_storage() {
    let levels = [
        ("1.9.0", ProtocolLevel::V1),
        ("2.1.0", ProtocolLevel::V2_0),
        ("2.2.5", ProtocolLevel::V2_2),
        ("2.3.0", ProtocolLevel::V2_3),
        ("2.17.0", ProtocolLevel::V2_4),
    ];
    let shared = AtomicProtocolLevel::new(ProtocolLevel::DEFAULT);
    assert_eq!(shared.load(), ProtocolLevel::V2_3);
    for (version, level) in levels {
        assert_eq!(ProtocolLevel::negotiate(version), Some(level));
        shared.store(level);
        assert_eq!(shared.load(), level);
    }
    assert!(levels.is_sorted_by(|(_, older), (_, newer)| older < newer));
    for version in ["3.0.0", "0.9.0", "2.4", "2.4.0.0", "2.x.0", "", "-1.0.0"] {
        assert_eq!(ProtocolLevel::negotiate(version), None, "{version}");
    }
}

#[tokio::test]
async fn capability_hook_adjusts_each_handshake() {
    let mut pipeline = ChannelPipeline::new(vec![]);
    let mut output = pipeline.take_output().unwrap();
    let camera = Arc::new(AtomicBool::new(false));
    let available = camera.clone();
    let rtvi = Rtvi::new(
        false,
        RtviSessionOptions::from(RtviOptions::default()).with_capability_hook(
            move |capabilities| {
                capabilities.video_in = Some(available.load(Ordering::Acquire));
            },
        ),
    );
    for video_in in [false, true] {
        camera.store(video_in, Ordering::Release);
        rtvi.receive(
            &pipeline,
            InputTransportMessageFrame::new(json!({
                "label": "rtvi-ai", "type": "client-ready", "id": "ready",
                "data": {"version": "2.4.0"}
            }))
            .into(),
        )
        .await;
        let FrameEnum::OutputTransportMessageUrgent(ready) = output.recv().await.unwrap().frame
        else {
            panic!("expected the handshake reply");
        };
        assert_eq!(
            ready.message["data"]["capabilities"],
            json!({"audio_in": true, "video_in": video_in})
        );
    }
    pipeline.shutdown().await;
}
