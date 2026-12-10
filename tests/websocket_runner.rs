// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

#![cfg(feature = "runner")]

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use pipecat::frames::{FrameEnum, OutputTransportMessageFrame};
use pipecat::serializers::upstream_protobuf::UpstreamProtobufFrameSerializer;
use pipecat::serializers::{FrameSerializer, SerializedFrame, WireData};
use pipecat::session::{runner::websocket_router, SessionParams};
use serde_json::json;
use tokio_tungstenite::{connect_async, tungstenite::Message};

#[tokio::test]
async fn status_and_per_connection_rtvi_sessions() {
    let sessions = Arc::new(AtomicUsize::new(0));
    let count = sessions.clone();
    let router = websocket_router(move || {
        count.fetch_add(1, Ordering::Relaxed);
        (vec![], SessionParams::default())
    });
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
        .await
        .unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    tokio::time::timeout(Duration::from_secs(10), async {
        let status: serde_json::Value = reqwest::get(format!("http://{address}/status"))
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(
            status,
            json!({"status":"ready", "transports":["websocket"]})
        );
        assert_eq!(sessions.load(Ordering::Relaxed), 0);
        let mut codec = UpstreamProtobufFrameSerializer::new();
        for id in ["one", "two"] {
            let (mut ws, _) = connect_async(format!("ws://{address}/ws-client"))
                .await
                .unwrap();
            let request = OutputTransportMessageFrame::new(json!({
                "label":"rtvi-ai", "type":"client-ready", "id":id, "data":{"version":"2.4.0"}
            }));
            let Some(SerializedFrame::Binary(bytes)) = codec.serialize(&request.into()) else {
                panic!("RTVI request must be binary");
            };
            ws.send(Message::Binary(bytes)).await.unwrap();
            let reply = ws.next().await.unwrap().unwrap();
            let Some(FrameEnum::InputTransportMessage(reply)) =
                decode(&mut codec, &reply.into_data())
            else {
                panic!("expected RTVI reply");
            };
            assert_eq!(reply.message["type"], "bot-ready");
            assert_eq!(reply.message["id"], id);
            ws.close(None).await.unwrap();
        }
        assert_eq!(sessions.load(Ordering::Relaxed), 2);
    })
    .await
    .unwrap();
    server.abort();
}

/// Decode a wire message that carries a single frame.
fn decode(serializer: &mut UpstreamProtobufFrameSerializer, bytes: &[u8]) -> Option<FrameEnum> {
    serializer
        .deserialize(WireData::Binary(bytes))
        .ok()?
        .frames
        .pop()
}
