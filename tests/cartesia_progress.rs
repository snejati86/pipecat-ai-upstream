// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use std::time::Duration;

use base64::{engine::general_purpose::STANDARD, Engine};
use futures_util::{SinkExt, StreamExt};
use pipecat::{
    frames::{FrameEnum, OutputTransportMessageFrame, TextFrame},
    serializers::{
        upstream_protobuf::UpstreamProtobufFrameSerializer, FrameSerializer, SerializedFrame,
        WireData,
    },
    services::{cartesia::CartesiaTTSService, shared::tts_text::expand_percentages},
    session::{websocket::run_rtvi_websocket_session, SessionParams},
};
use serde_json::{json, Value};
use tokio::{
    net::TcpListener,
    sync::oneshot,
    time::{timeout, Instant},
};
use tokio_tungstenite::{accept_async, connect_async, tungstenite::Message};

#[tokio::test]
async fn cartesia_word_alignment_follows_pcm_on_rtvi_websocket() {
    verify_cartesia_playback(
        "Hello world",
        "Hello world",
        &[("Hello", 0.0), ("world", 0.3)],
        &[("Hello", " world")],
    )
    .await;
}

#[tokio::test]
async fn cartesia_transformed_speech_keeps_source_text_and_playback_progress() {
    verify_cartesia_playback(
        "Hello 42.50% world",
        "Hello forty-two point five zero percent world",
        &[
            ("Hello", 0.0),
            ("forty", 0.04),
            ("two", 0.08),
            ("point", 0.12),
            ("five", 0.16),
            ("zero", 0.2),
            ("percent", 0.24),
            ("world", 0.3),
        ],
        &[("Hello", " 42.50% world"), ("Hello 42.50%", " world")],
    )
    .await;
}

async fn verify_cartesia_playback(
    source: &'static str,
    speech: &'static str,
    spoken_words: &[(&str, f64)],
    progress: &[(&str, &str)],
) {
    let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let output = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let api = format!("ws://{}/tts/websocket", upstream.local_addr().unwrap());
    let url = format!("ws://{}", output.local_addr().unwrap());
    let (allow_audio, wait_for_client) = oneshot::channel();
    let (timestamps_sent, wait_for_timestamps) = oneshot::channel();
    let (finished, wait_for_finish) = oneshot::channel();

    let provider = async move {
        let mut ws = accept_async(upstream.accept().await.unwrap().0)
            .await
            .unwrap();
        let msg = ws.next().await.unwrap().unwrap().into_text().unwrap();
        let request: Value = serde_json::from_str(&msg).unwrap();
        assert_eq!(request["transcript"], speech);
        assert_eq!(request["add_timestamps"], true);
        let id = &request["context_id"];
        let (words, starts): (Vec<_>, Vec<_>) = spoken_words.iter().copied().unzip();
        for (id, words, starts) in [
            (json!("obsolete"), json!(["Wrong"]), json!([0.0])),
            (id.clone(), json!(words), json!(starts)),
        ] {
            ws.send(Message::Text(
                json!({"type":"timestamps","context_id":id,
                "word_timestamps":{"words":words,"start":starts}})
                .to_string(),
            ))
            .await
            .unwrap();
        }
        timestamps_sent.send(()).unwrap();
        wait_for_client.await.unwrap();
        ws.send(Message::Text(
            json!({"type":"chunk","context_id":id,
            "data": STANDARD.encode([1; 6400])})
            .to_string(),
        ))
        .await
        .unwrap();
        ws.send(Message::Text(
            json!({"type":"done","context_id":id}).to_string(),
        ))
        .await
        .unwrap();
        let _ = wait_for_finish.await;
    };
    let session = async move {
        let socket = accept_async(output.accept().await.unwrap().0)
            .await
            .unwrap();
        let service = CartesiaTTSService::new("test", "voice")
            .with_ws_url(api)
            .with_sample_rate(8000)
            .with_word_timestamps(true);
        if source != speech {
            service
                .text_transforms()
                .add("sentence", expand_percentages(true));
        }
        run_rtvi_websocket_session(
            socket,
            UpstreamProtobufFrameSerializer::new(),
            vec![Box::new(service)],
            SessionParams {
                enable_metrics: true,
                ..SessionParams::default()
            },
        )
        .await
        .unwrap();
    };
    let client = async move {
        let mut serializer = UpstreamProtobufFrameSerializer::new();
        let (mut ws, _) = connect_async(url).await.unwrap();
        let ready = OutputTransportMessageFrame::new(
            json!({"label":"rtvi-ai","type":"client-ready","id":"1","data":{"version":"2.3.0"}}),
        );
        let Some(SerializedFrame::Binary(bytes)) = serializer.serialize(&ready.into()) else {
            panic!("missing handshake")
        };
        ws.send(Message::Binary(bytes)).await.unwrap();
        let msg = ws.next().await.unwrap().unwrap().into_data();
        let Some(FrameEnum::InputTransportMessage(reply)) = decode(&mut serializer, &msg) else {
            panic!("expected ready reply")
        };
        assert_eq!(reply.message["type"], "bot-ready");
        let Some(SerializedFrame::Binary(text)) =
            serializer.serialize(&TextFrame::new(source).into())
        else {
            panic!("missing text")
        };
        ws.send(Message::Binary(text)).await.unwrap();
        wait_for_timestamps.await.unwrap();
        let mut segment = None;
        let mut received_audio = false;
        let mut provider_ttfb = None;
        let mut release_time = None;
        let mut expected = progress.iter();
        let mut allow_audio = Some(allow_audio);
        // Until PCM arrives, only the segment announcement may leave the session.
        loop {
            let message = match timeout(Duration::from_millis(75), ws.next()).await {
                Err(_) if allow_audio.is_some() => {
                    release_time = Some(Instant::now());
                    allow_audio.take().unwrap().send(()).unwrap();
                    continue;
                }
                Err(_) => continue,
                Ok(Some(Ok(m))) => m,
                other => panic!("websocket closed: {other:?}"),
            };
            let Message::Binary(bytes) = message else {
                continue;
            };
            match decode(&mut serializer, &bytes) {
                Some(FrameEnum::InputAudioRaw(f)) => {
                    assert_eq!(f.audio.audio, vec![1; 6400]);
                    assert!(
                        provider_ttfb.is_some(),
                        "expected the Cartesia TTFB metric before audio"
                    );
                    received_audio = true;
                }
                Some(FrameEnum::InputTransportMessage(f)) if f.message["type"] == "metrics" => {
                    let metric = &f.message["data"]["ttfb"][0];
                    assert_eq!(metric["processor"], "CartesiaTTSService");
                    assert_eq!(metric["model"], "sonic-2");
                    let secs = metric["value"].as_f64().unwrap();
                    assert!(
                        secs >= 0.055,
                        "provider metric did not include the audio delay"
                    );
                    assert!(provider_ttfb.replace(secs).is_none());
                }
                Some(FrameEnum::InputTransportMessage(f)) if f.message["type"] == "bot-output" => {
                    let data = &f.message["data"];
                    assert_eq!(data["text"], source);
                    match data["spoken_status"].as_str().unwrap() {
                        "new" => segment = data["segment_id"].as_u64(),
                        status => {
                            assert!(received_audio, "spoken progress preceded audio");
                            assert!(segment.is_some());
                            assert_eq!(data["segment_id"].as_u64(), segment);
                            if status == "in-progress" {
                                let (accumulated_text, remaining_text) = expected.next().unwrap();
                                assert_eq!(
                                    data["spoken_progress"],
                                    json!({"accumulated_text":accumulated_text,"remaining_text":remaining_text})
                                );
                            } else {
                                assert_eq!(status, "completed");
                                assert!(expected.next().is_none());
                                assert_eq!(data["spoken_progress"]["accumulated_text"], source);
                                assert_eq!(data["spoken_progress"]["remaining_text"], "");
                                // The audio contains 400 ms of PCM. The second reported
                                // word begins 300 ms into that PCM.
                                assert!(
                                    release_time.unwrap().elapsed() >= Duration::from_millis(180)
                                );
                                break;
                            }
                        }
                    }
                }
                _ => {}
            }
        }
        ws.close(None).await.unwrap();
        let _ = finished.send(());
    };
    timeout(Duration::from_secs(8), async {
        tokio::join!(provider, session, client);
    })
    .await
    .unwrap();
}

/// Decode a wire message that carries a single frame.
fn decode(serializer: &mut UpstreamProtobufFrameSerializer, bytes: &[u8]) -> Option<FrameEnum> {
    serializer
        .deserialize(WireData::Binary(bytes))
        .ok()?
        .frames
        .pop()
}
