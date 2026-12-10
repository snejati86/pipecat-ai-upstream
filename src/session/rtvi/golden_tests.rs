// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! Wire fixtures for every RTVI message a session accepts or emits. Messages
//! are compared as JSON values, so key order is not significant.

use std::f64::consts::PI;
use std::time::Duration;

use serde_json::{json, Value};

use super::*;
use crate::frames::{
    AggregatedTextFrame, AggregatedTextProgressFrame, BotStartedSpeakingFrame,
    BotStoppedSpeakingFrame, ErrorFrame, FatalErrorFrame, FileSource, FunctionCallCancelFrame,
    FunctionCallFromLLM, FunctionCallInProgressFrame, FunctionCallResultProperties,
    FunctionCallsStartedFrame, InputAudioRawFrame, InterimTranscriptionFrame,
    LLMFullResponseEndFrame, LLMFullResponseStartFrame, LLMMarkerResponseFrame, LLMTextFrame,
    MetricsFrame, RtviFlowNode, RtviFlowNodeEnteredFrame, TTSAudioRawFrame, TTSStartedFrame,
    TTSStoppedFrame, TranscriptionFrame, UserBackchannelFrame, UserMuteStartedFrame,
    UserMuteStoppedFrame, UserStartedSpeakingFrame, UserStoppedSpeakingFrame,
};
use crate::metrics::{
    LLMTokenUsage, LLMUsageMetricsData, MetricRecord, ProcessingMetricsData, TTFBMetricsData,
    TTSUsageMetricsData, TextAggregationMetricsData,
};
use crate::pipeline::PriorityReceiver;

const PNG: &str =
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGP4z8AAAAMBAQDJ/pLvAAAAAElFTkSuQmCC";

/// One RTVI session attached to an empty pipeline, so everything the session
/// queues arrives at the transport end unchanged.
struct Session {
    pipeline: ChannelPipeline,
    output: PriorityReceiver,
    rtvi: Rtvi,
}

/// The session's reaction to one client frame.
#[derive(Debug, PartialEq)]
struct Reaction {
    /// The frame handed back to the driver for the pipeline, if any.
    forwarded: Option<Value>,
    /// Frames the session queued itself, in transport order.
    queued: Vec<Value>,
}

impl Session {
    fn new(options: impl Into<RtviSessionOptions>) -> Self {
        Self::with_interruptions(false, options)
    }

    fn with_interruptions(allow: bool, options: impl Into<RtviSessionOptions>) -> Self {
        let mut pipeline = ChannelPipeline::new(vec![]);
        let output = pipeline.take_output().unwrap();
        Self {
            pipeline,
            output,
            rtvi: Rtvi::new(allow, options),
        }
    }

    /// A session whose client completed the handshake at `version`.
    async fn ready(version: &str, options: impl Into<RtviSessionOptions>) -> Self {
        let mut session = Self::new(options);
        session
            .client("client-ready", "ready", json!({"version": version}))
            .await;
        session
    }

    async fn client(&mut self, kind: &str, id: &str, data: Value) -> Reaction {
        self.envelope(json!({"label": "rtvi-ai", "type": kind, "id": id, "data": data}))
            .await
    }

    async fn envelope(&mut self, message: Value) -> Reaction {
        self.frame(InputTransportMessageFrame::new(message).into())
            .await
    }

    async fn frame(&mut self, frame: FrameEnum) -> Reaction {
        let forwarded = self.rtvi.receive(&self.pipeline, frame).await;
        self.pipeline
            .flush_pipeline(Duration::from_secs(5))
            .await
            .unwrap();
        let mut queued = vec![];
        while let Some(directed) = self.output.try_recv() {
            // The driver shows each transport-bound frame to the session.
            self.events(&directed.frame);
            queued.push(describe(&directed.frame));
        }
        Reaction {
            forwarded: forwarded.as_ref().map(describe),
            queued,
        }
    }

    /// The messages the session emits when `frame` reaches the transport.
    fn events(&self, frame: &FrameEnum) -> Vec<Value> {
        self.rtvi
            .output_events(frame)
            .iter()
            .map(ServerMessage::to_value)
            .collect()
    }

    async fn close(self) {
        self.pipeline.shutdown().await;
    }
}

fn sent(messages: &[Value]) -> Reaction {
    Reaction {
        forwarded: None,
        queued: messages.iter().map(|m| json!({"send": m})).collect(),
    }
}

fn forwarded(frame: Value) -> Reaction {
    Reaction {
        forwarded: Some(frame),
        queued: vec![],
    }
}

fn error_response(id: &str, error: &str) -> Value {
    json!({"label": "rtvi-ai", "type": "error-response", "id": id, "data": {"error": error}})
}

fn bot_ready(id: &str, version: &str, capabilities: Value) -> Value {
    json!({
        "label": "rtvi-ai", "type": "bot-ready", "id": id,
        "data": {
            "version": version,
            "capabilities": capabilities,
            "about": {"library": "pipecat-rust", "library_version": env!("CARGO_PKG_VERSION")},
        }
    })
}

fn describe(frame: &FrameEnum) -> Value {
    let request = || frame.metadata().get(RTVI_FILE_REQUEST_ID).cloned();
    match frame {
        FrameEnum::OutputTransportMessageUrgent(f) => {
            let mut message = f.message.clone();
            // Chat echoes carry the wall-clock time of the request.
            if message["data"]["input_type"] == "chat" {
                assert!(message["data"]["timestamp"].is_string());
                message["data"]["timestamp"] = "<now>".into();
            }
            json!({"send": message})
        }
        FrameEnum::InputTransportMessage(f) => json!({"envelope": f.message}),
        FrameEnum::InputDTMF(f) => json!({"dtmf": f.button.to_string()}),
        FrameEnum::InputAudioRaw(f) => json!({
            "audio": f.audio.audio, "rate": f.audio.sample_rate, "channels": f.audio.num_channels
        }),
        FrameEnum::LLMMessagesAppend(f) => json!({"append": f.messages, "run_llm": f.run_llm}),
        FrameEnum::LLMConfigureOutput(f) => json!({"skip_tts": f.skip_tts}),
        FrameEnum::Interruption(_) => json!("interruption"),
        FrameEnum::End(_) => json!("end"),
        FrameEnum::FunctionCallResult(f) => json!({
            "function": f.function_name, "call": f.tool_call_id,
            "arguments": f.arguments, "result": f.result,
        }),
        FrameEnum::UserImageRaw(f) => json!({
            "image": f.image.image.len(), "format": f.image.format, "size": f.image.size,
            "text": f.text, "run_llm": f.run_llm, "append": f.append_to_context,
            "request": request(),
        }),
        FrameEnum::UserFileRaw(f) => json!({
            "file": match &f.source {
                FileSource::Url(url) => json!({"url": url}),
                FileSource::Bytes(bytes) => json!({"bytes": bytes}),
            },
            "format": f.format, "name": f.filename, "text": f.text, "options": f.custom_options,
            "run_llm": f.run_llm, "append": f.append_to_context, "request": request(),
        }),
        FrameEnum::RtviUiEvent(f) => {
            json!({"ui_event": f.event, "payload": f.payload, "msg_id": f.msg_id})
        }
        FrameEnum::RtviUiSnapshot(f) => json!({"ui_snapshot": f.tree, "msg_id": f.msg_id}),
        FrameEnum::RtviUiCancelJobGroup(f) => {
            json!({"ui_cancel": f.job_id, "reason": f.reason, "msg_id": f.msg_id})
        }
        other => json!({"unexpected": other.name()}),
    }
}

fn event(kind: &str, data: Value) -> Value {
    json!({"label": "rtvi-ai", "type": kind, "data": data})
}

fn bare(kind: &str) -> Value {
    json!({"label": "rtvi-ai", "type": kind})
}

fn tone(rate: u32, samples: usize) -> Vec<u8> {
    (0..samples)
        .flat_map(|i| {
            ((8192.0 * (2.0 * PI * 440.0 * i as f64 / f64::from(rate)).sin()).round() as i16)
                .to_le_bytes()
        })
        .collect()
}

fn levels() -> RtviSessionOptions {
    RtviSessionOptions::from(RtviOptions::default()).with_audio_levels(RtviAudioLevelOptions {
        user: true,
        bot: true,
        period: Duration::ZERO,
    })
}

#[tokio::test]
async fn frames_without_the_rtvi_label_and_malformed_envelopes() {
    let mut session = Session::new(RtviOptions::default());
    let foreign = json!({"label": "other", "type": "client-ready", "id": "1"});
    assert_eq!(
        session.envelope(foreign.clone()).await,
        forwarded(json!({"envelope": foreign}))
    );
    assert_eq!(
        session.envelope(json!({"type": "client-ready"})).await,
        forwarded(json!({"envelope": {"type": "client-ready"}}))
    );
    for (envelope, reason) in [
        (
            json!({"label": "rtvi-ai", "type": "client-ready"}),
            "missing field `id`",
        ),
        (
            json!({"label": "rtvi-ai", "id": "1"}),
            "missing field `type`",
        ),
        (
            json!({"label": "rtvi-ai", "type": "client-ready", "id": 7}),
            "invalid type: integer `7`, expected a borrowed string",
        ),
        (
            json!({"label": "rtvi-ai", "type": 7, "id": "1"}),
            "invalid type: integer `7`, expected a borrowed string",
        ),
    ] {
        assert_eq!(
            session.envelope(envelope).await,
            sent(&[event(
                "error",
                json!({"error": format!("Invalid RTVI transport message: {reason}"), "fatal": false})
            )])
        );
    }
    session.close().await;
}

#[tokio::test]
async fn client_ready_negotiates_the_reply_version_and_reports_capabilities() {
    let mut session = Session::new(RtviOptions::default());
    for (advertised, replied) in [
        ("1.0.0", "1.0.0"),
        ("1.7.3", "1.7.3"),
        ("2.0.0", "2.4.0"),
        ("2.1.9", "2.4.0"),
        ("2.2.0", "2.4.0"),
        ("2.3.1", "2.4.0"),
        ("2.4.0", "2.4.0"),
        ("2.9.0", "2.4.0"),
    ] {
        assert_eq!(
            session
                .client(
                    "client-ready",
                    "r",
                    json!({"version": advertised, "about": {}})
                )
                .await,
            sent(&[bot_ready("r", replied, json!({"audio_in": true}))]),
            "{advertised}"
        );
    }
    for data in [
        json!({"version": "3.0.0"}),
        json!({"version": "0.3.0"}),
        json!({"version": "2.4"}),
        json!({"version": "2.4.0.1"}),
        json!({"version": "two"}),
        json!({"version": ""}),
        json!({"version": 2}),
        json!({}),
        json!("2.4.0"),
        json!(["2.4.0"]),
        Value::Null,
    ] {
        assert_eq!(
            session.client("client-ready", "r", data.clone()).await,
            sent(&[
                error_response("r", "Missing or incompatible RTVI protocol version"),
                bot_ready("r", "2.4.0", json!({"audio_in": true})),
            ]),
            "{data}"
        );
    }
    assert_eq!(
        session
            .envelope(json!({"label": "rtvi-ai", "type": "client-ready", "id": "r"}))
            .await,
        sent(&[
            error_response("r", "Missing or incompatible RTVI protocol version"),
            bot_ready("r", "2.4.0", json!({"audio_in": true})),
        ])
    );
    session.close().await;

    let mut session = Session::new(RtviOptions {
        capabilities: BotCapabilities {
            audio_in: Some(false),
            audio_out: Some(true),
            video_in: Some(true),
            video_out: Some(false),
            screen_in: Some(true),
            metrics: Some(false),
        },
        ..RtviOptions::default()
    });
    assert_eq!(
        session
            .client("client-ready", "caps", json!({"version": "2.4.0"}))
            .await,
        sent(&[bot_ready(
            "caps",
            "2.4.0",
            json!({
                "audio_in": false, "audio_out": true, "video_in": true,
                "video_out": false, "screen_in": true, "metrics": false,
            })
        )])
    );
    session.close().await;
}

#[tokio::test]
async fn disconnect_and_unsupported_types() {
    let mut session = Session::new(RtviOptions::default());
    for data in [json!({}), Value::Null, json!("anything")] {
        assert_eq!(
            session.client("disconnect-bot", "bye", data).await,
            forwarded(json!("end"))
        );
    }
    for kind in ["describe-config", "bot-ready", "", "Client-Ready"] {
        assert_eq!(
            session.client(kind, "u", json!({})).await,
            sent(&[error_response("u", &format!("Unsupported type {kind}"))])
        );
    }
    session.close().await;
}

#[tokio::test]
async fn send_text_appends_context_and_echoes_chat_once_ready() {
    let mut session = Session::new(RtviOptions::default());
    let append = |text: &str, run: bool| json!({"append": [{"role": "user", "content": text}], "run_llm": run});
    // Before the handshake the text is queued without the chat echo.
    assert_eq!(
        session
            .client("send-text", "t0", json!({"content": "early"}))
            .await,
        Reaction {
            forwarded: None,
            queued: vec![append("early", true)]
        }
    );
    session
        .client("client-ready", "ready", json!({"version": "2.4.0"}))
        .await;
    let echo = |id: &str, text: &str| {
        json!({"send": event("user-input", json!({
            "text": text, "input_type": "chat", "timestamp": "<now>", "final": true, "msg_id": id
        }))})
    };
    assert_eq!(
        session
            .client("send-text", "t1", json!({"content": "hello"}))
            .await,
        Reaction {
            forwarded: None,
            queued: vec![echo("t1", "hello"), append("hello", true)]
        }
    );
    assert_eq!(
        session
            .client(
                "send-text",
                "t2",
                json!({"content": "quiet", "options": {"run_immediately": false, "audio_response": false}})
            )
            .await,
        Reaction {
            forwarded: None,
            queued: vec![
                echo("t2", "quiet"),
                json!({"skip_tts": true}),
                append("quiet", false),
                json!({"skip_tts": false}),
            ]
        }
    );
    assert_eq!(
        session
            .client(
                "send-text",
                "t3",
                json!({"content": "defaults", "options": {}})
            )
            .await,
        Reaction {
            forwarded: None,
            queued: vec![echo("t3", "defaults"), append("defaults", true)]
        }
    );
    for (data, error) in [
        (json!({}), "missing field `content`"),
        (
            json!({"content": 5}),
            "invalid type: integer `5`, expected a string",
        ),
        (
            json!({"content": "x", "options": {"run_immediately": "yes"}}),
            "invalid type: string \"yes\", expected a boolean",
        ),
        (Value::Null, "invalid type: null, expected struct SendText"),
    ] {
        assert_eq!(
            session.client("send-text", "bad", data).await,
            sent(&[error_response("bad", error)])
        );
    }
    session.close().await;

    let mut session = Session::with_interruptions(true, RtviOptions::default());
    assert_eq!(
        session
            .client("send-text", "t4", json!({"content": "now"}))
            .await,
        Reaction {
            forwarded: None,
            queued: vec![json!("interruption"), append("now", true)]
        }
    );
    assert_eq!(
        session
            .client(
                "send-text",
                "t5",
                json!({"content": "later", "options": {"run_immediately": false}})
            )
            .await,
        Reaction {
            forwarded: None,
            queued: vec![append("later", false)]
        }
    );
    session.close().await;
}

#[tokio::test]
async fn send_file_builds_typed_attachments_or_reports_the_fault() {
    let mut session = Session::new(RtviOptions::default());
    let image = json!({
        "content": "look",
        "file": {"format": "image/png", "source": {"type": "bytes", "bytes": PNG, "width": 1, "height": 1}},
        "options": {"run_immediately": false},
    });
    assert_eq!(
        session.client("send-file", "img", image).await,
        Reaction {
            forwarded: None,
            queued: vec![json!({
                "image": 69, "format": "image/png", "size": [1, 1], "text": "look",
                "run_llm": false, "append": true, "request": "img",
            })]
        }
    );
    let prefixed = json!({
        "content": "",
        "file": {"format": "image/png", "source": {"type": "bytes", "bytes": format!("data:image/png;base64,{PNG}")}},
    });
    assert_eq!(
        session.client("send-file", "img2", prefixed).await,
        Reaction {
            forwarded: None,
            queued: vec![json!({
                "image": 69, "format": "image/png", "size": [0, 0], "text": "",
                "run_llm": true, "append": true, "request": "img2",
            })]
        }
    );
    let document = json!({
        "content": "read",
        "file": {"name": "a.txt", "format": "text/plain", "source": {"type": "bytes", "bytes": "aGk="}},
        "options": {"run_immediately": false, "audio_response": false, "custom_options": {"citations": true}},
    });
    assert_eq!(
        session.client("send-file", "doc", document).await,
        Reaction {
            forwarded: None,
            // The attachment is a system frame and overtakes the output settings.
            queued: vec![
                json!({
                    "file": {"bytes": "data:text/plain;base64,aGk="}, "format": "text/plain",
                    "name": "a.txt", "text": "read", "options": {"citations": true},
                    "run_llm": false, "append": true, "request": "doc",
                }),
                json!({"skip_tts": true}),
                json!({"skip_tts": false}),
            ]
        }
    );
    let link = json!({
        "content": "",
        "file": {"format": "application/pdf", "source": {"type": "url", "url": "https://example.test/a.pdf"}},
    });
    assert_eq!(
        session.client("send-file", "url", link).await,
        Reaction {
            forwarded: None,
            queued: vec![json!({
                "file": {"url": "https://example.test/a.pdf"}, "format": "application/pdf",
                "name": null, "text": "", "options": null,
                "run_llm": true, "append": true, "request": "url",
            })]
        }
    );

    let file = |format: &str, source: Value| json!({"content": "", "file": {"format": format, "source": source}});
    for (data, error) in [
        (json!({}), "missing field `content`"),
        (json!({"content": ""}), "missing field `file`"),
        (Value::Null, "invalid type: null, expected struct SendFile"),
        (
            file("image/png", json!({"type": "bytes", "bytes": 5})),
            "invalid type: integer `5`, expected a string",
        ),
        (
            file("image/png", json!({"type": "url", "url": 5})),
            "invalid type: integer `5`, expected a string",
        ),
        (
            file("image/png", json!({"bytes": PNG})),
            "missing field `type`",
        ),
        (
            file("image/png", json!({"type": "reference", "url": "unused"})),
            "unknown variant `reference`, expected `bytes` or `url`",
        ),
        (
            file("png", json!({"type": "bytes", "bytes": PNG})),
            "Invalid file MIME type",
        ),
        (
            file(
                "image/",
                json!({"type": "url", "url": "https://example.test"}),
            ),
            "Invalid file MIME type",
        ),
        (
            file("image/png", json!({"type": "bytes", "bytes": "!!"})),
            "Invalid base64 file data",
        ),
        (
            file(
                "image/png",
                json!({"type": "bytes", "bytes": "data:image/jpeg;base64,aGk="}),
            ),
            "Data URL does not match the file MIME type or base64 encoding",
        ),
        (
            file(
                "image/png",
                json!({"type": "bytes", "bytes": "data:image/png,aGk="}),
            ),
            "Invalid base64 data URL",
        ),
        (
            file("application/pdf", json!({"type": "url", "url": "  "})),
            "Missing file URL",
        ),
    ] {
        assert_eq!(
            session.client("send-file", "bad", data).await,
            sent(&[error_response("bad", error)])
        );
    }
    session.close().await;

    let mut session = Session::new(RtviOptions::default().with_raw_file_envelopes());
    let raw = json!({"label": "rtvi-ai", "type": "send-file", "id": "raw", "data": {"custom": 1}});
    assert_eq!(
        session.envelope(raw.clone()).await,
        forwarded(json!({"envelope": raw}))
    );
    session.close().await;
}

#[tokio::test]
async fn raw_audio_becomes_input_audio_frames() {
    let mut session = Session::new(RtviOptions::default());
    let audio = |pcm: &[u8], rate: u32, channels: u32| json!({"audio": pcm, "rate": rate, "channels": channels});
    assert_eq!(
        session
            .client(
                "raw-audio",
                "a",
                json!({"sampleRate": 16000, "numChannels": 1, "base64Audio": "AQIDBA=="})
            )
            .await,
        Reaction {
            forwarded: None,
            queued: vec![audio(&[1, 2, 3, 4], 16000, 1)]
        }
    );
    assert_eq!(
        session
            .client(
                "raw-audio-batch",
                "b",
                json!({"sampleRate": 48000, "numChannels": 2, "base64AudioBatch": ["AQIDBA==", "", "BQYHCAkKCww="]})
            )
            .await,
        Reaction {
            forwarded: None,
            queued: vec![
                audio(&[1, 2, 3, 4], 48000, 2),
                audio(&[], 48000, 2),
                audio(&[5, 6, 7, 8, 9, 10, 11, 12], 48000, 2),
            ]
        }
    );
    assert_eq!(
        session
            .client(
                "raw-audio-batch",
                "b",
                json!({"sampleRate": 8000, "numChannels": 1, "base64AudioBatch": []})
            )
            .await,
        Reaction {
            forwarded: None,
            queued: vec![]
        }
    );
    for (kind, data, error) in [
        ("raw-audio", json!({}), "missing field `sampleRate`"),
        (
            "raw-audio-batch",
            Value::Null,
            "invalid type: null, expected struct RawAudio",
        ),
        (
            "raw-audio",
            json!({"sampleRate": 16000, "numChannels": 1, "base64Audio": 5}),
            "invalid type: integer `5`, expected a string",
        ),
        (
            "raw-audio-batch",
            json!({"sampleRate": 16000, "numChannels": 1, "base64AudioBatch": "AQI="}),
            "invalid type: string \"AQI=\", expected a sequence",
        ),
        (
            "raw-audio",
            json!({"sampleRate": 16000}),
            "missing field `numChannels`",
        ),
        (
            "raw-audio",
            json!({"sampleRate": 16000, "numChannels": 0, "base64Audio": ""}),
            "invalid channel count",
        ),
        (
            "raw-audio",
            json!({"sampleRate": 16000, "numChannels": 2147483648u32, "base64Audio": ""}),
            "invalid channel count",
        ),
        (
            "raw-audio",
            json!({"sampleRate": 0, "numChannels": 1, "base64Audio": ""}),
            "invalid sample rate",
        ),
        (
            "raw-audio",
            json!({"sampleRate": 16000, "numChannels": 1}),
            "missing base64Audio",
        ),
        (
            "raw-audio",
            json!({"sampleRate": 16000, "numChannels": 1, "base64AudioBatch": ["AQI="]}),
            "missing base64Audio",
        ),
        (
            "raw-audio-batch",
            json!({"sampleRate": 16000, "numChannels": 1, "base64Audio": "AQI="}),
            "missing base64AudioBatch",
        ),
        (
            "raw-audio",
            json!({"sampleRate": 16000, "numChannels": 1, "base64Audio": "!"}),
            "invalid Base64 audio",
        ),
        (
            "raw-audio",
            json!({"sampleRate": 16000, "numChannels": 1, "base64Audio": "AQID"}),
            "audio must be sample-aligned PCM16",
        ),
        (
            "raw-audio",
            json!({"sampleRate": 16000, "numChannels": 2, "base64Audio": "AQI="}),
            "audio must be sample-aligned PCM16",
        ),
        (
            "raw-audio-batch",
            json!({"sampleRate": 16000, "numChannels": 1, "base64AudioBatch": ["AQI=", "AQID"]}),
            "audio must be sample-aligned PCM16",
        ),
        (
            "raw-audio",
            json!({"sampleRate": -1, "numChannels": 1, "base64Audio": ""}),
            "invalid value: integer `-1`, expected u32",
        ),
    ] {
        assert_eq!(
            session.client(kind, "bad", data.clone()).await,
            sent(&[error_response("bad", error)]),
            "{data}"
        );
    }
    session.close().await;
}

#[tokio::test]
async fn dtmf_and_function_call_results() {
    let mut session = Session::new(RtviOptions::default());
    let buttons = ["0", "1", "2", "3", "4", "5", "6", "7", "8", "9", "#", "*"];
    assert_eq!(
        session
            .client("dtmf", "d", json!({"buttons": buttons}))
            .await,
        Reaction {
            forwarded: None,
            queued: buttons.iter().map(|b| json!({"dtmf": b})).collect()
        }
    );
    for (data, error) in [
        (json!({}), "dtmf requires a nonempty list of buttons"),
        (
            json!({"buttons": []}),
            "dtmf requires a nonempty list of buttons",
        ),
        (
            json!({"buttons": "1"}),
            "dtmf requires a nonempty list of buttons",
        ),
        (Value::Null, "dtmf requires a nonempty list of buttons"),
        (json!([["1"]]), "dtmf requires a nonempty list of buttons"),
        (json!({"buttons": ["1", "A"]}), "invalid dtmf button"),
        (json!({"buttons": [1]}), "invalid dtmf button"),
        (json!({"buttons": ["12"]}), "invalid dtmf button"),
    ] {
        assert_eq!(
            session.client("dtmf", "bad", data.clone()).await,
            sent(&[error_response("bad", error)]),
            "{data}"
        );
    }

    for result in [json!({"ok": true}), json!("done")] {
        let data = json!({
            "function_name": "lookup", "tool_call_id": "call-1",
            "arguments": {"q": "x"}, "result": result,
        });
        assert_eq!(
            session.client("llm-function-call-result", "f", data).await,
            forwarded(json!({
                "function": "lookup", "call": "call-1", "arguments": {"q": "x"}, "result": result,
            }))
        );
    }
    for data in [
        json!({}),
        Value::Null,
        json!(["lookup", "c", {}, "x"]),
        json!({"function_name": "lookup", "tool_call_id": "c", "arguments": {}}),
        json!({"function_name": "lookup", "tool_call_id": "c", "arguments": {}, "result": 5}),
        json!({"function_name": "lookup", "tool_call_id": "c", "arguments": {}, "result": null}),
        json!({"function_name": "lookup", "tool_call_id": "c", "arguments": [], "result": "x"}),
        json!({"function_name": "lookup", "tool_call_id": "c", "arguments": "{}", "result": "x"}),
        json!({"function_name": 1, "tool_call_id": "c", "arguments": {}, "result": "x"}),
        json!({"function_name": "lookup", "tool_call_id": 2, "arguments": {}, "result": "x"}),
    ] {
        assert_eq!(
            session
                .client("llm-function-call-result", "bad", data.clone())
                .await,
            sent(&[error_response("bad", "Invalid function call result")]),
            "{data}"
        );
    }
    session.close().await;
}

#[tokio::test]
async fn client_messages_and_ui_envelopes() {
    let mut session = Session::new(RtviOptions::default());
    let custom = json!({
        "label": "rtvi-ai", "type": "client-message", "id": "c1",
        "data": {"t": "get-weather", "d": {"city": "Oslo"}},
    });
    assert_eq!(
        session.envelope(custom.clone()).await,
        forwarded(json!({"envelope": custom}))
    );
    for data in [
        json!({}),
        json!({"t": 5}),
        json!({"d": {}}),
        json!(["get-weather"]),
        Value::Null,
    ] {
        assert_eq!(
            session.client("client-message", "bad", data).await,
            sent(&[error_response("bad", "Missing client-message type")])
        );
    }

    assert_eq!(
        session
            .client(
                "ui-event",
                "e",
                json!({"event": "click", "payload": {"x": 1}})
            )
            .await,
        forwarded(json!({"ui_event": "click", "payload": {"x": 1}, "msg_id": "e"}))
    );
    assert_eq!(
        session
            .client("ui-event", "e", json!({"event": "open"}))
            .await,
        forwarded(json!({"ui_event": "open", "payload": null, "msg_id": "e"}))
    );
    let tree = json!({
        "root": {"ref": "e1", "role": "document", "children": [{"ref": "e2", "role": "button", "name": "Go"}]},
        "captured_at": 1700000000000i64,
    });
    assert_eq!(
        session
            .client("ui-snapshot", "s", json!({"tree": tree}))
            .await,
        forwarded(json!({"ui_snapshot": tree, "msg_id": "s"}))
    );
    assert_eq!(
        session
            .client(
                "ui-cancel-job-group",
                "x",
                json!({"job_id": "j1", "reason": "user"})
            )
            .await,
        forwarded(json!({"ui_cancel": "j1", "reason": "user", "msg_id": "x"}))
    );
    assert_eq!(
        session
            .client("ui-cancel-job-group", "x", json!({"job_id": "j1"}))
            .await,
        forwarded(json!({"ui_cancel": "j1", "reason": null, "msg_id": "x"}))
    );
    for (kind, data, error) in [
        ("ui-event", json!({}), "missing field `event`"),
        (
            "ui-event",
            Value::Null,
            "invalid type: null, expected struct EventData",
        ),
        ("ui-snapshot", json!({}), "missing field `tree`"),
        (
            "ui-snapshot",
            Value::Null,
            "invalid type: null, expected struct SnapshotData",
        ),
        (
            "ui-cancel-job-group",
            Value::Null,
            "invalid type: null, expected struct CancelData",
        ),
        (
            "ui-snapshot",
            json!({"tree": {"root": {"ref": "e1"}}}),
            "missing field `role`",
        ),
        ("ui-cancel-job-group", json!({}), "missing field `job_id`"),
    ] {
        assert_eq!(
            session.client(kind, "bad", data).await,
            sent(&[error_response("bad", error)])
        );
    }
    session.close().await;

    let mut session = Session::new(RtviOptions::default().with_raw_ui_envelopes());
    for kind in ["ui-event", "ui-snapshot", "ui-cancel-job-group"] {
        let raw = json!({"label": "rtvi-ai", "type": kind, "id": "raw", "data": {"anything": 1}});
        assert_eq!(
            session.envelope(raw.clone()).await,
            forwarded(json!({"envelope": raw}))
        );
    }
    session.close().await;
}

#[tokio::test]
async fn nothing_but_errors_is_emitted_before_the_handshake() {
    let session = Session::new(RtviOptions::default());
    for frame in [
        LLMFullResponseStartFrame::new().into(),
        UserStartedSpeakingFrame::new().into(),
        BotStartedSpeakingFrame::new().into(),
        LLMTextFrame::new("hi".into()).into(),
        TranscriptionFrame::new("hi", "u", "t").into(),
        MetricsFrame::from_records(vec![]).into(),
    ] {
        assert_eq!(session.events(&frame), Vec::<Value>::new());
    }
    assert_eq!(
        session.events(&ErrorFrame::new("boom", false).into()),
        [event("error", json!({"error": "boom", "fatal": false}))]
    );
    assert_eq!(
        session.events(&ErrorFrame::new("down", true).into()),
        [event("error", json!({"error": "down", "fatal": true}))]
    );
    assert_eq!(
        session.events(&FatalErrorFrame::new("dead".into()).into()),
        [event("error", json!({"error": "dead", "fatal": true}))]
    );
    session.close().await;
}

#[tokio::test]
async fn lifecycle_events_have_no_payload() {
    let session = Session::ready("2.4.0", RtviOptions::default()).await;
    let cases: [(FrameEnum, &str); 9] = [
        (LLMFullResponseStartFrame::new().into(), "bot-llm-started"),
        (LLMFullResponseEndFrame::new().into(), "bot-llm-stopped"),
        (TTSStartedFrame::new(None).into(), "bot-tts-started"),
        (TTSStoppedFrame::new(None).into(), "bot-tts-stopped"),
        (
            UserStartedSpeakingFrame::new().into(),
            "user-started-speaking",
        ),
        (
            UserStoppedSpeakingFrame::new().into(),
            "user-stopped-speaking",
        ),
        (UserMuteStartedFrame::new().into(), "user-mute-started"),
        (UserMuteStoppedFrame::new().into(), "user-mute-stopped"),
        (InterruptionFrame::new().into(), "bot-interrupted"),
    ];
    for (frame, kind) in cases {
        assert_eq!(session.events(&frame), [bare(kind)]);
    }
    // Speaking transitions are reported once per change.
    let started: FrameEnum = BotStartedSpeakingFrame::new().into();
    let stopped: FrameEnum = BotStoppedSpeakingFrame::new().into();
    assert_eq!(session.events(&stopped), Vec::<Value>::new());
    assert_eq!(session.events(&started), [bare("bot-started-speaking")]);
    assert_eq!(session.events(&started), Vec::<Value>::new());
    assert_eq!(session.events(&stopped), [bare("bot-stopped-speaking")]);
    session.close().await;
}

#[tokio::test]
async fn text_and_transcript_events() {
    let options = RtviOptions {
        stt_raw_text: true,
        llm_raw_text: true,
        bot_llm_marker: true,
        ..RtviOptions::default()
    };
    let text: FrameEnum = LLMTextFrame::new("Hi".into()).into();
    let transcript: FrameEnum = TranscriptionFrame::new("hello", "alice", "t1").into();
    let interim: FrameEnum = InterimTranscriptionFrame::new("hel", "alice", "t0").into();
    let spoken = |text: &str, ts: &str, done: bool| json!({"text": text, "user_id": "alice", "timestamp": ts, "final": done});
    let input = |text: &str, ts: &str, done: bool| {
        json!({
            "text": text, "user_id": "alice", "timestamp": ts, "final": done,
            "input_type": "transcription",
        })
    };

    let session = Session::ready("2.2.0", options.clone()).await;
    assert_eq!(
        session.events(&text),
        [
            event("llm-raw-text", json!({"text": "Hi"})),
            event("bot-llm-text", json!({"text": "Hi"})),
        ]
    );
    assert_eq!(
        session.events(&transcript),
        [
            event("user-input", input("hello", "t1", true)),
            event("stt-raw-text", spoken("hello", "t1", true)),
            event("user-transcription", spoken("hello", "t1", true)),
        ]
    );
    assert_eq!(
        session.events(&interim),
        [
            event("user-input", input("hel", "t0", false)),
            event("stt-raw-text", spoken("hel", "t0", false)),
            event("user-transcription", spoken("hel", "t0", false)),
        ]
    );
    assert_eq!(
        session.events(&UserBackchannelFrame::new("mm-hm", "alice", "t2").into()),
        [event(
            "user-input",
            json!({
                "text": "mm-hm", "input_type": "backchannel", "user_id": "alice",
                "timestamp": "t2", "final": true,
            })
        )]
    );
    assert_eq!(
        session.events(
            &LLMMarkerResponseFrame::new(
                "[laugh] ok".into(),
                Some("laugh".into()),
                Some("expression".into()),
                vec!["laugh".into()],
            )
            .into()
        ),
        [event(
            "bot-llm-marker",
            json!({"text": "laugh", "raw": "[laugh] ok", "markers": ["laugh"], "kind": "expression"})
        )]
    );
    assert_eq!(
        session.events(&LLMMarkerResponseFrame::new("plain".into(), None, None, vec![]).into()),
        [event(
            "bot-llm-marker",
            json!({"text": "", "raw": "plain", "markers": []})
        )]
    );
    session.close().await;

    // Raw text needs RTVI 2.2 even when enabled.
    for version in ["1.0.0", "2.1.0"] {
        let session = Session::ready(version, options.clone()).await;
        assert_eq!(
            session.events(&text),
            [event("bot-llm-text", json!({"text": "Hi"}))]
        );
        assert_eq!(
            session.events(&transcript),
            [
                event("user-input", input("hello", "t1", true)),
                event("user-transcription", spoken("hello", "t1", true)),
            ]
        );
        session.close().await;
    }

    // Raw text and markers are opt-in.
    let session = Session::ready("2.4.0", RtviOptions::default()).await;
    assert_eq!(
        session.events(&text),
        [event("bot-llm-text", json!({"text": "Hi"}))]
    );
    assert_eq!(
        session.events(&transcript),
        [
            event("user-input", input("hello", "t1", true)),
            event("user-transcription", spoken("hello", "t1", true)),
        ]
    );
    assert_eq!(
        session.events(&LLMMarkerResponseFrame::new("plain".into(), None, None, vec![]).into()),
        Vec::<Value>::new()
    );
    session.close().await;
}

#[tokio::test]
async fn bot_output_follows_the_negotiated_version() {
    let segment = |kind: &str, spoken: bool| {
        AggregatedTextFrame::new("Hello world".into(), kind.into(), spoken)
    };
    let new_output = |frame: &AggregatedTextFrame| {
        let mut data = json!({
            "text": frame.text, "output_type": frame.text_type, "text_type": frame.text_type,
            "aggregated_by": frame.text_type, "segment_id": frame.id(),
            "spoken_status": "new", "will_be_spoken": frame.will_be_spoken,
        });
        if frame.will_be_spoken {
            data["spoken_progress"] = json!({"accumulated_text": "", "remaining_text": frame.text});
        }
        event("bot-output", data)
    };

    let session = Session::ready("2.4.0", RtviOptions::default()).await;
    for (kind, spoken) in [
        ("sentence", true),
        ("sentence", false),
        ("backchannel", true),
        ("expression_sound", true),
        ("expression_pause", false),
        ("custom", true),
    ] {
        let frame = segment(kind, spoken);
        assert_eq!(
            session.events(&frame.clone().into()),
            [new_output(&frame)],
            "{kind}"
        );
    }
    for kind in ["word", "token"] {
        assert_eq!(
            session.events(&segment(kind, true).into()),
            Vec::<Value>::new()
        );
    }
    assert_eq!(
        session.events(&AggregatedTextFrame::new("  \n".into(), "sentence".into(), true).into()),
        Vec::<Value>::new()
    );

    let sentence = segment("sentence", true);
    let mut partial = AggregatedTextProgressFrame::new(&sentence, "Hello", " world");
    partial.delivery = Some(vec!["warm".into()]);
    assert_eq!(
        session.events(&partial.clone().into()),
        [event(
            "bot-output",
            json!({
                "text": "Hello world", "output_type": "sentence", "segment_id": sentence.id(),
                "will_be_spoken": true, "spoken_status": "in-progress",
                "spoken_progress": {"accumulated_text": "Hello", "remaining_text": " world"},
                "delivery": ["warm"],
            })
        )]
    );
    let complete = AggregatedTextProgressFrame::new(&sentence, "Hello world", "");
    assert_eq!(
        session.events(&complete.clone().into()),
        [event(
            "bot-output",
            json!({
                "text": "Hello world", "output_type": "sentence", "segment_id": sentence.id(),
                "will_be_spoken": true, "spoken_status": "completed",
                "spoken_progress": {"accumulated_text": "Hello world", "remaining_text": ""},
            })
        )]
    );
    session.close().await;

    // Each text type is reported from the protocol version that introduced it.
    for (version, kinds) in [
        ("2.0.0", vec!["sentence", "custom"]),
        ("2.2.0", vec!["sentence", "custom", "backchannel"]),
        (
            "2.3.0",
            vec![
                "sentence",
                "custom",
                "backchannel",
                "expression_sound",
                "expression_pause",
            ],
        ),
    ] {
        let session = Session::ready(version, RtviOptions::default()).await;
        for kind in [
            "sentence",
            "custom",
            "backchannel",
            "expression_sound",
            "expression_pause",
            "word",
            "token",
        ] {
            let frame = segment(kind, true);
            let progress = AggregatedTextProgressFrame::new(&frame, "Hello", " world");
            let reported = kinds.contains(&kind);
            assert_eq!(
                session.events(&frame.clone().into()),
                if reported {
                    vec![new_output(&frame)]
                } else {
                    vec![]
                },
                "{version} {kind}"
            );
            // Progress is not filtered by word granularity.
            let progress_reported = reported || matches!(kind, "word" | "token");
            assert_eq!(
                session.events(&progress.into()).len(),
                usize::from(progress_reported),
                "{version} {kind} progress"
            );
        }
        session.close().await;
    }

    // RTVI 1.x reports every segment with the legacy `spoken` flag and no progress.
    let session = Session::ready("1.2.0", RtviOptions::default()).await;
    for kind in ["sentence", "word", "token", "custom"] {
        let frame = segment(kind, true);
        assert_eq!(
            session.events(&frame.clone().into()),
            [event(
                "bot-output",
                json!({
                    "text": "Hello world", "output_type": kind, "text_type": kind,
                    "aggregated_by": kind, "segment_id": frame.id(), "spoken": false,
                })
            )]
        );
    }
    for kind in ["backchannel", "expression_sound", "expression_pause"] {
        assert_eq!(
            session.events(&segment(kind, true).into()),
            Vec::<Value>::new()
        );
    }
    assert_eq!(session.events(&partial.into()), Vec::<Value>::new());
    assert_eq!(session.events(&complete.into()), Vec::<Value>::new());
    session.close().await;
}

#[tokio::test]
async fn function_call_metrics_and_flow_events() {
    let session = Session::ready("2.4.0", RtviOptions::default()).await;
    let call = || FunctionCallFromLLM {
        function_name: "lookup".into(),
        tool_call_id: "call-1".into(),
        arguments: json!({"q": "x"}),
        context: Value::Null,
    };
    assert_eq!(
        session.events(&FunctionCallsStartedFrame::new(vec![call(), call()]).into()),
        [
            event("llm-function-call-started", json!({})),
            event("llm-function-call-started", json!({})),
        ]
    );
    assert_eq!(
        session.events(&FunctionCallsStartedFrame::new(vec![]).into()),
        Vec::<Value>::new()
    );
    assert_eq!(
        session.events(
            &FunctionCallInProgressFrame::new("lookup".into(), "call-1".into(), json!({})).into()
        ),
        [event(
            "llm-function-call-in-progress",
            json!({"tool_call_id": "call-1"})
        )]
    );
    assert_eq!(
        session.events(&FunctionCallCancelFrame::new("lookup".into(), "call-1".into()).into()),
        [event(
            "llm-function-call-stopped",
            json!({"tool_call_id": "call-1", "cancelled": true})
        )]
    );
    let mut result =
        FunctionCallResultFrame::new("lookup".into(), "call-1".into(), json!({}), json!("ok"));
    let stopped = [event(
        "llm-function-call-stopped",
        json!({"tool_call_id": "call-1", "cancelled": false}),
    )];
    assert_eq!(session.events(&result.clone().into()), stopped);
    result.properties = Some(FunctionCallResultProperties {
        run_llm: None,
        is_final: true,
    });
    assert_eq!(session.events(&result.clone().into()), stopped);
    result.properties = Some(FunctionCallResultProperties {
        run_llm: None,
        is_final: false,
    });
    assert_eq!(session.events(&result.into()), Vec::<Value>::new());

    let metrics = MetricsFrame::from_records(vec![
        MetricRecord::Ttfb(TTFBMetricsData {
            processor: "llm".into(),
            model: Some("m".into()),
            value: 0.25,
        }),
        MetricRecord::Ttfb(TTFBMetricsData {
            processor: "tts".into(),
            model: None,
            value: 0.5,
        }),
        MetricRecord::Processing(ProcessingMetricsData {
            processor: "llm".into(),
            model: None,
            value: 1.5,
        }),
        MetricRecord::Processing(ProcessingMetricsData {
            processor: "stt".into(),
            model: None,
            value: f64::NAN,
        }),
        MetricRecord::LlmUsage(LLMUsageMetricsData {
            processor: "llm".into(),
            model: Some("m".into()),
            value: LLMTokenUsage {
                prompt_tokens: 10,
                completion_tokens: 5,
                total_tokens: 15,
                cache_read_input_tokens: 2,
                cache_creation_input_tokens: 1,
                reasoning_tokens: None,
            },
        }),
        MetricRecord::LlmUsage(LLMUsageMetricsData {
            processor: "llm".into(),
            model: None,
            value: LLMTokenUsage {
                reasoning_tokens: Some(3),
                ..LLMTokenUsage::default()
            },
        }),
        MetricRecord::TtsUsage(TTSUsageMetricsData {
            processor: "tts".into(),
            model: Some("voice".into()),
            value: 42,
        }),
        MetricRecord::TextAggregation(TextAggregationMetricsData {
            processor: "tts".into(),
            model: None,
            value: 0.1,
        }),
    ]);
    assert_eq!(
        session.events(&metrics.into()),
        [event(
            "metrics",
            json!({
                "ttfb": [
                    {"processor": "llm", "model": "m", "value": 0.25},
                    {"processor": "tts", "value": 0.5},
                ],
                "processing": [{"processor": "llm", "value": 1.5}, {"processor": "stt"}],
                "tokens": [
                    {
                        "prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15,
                        "cache_read_input_tokens": 2, "cache_creation_input_tokens": 1,
                    },
                    {
                        "prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0,
                        "cache_read_input_tokens": 0, "cache_creation_input_tokens": 0,
                        "reasoning_tokens": 3,
                    },
                ],
                "characters": [{"processor": "tts", "model": "voice", "value": 42}],
            })
        )]
    );
    assert_eq!(
        session.events(&MetricsFrame::from_records(vec![]).into()),
        [event("metrics", json!({}))]
    );

    let flow: FrameEnum = RtviFlowNodeEnteredFrame::new(RtviFlowNode {
        node: "confirm".into(),
        previous_node: Some("welcome".into()),
        function: Some("next".into()),
        metadata: Some(serde_json::Map::from_iter([("step".to_owned(), json!(2))])),
        function_metadata: None,
        parent: None,
    })
    .into();
    assert_eq!(
        session.events(&flow),
        [event(
            "flow-node-entered",
            json!({
                "node": "confirm", "previous_node": "welcome", "function": "next",
                "metadata": {"step": 2},
            })
        )]
    );
    session.close().await;

    let session = Session::ready("2.3.0", RtviOptions::default()).await;
    assert_eq!(session.events(&flow), Vec::<Value>::new());
    session.close().await;
}

#[tokio::test]
async fn audio_levels_are_reported_for_enabled_sources() {
    let level = |kind: &str, messages: Vec<Value>| {
        let [message] = messages.try_into().unwrap();
        assert_eq!(message["label"], "rtvi-ai");
        assert_eq!(message["type"], kind);
        assert_eq!(message.as_object().unwrap().len(), 3);
        assert_eq!(message["data"].as_object().unwrap().len(), 1);
        message["data"]["value"].as_f64().unwrap()
    };
    let mut session = Session::ready("2.4.0", levels()).await;
    let bot: FrameEnum = TTSAudioRawFrame::new(tone(8_000, 3_200), 8_000, 1).into();
    assert!((level("bot-audio-level", session.events(&bot)) - 0.9445).abs() < 1e-8);

    let user = InputAudioRawFrame::new(tone(8_000, 3_200), 8_000, 1);
    let reaction = session.frame(user.clone().into()).await;
    assert_eq!(
        reaction.forwarded,
        Some(json!({"audio": user.audio.audio, "rate": 8_000, "channels": 1}))
    );
    let messages = reaction
        .queued
        .into_iter()
        .map(|mut frame| frame["send"].take())
        .collect();
    assert!((level("user-audio-level", messages) - 0.9445).abs() < 1e-8);

    // Audio carried by raw-audio envelopes is measured as well.
    let silence = crate::utils::helpers::encode_base64(&[0; 6_400]);
    let mut reaction = session
        .client(
            "raw-audio",
            "a",
            json!({"sampleRate": 8_000, "numChannels": 1, "base64Audio": silence}),
        )
        .await;
    assert_eq!(reaction.queued.len(), 2);
    assert_eq!(
        reaction.queued[0]["send"].take(),
        event("user-audio-level", json!({"value": 0.0}))
    );
    session.close().await;

    let mut session = Session::ready("2.4.0", RtviOptions::default()).await;
    assert_eq!(session.events(&bot), Vec::<Value>::new());
    assert_eq!(session.frame(user.into()).await.queued, Vec::<Value>::new());
    session.close().await;
}

#[test]
fn application_message_builders() {
    let request = json!({
        "label": "rtvi-ai", "type": "client-message", "id": "c1",
        "data": {"t": "get-weather", "d": {"city": "Oslo"}},
    });
    let message = RtviClientMessage::from_message(&request).unwrap();
    assert_eq!(
        message,
        RtviClientMessage {
            id: "c1",
            kind: "get-weather",
            data: Some(&json!({"city": "Oslo"})),
        }
    );
    assert_eq!(
        message.respond(json!({"temp": 3})).message,
        json!({
            "label": "rtvi-ai", "type": "server-response", "id": "c1",
            "data": {"t": "get-weather", "d": {"temp": 3}},
        })
    );
    let bare_request =
        json!({"label": "rtvi-ai", "type": "client-message", "id": "c2", "data": {"t": "ping"}});
    assert_eq!(
        RtviClientMessage::from_message(&bare_request),
        Some(RtviClientMessage {
            id: "c2",
            kind: "ping",
            data: None
        })
    );
    for other in [
        json!({"label": "other", "type": "client-message", "id": "c", "data": {"t": "x"}}),
        json!({"label": "rtvi-ai", "type": "send-text", "id": "c", "data": {"t": "x"}}),
        json!({"label": "rtvi-ai", "type": "client-message", "data": {"t": "x"}}),
        json!({"label": "rtvi-ai", "type": "client-message", "id": 4, "data": {"t": "x"}}),
        json!({"label": "rtvi-ai", "type": "client-message", "id": "c", "data": {}}),
        json!({"label": "rtvi-ai", "type": "client-message", "id": "c", "data": ["x"]}),
        json!({"label": "rtvi-ai", "type": "client-message", "id": "c"}),
        json!("client-message"),
    ] {
        assert_eq!(RtviClientMessage::from_message(&other), None, "{other}");
    }

    assert_eq!(
        RtviUiCommand {
            command: "navigate".into(),
            payload: Some(json!({"to": "/home"})),
        }
        .into_frame()
        .message,
        event(
            "ui-command",
            json!({"command": "navigate", "payload": {"to": "/home"}})
        )
    );
    assert_eq!(
        RtviUiCommand {
            command: "refresh".into(),
            payload: None,
        }
        .into_frame()
        .message,
        event("ui-command", json!({"command": "refresh"}))
    );

    let completed = |status, response: Option<Value>| RtviUiJobGroup::JobCompleted {
        job_id: "j".into(),
        worker_name: "w".into(),
        status,
        response,
        at: 3,
    };
    for (group, data) in [
        (
            RtviUiJobGroup::GroupStarted {
                job_id: "j".into(),
                workers: Some(vec!["w".into()]),
                label: Some("render".into()),
                cancellable: true,
                at: 1,
            },
            json!({
                "kind": "group_started", "job_id": "j", "workers": ["w"], "label": "render",
                "cancellable": true, "at": 1,
            }),
        ),
        (
            RtviUiJobGroup::GroupStarted {
                job_id: "j".into(),
                workers: None,
                label: None,
                cancellable: false,
                at: 1,
            },
            json!({"kind": "group_started", "job_id": "j", "cancellable": false, "at": 1}),
        ),
        (
            RtviUiJobGroup::JobUpdate {
                job_id: "j".into(),
                worker_name: "w".into(),
                data: Some(json!({"pct": 50})),
                at: 2,
            },
            json!({
                "kind": "job_update", "job_id": "j", "worker_name": "w", "data": {"pct": 50},
                "at": 2,
            }),
        ),
        (
            RtviUiJobGroup::JobUpdate {
                job_id: "j".into(),
                worker_name: "w".into(),
                data: None,
                at: 2,
            },
            json!({"kind": "job_update", "job_id": "j", "worker_name": "w", "at": 2}),
        ),
        (
            completed(RtviUiJobStatus::Completed, Some(json!({"ok": true}))),
            json!({
                "kind": "job_completed", "job_id": "j", "worker_name": "w",
                "status": "completed", "response": {"ok": true}, "at": 3,
            }),
        ),
        (
            completed(RtviUiJobStatus::Cancelled, None),
            json!({
                "kind": "job_completed", "job_id": "j", "worker_name": "w",
                "status": "cancelled", "at": 3,
            }),
        ),
        (
            completed(RtviUiJobStatus::Error, Some(json!({"error": "boom"}))),
            json!({
                "kind": "job_completed", "job_id": "j", "worker_name": "w",
                "status": "error", "response": {"error": "boom"}, "at": 3,
            }),
        ),
        (
            RtviUiJobGroup::GroupCompleted {
                job_id: "j".into(),
                at: 4,
            },
            json!({"kind": "group_completed", "job_id": "j", "at": 4}),
        ),
    ] {
        assert_eq!(group.into_frame().message, event("ui-job-group", data));
    }
}
