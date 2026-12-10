// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! The Pipecat 1.18 worker-bus envelope for addressed text and streaming LLM responses.

use crate::frames::{
    Frame, FrameEnum, LLMFullResponseEndFrame, LLMFullResponseStartFrame, LLMTextFrame, TextFrame,
};
use crate::processors::FrameDirection;
use serde::Deserialize;
use serde_json::{json, Value};
use std::{collections::HashMap, io};

pub(super) const LIMIT: usize = 64 * 1024;
pub(super) const REGISTRY: &str = "pipecat.bus.messages.BusWorkerRegistryMessage";
pub(super) const ENTRY: &str = "pipecat.registry.types.WorkerRegistryEntry";
pub(super) const FRAME: &str = "pipecat.bus.messages.BusFrameMessage";
pub(super) const TEXT: &str = "pipecat.frames.frames.TextFrame";
const LLM_TEXT: &str = "pipecat.frames.frames.LLMTextFrame";
const LLM_START: &str = "pipecat.frames.frames.LLMFullResponseStartFrame";
const LLM_END: &str = "pipecat.frames.frames.LLMFullResponseEndFrame";
pub(super) const DIRECTION: &str = "pipecat.processors.frame_processor.FrameDirection";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Tagged<T> {
    #[serde(rename = "__type__")]
    pub(super) kind: String,
    #[serde(rename = "__data__")]
    pub(super) data: T,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct FrameEnvelope {
    source: String,
    target: String,
    frame: Box<Tagged<FrameData>>,
    direction: Tagged<String>,
    #[serde(rename = "bridge")]
    _bridge: Option<()>,
    #[serde(rename = "id")]
    _id: Option<u64>,
    #[serde(rename = "name")]
    _name: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FrameData {
    #[serde(default, deserialize_with = "present")]
    text: Option<String>,
    skip_tts: Option<bool>,
    #[serde(default, deserialize_with = "present")]
    includes_inter_frame_spaces: Option<bool>,
    #[serde(default, deserialize_with = "present")]
    append_to_context: Option<bool>,
    #[serde(default = "yes")]
    interruptible: bool,
    pts: Option<u64>,
    transport_source: Option<String>,
    transport_destination: Option<String>,
    #[serde(default)]
    metadata: HashMap<String, Value>,
    #[serde(rename = "broadcast_sibling_id")]
    _sibling: Option<u64>,
    #[serde(rename = "id")]
    _id: Option<u64>,
    #[serde(rename = "name")]
    _name: Option<String>,
}

// An omitted text-only field is valid on a boundary. Explicit null is not
// a string/bool and must not make a malformed field look absent.
fn present<'de, D: serde::Deserializer<'de>, T: Deserialize<'de>>(
    de: D,
) -> Result<Option<T>, D::Error> {
    T::deserialize(de).map(Some)
}

fn yes() -> bool {
    true
}

// Python's serializer treats any object containing both keys as a typed value.
pub(super) fn plain_object<'a>(
    fields: impl IntoIterator<Item = (&'a String, &'a Value)>,
    depth: usize,
) -> bool {
    fn plain(value: &Value, depth: usize) -> bool {
        if depth >= 64 {
            return false;
        }
        match value {
            Value::Object(object) => plain_object(object, depth + 1),
            Value::Array(a) => a.iter().all(|v| plain(v, depth + 1)),
            _ => true,
        }
    }
    let mut has_type = false;
    let mut has_data = false;
    fields.into_iter().all(|(key, value)| {
        has_type |= key == "__type__";
        has_data |= key == "__data__";
        !(has_type && has_data) && plain(value, depth)
    })
}

impl FrameEnvelope {
    pub(super) fn into_frame(self) -> Option<(String, String, FrameEnum, FrameDirection)> {
        let Self {
            source,
            target,
            frame,
            direction,
            ..
        } = self;
        if source.is_empty() || target.is_empty() || direction.kind != DIRECTION {
            return None;
        }
        let direction = match direction.data.as_str() {
            "UPSTREAM" => FrameDirection::Upstream,
            "DOWNSTREAM" => FrameDirection::Downstream,
            _ => return None,
        };
        let data = frame.data;
        if !data.interruptible || !plain_object(&data.metadata, 0) {
            return None;
        }
        let boundary = data.text.is_none()
            && data.includes_inter_frame_spaces.is_none()
            && data.append_to_context.is_none();
        let mut frame: FrameEnum = match frame.kind.as_str() {
            TEXT => {
                let mut text = TextFrame::new(data.text?);
                text.skip_tts = data.skip_tts;
                text.includes_inter_frame_spaces =
                    data.includes_inter_frame_spaces.unwrap_or(false);
                text.append_to_context = data.append_to_context.unwrap_or(true);
                text.into()
            }
            LLM_TEXT => {
                let mut text = LLMTextFrame::new(data.text?);
                text.skip_tts = data.skip_tts;
                text.includes_inter_frame_spaces = data.includes_inter_frame_spaces.unwrap_or(true);
                text.append_to_context = data.append_to_context.unwrap_or(true);
                text.into()
            }
            LLM_START if boundary => {
                let mut start = LLMFullResponseStartFrame::new();
                start.skip_tts = data.skip_tts;
                start.into()
            }
            LLM_END if boundary => {
                let mut end = LLMFullResponseEndFrame::new();
                end.skip_tts = data.skip_tts;
                end.into()
            }
            _ => return None,
        };
        frame.set_pts(data.pts);
        frame.set_transport_source(data.transport_source);
        frame.set_transport_destination(data.transport_destination);
        if !data.metadata.is_empty() {
            *frame.metadata_mut() = data.metadata;
        }
        Some((source, target, frame, direction))
    }
}

pub(super) fn decode(raw: &[u8]) -> Option<(String, String, FrameEnum, FrameDirection)> {
    if raw.len() > LIMIT {
        return None;
    }
    let envelope: Tagged<FrameEnvelope> = serde_json::from_slice(raw).ok()?;
    if envelope.kind != FRAME {
        return None;
    }
    envelope.data.into_frame()
}

pub(super) fn tagged(kind: &str, data: Value) -> Value {
    json!({ "__type__": kind, "__data__": data })
}

pub(super) fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}

pub(super) fn encode(value: Value) -> serde_json::Result<Vec<u8>> {
    let raw = serde_json::to_vec(&value)?;
    if raw.len() > LIMIT {
        return Err(serde_json::Error::io(invalid(
            "worker bus message exceeds 64 KiB",
        )));
    }
    Ok(raw)
}

pub(super) fn keep_local_for_text(frame: &FrameEnum) -> bool {
    !matches!(frame, FrameEnum::Text(_))
}

/// Keep lifecycle, service state, and other pipeline-only frames on their
/// original side of the WebSocket bridge.
pub(super) fn keep_local(frame: &FrameEnum) -> bool {
    !matches!(
        frame,
        FrameEnum::Text(_)
            | FrameEnum::LLMText(_)
            | FrameEnum::LLMFullResponseStart(_)
            | FrameEnum::LLMFullResponseEnd(_)
    )
}

pub(super) fn encode_frame(
    source: &str,
    target: &str,
    frame: &FrameEnum,
    direction: FrameDirection,
) -> io::Result<Vec<u8>> {
    let (kind, mut data) = match frame {
        FrameEnum::Text(f) => (
            TEXT,
            text_data(
                &f.text,
                f.skip_tts,
                f.includes_inter_frame_spaces,
                f.append_to_context,
            ),
        ),
        FrameEnum::LLMText(f) => (
            LLM_TEXT,
            text_data(
                &f.text,
                f.skip_tts,
                f.includes_inter_frame_spaces,
                f.append_to_context,
            ),
        ),
        FrameEnum::LLMFullResponseStart(f) => (LLM_START, json!({"skip_tts": f.skip_tts})),
        FrameEnum::LLMFullResponseEnd(f) => (LLM_END, json!({"skip_tts": f.skip_tts})),
        _ => {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "unsupported remote worker frame",
            ))
        }
    };
    if source.is_empty() || target.is_empty() {
        return Err(invalid("an addressed frame requires source and target"));
    }
    if !plain_object(frame.metadata(), 0) {
        return Err(invalid("frame metadata must contain ordinary JSON values"));
    }
    let direction = match direction {
        FrameDirection::Upstream => "UPSTREAM",
        FrameDirection::Downstream => "DOWNSTREAM",
    };
    data["interruptible"] = json!(true);
    data["pts"] = json!(frame.pts());
    data["metadata"] = json!(frame.metadata());
    data["transport_source"] = json!(frame.transport_source());
    data["transport_destination"] = json!(frame.transport_destination());
    let payload = tagged(kind, data);
    Ok(encode(tagged(
        FRAME,
        json!({
            "source": source, "target": target, "frame": payload,
            "direction": tagged(DIRECTION, json!(direction)), "bridge": null
        }),
    ))?)
}

fn text_data(
    text: &str,
    skip_tts: Option<bool>,
    includes_inter_frame_spaces: bool,
    append_to_context: bool,
) -> Value {
    json!({
        "text": text,
        "skip_tts": skip_tts,
        "includes_inter_frame_spaces": includes_inter_frame_spaces,
        "append_to_context": append_to_context,
    })
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Registry {
    source: String,
    runner: String,
    workers: Vec<Tagged<RegistryWorker>>,
    #[serde(rename = "target")]
    _target: Option<()>,
    #[serde(rename = "id")]
    _id: Option<u64>,
    #[serde(rename = "name")]
    _name: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RegistryWorker {
    name: String,
    #[serde(rename = "parent")]
    _parent: Option<String>,
    #[serde(default, rename = "active")]
    _active: bool,
    #[serde(default, rename = "bridged")]
    _bridged: bool,
    #[serde(rename = "started_at")]
    _started_at: Option<f64>,
}

pub(super) fn proxy_ready(raw: &[u8], remote: &str) -> Option<super::WorkerReadyData> {
    if raw.len() > LIMIT {
        return None;
    }
    let message: Tagged<Registry> = serde_json::from_slice(raw).ok()?;
    let registry = message.data;
    if message.kind != REGISTRY
        || registry.source.is_empty()
        || registry.runner.is_empty()
        || !registry
            .workers
            .iter()
            .all(|entry| entry.kind == ENTRY && !entry.data.name.is_empty())
        || !registry
            .workers
            .iter()
            .any(|entry| entry.data.name == remote)
    {
        return None;
    }
    Some(super::WorkerReadyData {
        worker_name: remote.into(),
        runner: registry.runner,
    })
}

pub(super) fn proxy_registry(proxy: &str, runner: &str, worker: &str) -> io::Result<Vec<u8>> {
    if proxy.is_empty() || runner.is_empty() || worker.is_empty() {
        return Err(invalid("empty proxy, runner or worker name"));
    }
    let entry = tagged(
        ENTRY,
        json!({ "name":worker, "parent":null, "active":false, "bridged":false, "started_at":null }),
    );
    Ok(encode(tagged(
        REGISTRY,
        json!({"source":proxy,"target":null,"runner":runner,"workers":[entry]}),
    ))?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn proxy_readiness_names_the_proxy_and_its_distinct_runner() {
        let raw = proxy_registry("rs-proxy", "rs-runner", "rs-worker").unwrap();
        let registry: Value = serde_json::from_slice(&raw).unwrap();
        assert_eq!(registry["__type__"], REGISTRY);
        let data = &registry["__data__"];
        assert_eq!(data["source"], "rs-proxy");
        assert_eq!(data["runner"], "rs-runner");
        assert_eq!(data["target"], Value::Null);
        assert_eq!(
            data["workers"],
            json!([tagged(
                ENTRY,
                json!({"name":"rs-worker","active":false,"bridged":false,"started_at":null,"parent":null})
            )])
        );
        assert!(decode(&raw).is_none());
        assert_eq!(proxy_ready(&raw, "rs-worker").unwrap().runner, "rs-runner");
        assert!(proxy_ready(&raw, "other-worker").is_none());
        for (path, value) in [
            ("/__data__/target", json!("rs-worker")),
            ("/__data__/workers/0/__type__", json!(TEXT)),
            ("/__data__/workers/0/__data__/active", json!("yes")),
        ] {
            let mut malformed = registry.clone();
            *malformed.pointer_mut(path).unwrap() = value;
            assert!(proxy_ready(&serde_json::to_vec(&malformed).unwrap(), "rs-worker").is_none());
        }
    }

    #[test]
    fn proxy_codec_preserves_plain_text_and_rejects_typed_metadata() {
        let raw = encode_frame(
            "sender",
            "peer",
            &TextFrame::new("hello").into(),
            FrameDirection::Upstream,
        )
        .unwrap();
        let (source, target, FrameEnum::Text(frame), direction) = decode(&raw).unwrap() else {
            panic!("expected plain text")
        };
        assert_eq!(
            (
                source.as_str(),
                target.as_str(),
                frame.text.as_str(),
                direction
            ),
            ("sender", "peer", "hello", FrameDirection::Upstream)
        );
        let mut msg: Value = serde_json::from_slice(&raw).unwrap();
        msg["__data__"]["frame"]["__data__"]["metadata"] =
            json!({"nested":[tagged("bytes",json!("YQ=="))]});
        assert!(decode(&serde_json::to_vec(&msg).unwrap()).is_none());
    }

    #[test]
    fn llm_response_codec_preserves_types_and_python_defaults() {
        let dir = FrameDirection::Downstream;
        let (start, text, end) = (
            LLMFullResponseStartFrame::new(),
            LLMTextFrame::new(" delta".into()),
            LLMFullResponseEndFrame::new(),
        );
        for (frame, tag) in [
            (start.into(), LLM_START),
            (text.into(), LLM_TEXT),
            (end.into(), LLM_END),
        ] {
            assert!(!keep_local(&frame));
            let raw = encode_frame("source", "target", &frame, dir).unwrap();
            let mut wire: Value = serde_json::from_slice(&raw).unwrap();
            assert_eq!(wire["__data__"]["frame"]["__type__"], tag);
            let data = wire["__data__"]["frame"]["__data__"]
                .as_object_mut()
                .unwrap();
            data.remove("includes_inter_frame_spaces");
            data.remove("append_to_context");
            data.insert("skip_tts".into(), json!(true));
            let (_, _, restored, _) = decode(&serde_json::to_vec(&wire).unwrap()).unwrap();
            assert_ne!(frame.id(), restored.id());
            assert_eq!(frame.name(), restored.name());
            match restored {
                FrameEnum::LLMFullResponseStart(f) => assert_eq!(f.skip_tts, Some(true)),
                FrameEnum::LLMText(f) => {
                    assert_eq!(f.text, " delta");
                    assert!(f.includes_inter_frame_spaces && f.append_to_context);
                    assert_eq!(f.skip_tts, Some(true));
                }
                FrameEnum::LLMFullResponseEnd(f) => assert_eq!(f.skip_tts, Some(true)),
                _ => panic!("LLM frame type changed"),
            }
        }
    }

    #[test]
    fn boundaries_reject_text_fields_and_remote_lifecycle_frames() {
        let start = LLMFullResponseStartFrame::new().into();
        let raw = encode_frame("a", "b", &start, FrameDirection::Upstream).unwrap();
        for (key, bad) in [
            ("text", json!("injected")),
            ("text", Value::Null),
            ("includes_inter_frame_spaces", json!(false)),
            ("append_to_context", json!(true)),
            ("interruptible", json!(false)),
            ("unknown", json!(7)),
            (
                "metadata",
                json!({"nested": [{"__type__":"bytes","__data__":"YQ=="}]}),
            ),
        ] {
            let mut wire: Value = serde_json::from_slice(&raw).unwrap();
            wire["__data__"]["frame"]["__data__"][key] = bad;
            assert!(
                decode(&serde_json::to_vec(&wire).unwrap()).is_none(),
                "{key}"
            );
        }
        let lifecycle = crate::frames::EndFrame::new().into();
        assert!(keep_local(&lifecycle));
        assert_eq!(
            encode_frame("a", "b", &lifecycle, FrameDirection::Downstream)
                .unwrap_err()
                .kind(),
            io::ErrorKind::Unsupported
        );
    }

    #[test]
    fn frame_and_proxy_registry_encoders_emit_pinned_bytes() {
        let encoded = |frame: FrameEnum, direction| {
            String::from_utf8(encode_frame("sender", "receiver", &frame, direction).unwrap())
                .unwrap()
        };
        let (up, down) = (FrameDirection::Upstream, FrameDirection::Downstream);
        let mut text = TextFrame::new(" Hei!");
        text.set_pts(Some(1024));
        text.metadata_mut().insert("turn".into(), json!(1));
        text.metadata_mut()
            .insert("tags".into(), json!(["fi", "en"]));
        text.set_transport_source(Some("mic".into()));
        text.set_transport_destination(Some("left".into()));
        text.skip_tts = Some(false);
        assert_eq!(
            encoded(text.into(), up),
            r#"{"__data__":{"bridge":null,"direction":{"__data__":"UPSTREAM","__type__":"pipecat.processors.frame_processor.FrameDirection"},"frame":{"__data__":{"append_to_context":true,"includes_inter_frame_spaces":false,"interruptible":true,"metadata":{"tags":["fi","en"],"turn":1},"pts":1024,"skip_tts":false,"text":" Hei!","transport_destination":"left","transport_source":"mic"},"__type__":"pipecat.frames.frames.TextFrame"},"source":"sender","target":"receiver"},"__type__":"pipecat.bus.messages.BusFrameMessage"}"#
        );
        assert_eq!(
            encoded(TextFrame::new("x").into(), down),
            r#"{"__data__":{"bridge":null,"direction":{"__data__":"DOWNSTREAM","__type__":"pipecat.processors.frame_processor.FrameDirection"},"frame":{"__data__":{"append_to_context":true,"includes_inter_frame_spaces":false,"interruptible":true,"metadata":{},"pts":null,"skip_tts":null,"text":"x","transport_destination":null,"transport_source":null},"__type__":"pipecat.frames.frames.TextFrame"},"source":"sender","target":"receiver"},"__type__":"pipecat.bus.messages.BusFrameMessage"}"#
        );
        assert_eq!(
            encoded(LLMTextFrame::new(" delta".into()).into(), down),
            r#"{"__data__":{"bridge":null,"direction":{"__data__":"DOWNSTREAM","__type__":"pipecat.processors.frame_processor.FrameDirection"},"frame":{"__data__":{"append_to_context":true,"includes_inter_frame_spaces":true,"interruptible":true,"metadata":{},"pts":null,"skip_tts":null,"text":" delta","transport_destination":null,"transport_source":null},"__type__":"pipecat.frames.frames.LLMTextFrame"},"source":"sender","target":"receiver"},"__type__":"pipecat.bus.messages.BusFrameMessage"}"#
        );
        assert_eq!(
            encoded(LLMFullResponseStartFrame::new().into(), down),
            r#"{"__data__":{"bridge":null,"direction":{"__data__":"DOWNSTREAM","__type__":"pipecat.processors.frame_processor.FrameDirection"},"frame":{"__data__":{"interruptible":true,"metadata":{},"pts":null,"skip_tts":null,"transport_destination":null,"transport_source":null},"__type__":"pipecat.frames.frames.LLMFullResponseStartFrame"},"source":"sender","target":"receiver"},"__type__":"pipecat.bus.messages.BusFrameMessage"}"#
        );
        assert_eq!(
            encoded(LLMFullResponseEndFrame::new().into(), up),
            r#"{"__data__":{"bridge":null,"direction":{"__data__":"UPSTREAM","__type__":"pipecat.processors.frame_processor.FrameDirection"},"frame":{"__data__":{"interruptible":true,"metadata":{},"pts":null,"skip_tts":null,"transport_destination":null,"transport_source":null},"__type__":"pipecat.frames.frames.LLMFullResponseEndFrame"},"source":"sender","target":"receiver"},"__type__":"pipecat.bus.messages.BusFrameMessage"}"#
        );
        assert_eq!(
            String::from_utf8(proxy_registry("rs-proxy", "rs-runner", "rs-worker").unwrap())
                .unwrap(),
            r#"{"__data__":{"runner":"rs-runner","source":"rs-proxy","target":null,"workers":[{"__data__":{"active":false,"bridged":false,"name":"rs-worker","parent":null,"started_at":null},"__type__":"pipecat.registry.types.WorkerRegistryEntry"}]},"__type__":"pipecat.bus.messages.BusWorkerRegistryMessage"}"#
        );
    }
}
