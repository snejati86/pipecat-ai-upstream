// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! The Pipecat 1.18 worker-bus wire schema, and the codec for addressed text
//! and streaming LLM responses.
//!
//! Peers wrap every typed value as `{"__type__": <class path>, "__data__": ...}`.
//! The types here are that schema: each class path appears once, on the variant
//! that both reads and writes it. Everything outside this codec works with
//! frames, names and plain JSON objects.

use std::{borrow::Cow, collections::HashMap};

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use super::error::CodecError;
use crate::frames::{
    Frame, FrameEnum, LLMFullResponseEndFrame, LLMFullResponseStartFrame, LLMTextFrame, TextFrame,
};
use crate::processors::FrameDirection;

pub(super) const LIMIT: usize = 64 * 1024;

/// Terminal result of a remotely dispatched Pipecat job.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum JobStatus {
    Completed,
    Cancelled,
    Failed,
    Error,
}

/// Every bus message this crate reads or writes. The `id` and `name` fields
/// that Python assigns to each object are accepted and never emitted.
#[derive(Deserialize, Serialize)]
#[serde(tag = "__type__", content = "__data__", deny_unknown_fields)]
pub(super) enum Bus<'a> {
    #[serde(rename = "pipecat.bus.messages.BusWorkerRegistryMessage")]
    Registry(RegistryData<'a>),
    #[serde(rename = "pipecat.bus.messages.BusWorkerReadyMessage")]
    Ready(ReadyData),
    #[serde(rename = "pipecat.bus.messages.BusFrameMessage")]
    Frame(FrameEnvelope<'a>),
    #[serde(rename = "pipecat.bus.messages.BusJobRequestMessage")]
    JobRequest(JobRequestData<'a>),
    #[serde(rename = "pipecat.bus.messages.BusJobCancelMessage")]
    JobCancel(JobCancelData<'a>),
    #[serde(rename = "pipecat.bus.messages.BusJobUpdateMessage")]
    JobUpdate(JobUpdateData<'a>),
    #[serde(rename = "pipecat.bus.messages.BusJobUpdateUrgentMessage")]
    JobUpdateUrgent(JobUpdateData<'a>),
    #[serde(rename = "pipecat.bus.messages.BusJobUpdateRequestMessage")]
    JobUpdateRequest(JobAddressData<'a>),
    #[serde(rename = "pipecat.bus.messages.BusJobResponseMessage")]
    JobResponse(JobResponseData<'a>),
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct RegistryData<'a> {
    pub source: Cow<'a, str>,
    pub runner: Cow<'a, str>,
    pub workers: Vec<RegistryEntry<'a>>,
    /// A registry is addressed to every peer.
    pub target: Option<()>,
    #[serde(default, rename = "id", skip_serializing)]
    pub _id: Option<u64>,
    #[serde(default, rename = "name", skip_serializing)]
    pub _name: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(tag = "__type__", content = "__data__", deny_unknown_fields)]
pub(super) enum RegistryEntry<'a> {
    #[serde(rename = "pipecat.registry.types.WorkerRegistryEntry")]
    Worker(RegistryWorker<'a>),
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct RegistryWorker<'a> {
    pub name: Cow<'a, str>,
    pub parent: Option<String>,
    #[serde(default)]
    pub active: bool,
    #[serde(default)]
    pub bridged: bool,
    pub started_at: Option<f64>,
}

impl<'a> RegistryEntry<'a> {
    pub(super) fn new(name: impl Into<Cow<'a, str>>, active: bool, bridged: bool) -> Self {
        Self::Worker(RegistryWorker {
            name: name.into(),
            parent: None,
            active,
            bridged,
            started_at: None,
        })
    }
}

/// One worker's own readiness announcement. Its `source` is the worker.
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ReadyData {
    pub source: String,
    pub runner: String,
    pub target: Option<()>,
    pub parent: Option<String>,
    #[serde(default)]
    pub active: bool,
    #[serde(default)]
    pub bridged: bool,
    pub started_at: Option<f64>,
    #[serde(default, rename = "id", skip_serializing)]
    pub _id: Option<u64>,
    #[serde(default, rename = "name", skip_serializing)]
    pub _name: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct JobRequestData<'a> {
    pub source: Cow<'a, str>,
    pub target: Cow<'a, str>,
    pub job_id: Cow<'a, str>,
    pub job_name: Option<Cow<'a, str>>,
    pub payload: Option<Map<String, Value>>,
    #[serde(default, rename = "id", skip_serializing)]
    pub _id: Option<u64>,
    #[serde(default, rename = "name", skip_serializing)]
    pub _name: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct JobCancelData<'a> {
    pub source: Cow<'a, str>,
    pub target: Cow<'a, str>,
    pub job_id: Cow<'a, str>,
    pub reason: Option<Cow<'a, str>>,
    #[serde(default, rename = "id", skip_serializing)]
    pub _id: Option<u64>,
    #[serde(default, rename = "name", skip_serializing)]
    pub _name: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct JobUpdateData<'a> {
    pub source: Cow<'a, str>,
    pub target: Cow<'a, str>,
    pub job_id: Cow<'a, str>,
    pub update: Option<Map<String, Value>>,
    #[serde(default, rename = "id", skip_serializing)]
    pub _id: Option<u64>,
    #[serde(default, rename = "name", skip_serializing)]
    pub _name: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct JobAddressData<'a> {
    pub source: Cow<'a, str>,
    pub target: Cow<'a, str>,
    pub job_id: Cow<'a, str>,
    #[serde(default, rename = "id", skip_serializing)]
    pub _id: Option<u64>,
    #[serde(default, rename = "name", skip_serializing)]
    pub _name: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct JobResponseData<'a> {
    pub source: Cow<'a, str>,
    pub target: Cow<'a, str>,
    pub job_id: Cow<'a, str>,
    pub status: WireStatus,
    pub response: Option<Map<String, Value>>,
    #[serde(default, rename = "id", skip_serializing)]
    pub _id: Option<u64>,
    #[serde(default, rename = "name", skip_serializing)]
    pub _name: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(tag = "__type__", content = "__data__", deny_unknown_fields)]
pub(super) enum WireStatus {
    #[serde(rename = "pipecat.pipeline.job_context.JobStatus")]
    Status(JobStatus),
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct FrameEnvelope<'a> {
    source: Cow<'a, str>,
    target: Cow<'a, str>,
    frame: Box<WireFrame<'a>>,
    direction: WireDirection,
    /// Set on frames relayed by a bridge, which are not addressed to a worker.
    bridge: Option<()>,
    #[serde(default, rename = "id", skip_serializing)]
    _id: Option<u64>,
    #[serde(default, rename = "name", skip_serializing)]
    _name: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(tag = "__type__", content = "__data__", deny_unknown_fields)]
enum WireFrame<'a> {
    #[serde(rename = "pipecat.frames.frames.TextFrame")]
    Text(FrameData<'a>),
    #[serde(rename = "pipecat.frames.frames.LLMTextFrame")]
    LlmText(FrameData<'a>),
    #[serde(rename = "pipecat.frames.frames.LLMFullResponseStartFrame")]
    LlmStart(FrameData<'a>),
    #[serde(rename = "pipecat.frames.frames.LLMFullResponseEndFrame")]
    LlmEnd(FrameData<'a>),
}

#[derive(Deserialize, Serialize)]
#[serde(tag = "__type__", content = "__data__", deny_unknown_fields)]
enum WireDirection {
    #[serde(rename = "pipecat.processors.frame_processor.FrameDirection")]
    Direction(DirectionName),
}

#[derive(Clone, Copy, Deserialize, Serialize)]
#[serde(rename_all = "UPPERCASE")]
enum DirectionName {
    Upstream,
    Downstream,
}

impl From<FrameDirection> for WireDirection {
    fn from(direction: FrameDirection) -> Self {
        Self::Direction(match direction {
            FrameDirection::Upstream => DirectionName::Upstream,
            FrameDirection::Downstream => DirectionName::Downstream,
        })
    }
}

impl From<WireDirection> for FrameDirection {
    fn from(WireDirection::Direction(name): WireDirection) -> Self {
        match name {
            DirectionName::Upstream => Self::Upstream,
            DirectionName::Downstream => Self::Downstream,
        }
    }
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct FrameData<'a> {
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    text: Option<Cow<'a, str>>,
    skip_tts: Option<bool>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    includes_inter_frame_spaces: Option<bool>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    append_to_context: Option<bool>,
    #[serde(default = "yes")]
    interruptible: bool,
    pts: Option<u64>,
    transport_source: Option<Cow<'a, str>>,
    transport_destination: Option<Cow<'a, str>>,
    #[serde(default)]
    metadata: Cow<'a, HashMap<String, Value>>,
    #[serde(default, rename = "broadcast_sibling_id", skip_serializing)]
    _sibling: Option<u64>,
    #[serde(default, rename = "id", skip_serializing)]
    _id: Option<u64>,
    #[serde(default, rename = "name", skip_serializing)]
    _name: Option<String>,
}

impl<'a> FrameData<'a> {
    /// The fields of a response boundary, which carries no text.
    fn boundary(frame: &'a FrameEnum, skip_tts: Option<bool>) -> Self {
        Self {
            text: None,
            skip_tts,
            includes_inter_frame_spaces: None,
            append_to_context: None,
            interruptible: true,
            pts: frame.pts(),
            transport_source: frame.transport_source().map(Cow::Borrowed),
            transport_destination: frame.transport_destination().map(Cow::Borrowed),
            metadata: Cow::Borrowed(frame.metadata()),
            _sibling: None,
            _id: None,
            _name: None,
        }
    }

    fn text(
        frame: &'a FrameEnum,
        text: &'a str,
        skip_tts: Option<bool>,
        includes_inter_frame_spaces: bool,
        append_to_context: bool,
    ) -> Self {
        Self {
            text: Some(Cow::Borrowed(text)),
            includes_inter_frame_spaces: Some(includes_inter_frame_spaces),
            append_to_context: Some(append_to_context),
            ..Self::boundary(frame, skip_tts)
        }
    }

    fn is_boundary(&self) -> bool {
        self.text.is_none()
            && self.includes_inter_frame_spaces.is_none()
            && self.append_to_context.is_none()
    }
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

impl FrameEnvelope<'_> {
    pub(super) fn into_frame(self) -> Option<(String, String, FrameEnum, FrameDirection)> {
        let Self {
            source,
            target,
            frame,
            direction,
            ..
        } = self;
        if source.is_empty() || target.is_empty() {
            return None;
        }
        let (mut frame, data): (FrameEnum, FrameData) = match *frame {
            WireFrame::Text(mut data) => {
                let mut text = TextFrame::new(data.text.take()?);
                text.skip_tts = data.skip_tts;
                text.includes_inter_frame_spaces =
                    data.includes_inter_frame_spaces.unwrap_or(false);
                text.append_to_context = data.append_to_context.unwrap_or(true);
                (text.into(), data)
            }
            WireFrame::LlmText(mut data) => {
                let mut text = LLMTextFrame::new(data.text.take()?.into_owned());
                text.skip_tts = data.skip_tts;
                text.includes_inter_frame_spaces = data.includes_inter_frame_spaces.unwrap_or(true);
                text.append_to_context = data.append_to_context.unwrap_or(true);
                (text.into(), data)
            }
            WireFrame::LlmStart(data) if data.is_boundary() => {
                let mut start = LLMFullResponseStartFrame::new();
                start.skip_tts = data.skip_tts;
                (start.into(), data)
            }
            WireFrame::LlmEnd(data) if data.is_boundary() => {
                let mut end = LLMFullResponseEndFrame::new();
                end.skip_tts = data.skip_tts;
                (end.into(), data)
            }
            WireFrame::LlmStart(_) | WireFrame::LlmEnd(_) => return None,
        };
        if !data.interruptible || !plain_object(&*data.metadata, 0) {
            return None;
        }
        frame.set_pts(data.pts);
        frame.set_transport_source(data.transport_source.map(Cow::into_owned));
        frame.set_transport_destination(data.transport_destination.map(Cow::into_owned));
        if !data.metadata.is_empty() {
            *frame.metadata_mut() = data.metadata.into_owned();
        }
        Some((
            source.into_owned(),
            target.into_owned(),
            frame,
            direction.into(),
        ))
    }
}

/// Read one message of the schema within the envelope limit.
pub(super) fn parse(raw: &[u8]) -> Option<Bus<'static>> {
    if raw.len() > LIMIT {
        return None;
    }
    serde_json::from_slice(raw).ok()
}

/// Read an addressed frame envelope. Any other message yields `None`.
pub(super) fn decode(raw: &[u8]) -> Option<(String, String, FrameEnum, FrameDirection)> {
    match parse(raw)? {
        Bus::Frame(envelope) => envelope.into_frame(),
        _ => None,
    }
}

/// Serialize one message within the envelope limit. Object keys are emitted
/// in sorted order.
pub(super) fn encode(message: &Bus<'_>) -> Result<Vec<u8>, CodecError> {
    let raw = serde_json::to_vec(&serde_json::to_value(message)?)?;
    if raw.len() > LIMIT {
        return Err(CodecError::TooLarge);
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
) -> Result<Vec<u8>, CodecError> {
    let payload = match frame {
        FrameEnum::Text(f) => WireFrame::Text(FrameData::text(
            frame,
            &f.text,
            f.skip_tts,
            f.includes_inter_frame_spaces,
            f.append_to_context,
        )),
        FrameEnum::LLMText(f) => WireFrame::LlmText(FrameData::text(
            frame,
            &f.text,
            f.skip_tts,
            f.includes_inter_frame_spaces,
            f.append_to_context,
        )),
        FrameEnum::LLMFullResponseStart(f) => {
            WireFrame::LlmStart(FrameData::boundary(frame, f.skip_tts))
        }
        FrameEnum::LLMFullResponseEnd(f) => {
            WireFrame::LlmEnd(FrameData::boundary(frame, f.skip_tts))
        }
        _ => return Err(CodecError::UnsupportedFrame),
    };
    if source.is_empty() || target.is_empty() {
        return Err(CodecError::MissingName(
            "an addressed frame requires source and target",
        ));
    }
    if !plain_object(frame.metadata(), 0) {
        return Err(CodecError::TypedValue("frame metadata"));
    }
    encode(&Bus::Frame(FrameEnvelope {
        source: source.into(),
        target: target.into(),
        frame: Box::new(payload),
        direction: direction.into(),
        bridge: None,
        _id: None,
        _name: None,
    }))
}

/// Read the registry a proxy peer sends once `remote` is ready behind it.
pub(super) fn proxy_ready(raw: &[u8], remote: &str) -> Option<super::WorkerReadyData> {
    let Bus::Registry(registry) = parse(raw)? else {
        return None;
    };
    let mut names = registry
        .workers
        .iter()
        .map(|RegistryEntry::Worker(worker)| &*worker.name);
    if registry.source.is_empty()
        || registry.runner.is_empty()
        || names.clone().any(str::is_empty)
        || !names.any(|name| name == remote)
    {
        return None;
    }
    Some(super::WorkerReadyData {
        worker_name: remote.into(),
        runner: registry.runner.into_owned(),
    })
}

pub(super) fn proxy_registry(
    proxy: &str,
    runner: &str,
    worker: &str,
) -> Result<Vec<u8>, CodecError> {
    if proxy.is_empty() || runner.is_empty() || worker.is_empty() {
        return Err(CodecError::MissingName(
            "empty proxy, runner or worker name",
        ));
    }
    encode(&Bus::Registry(RegistryData {
        source: proxy.into(),
        runner: runner.into(),
        workers: vec![RegistryEntry::new(worker, false, false)],
        target: None,
        _id: None,
        _name: None,
    }))
}

/// Class paths and the typed-value wrapper as peers spell them, kept apart
/// from the schema so tests pin the wire independently of it.
#[cfg(test)]
pub(super) mod testing {
    use serde_json::{json, Value};

    pub const REGISTRY: &str = "pipecat.bus.messages.BusWorkerRegistryMessage";
    pub const ENTRY: &str = "pipecat.registry.types.WorkerRegistryEntry";
    pub const TEXT: &str = "pipecat.frames.frames.TextFrame";
    pub const LLM_TEXT: &str = "pipecat.frames.frames.LLMTextFrame";
    pub const LLM_START: &str = "pipecat.frames.frames.LLMFullResponseStartFrame";
    pub const LLM_END: &str = "pipecat.frames.frames.LLMFullResponseEndFrame";

    pub fn tagged(kind: &str, data: Value) -> Value {
        json!({ "__type__": kind, "__data__": data })
    }
}

#[cfg(test)]
mod tests {
    use super::testing::*;
    use super::*;
    use serde_json::json;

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
        assert!(matches!(
            encode_frame("a", "b", &lifecycle, FrameDirection::Downstream),
            Err(CodecError::UnsupportedFrame)
        ));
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
