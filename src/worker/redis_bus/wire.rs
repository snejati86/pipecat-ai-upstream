use std::io;

use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};

#[cfg(test)]
use crate::frames::Frame;
use crate::frames::FrameEnum;
#[cfg(test)]
use crate::frames::TextFrame;

use crate::processors::FrameDirection;
use crate::worker::bus_text::{
    encode, invalid, plain_object, tagged, FrameEnvelope, Tagged, ENTRY, REGISTRY,
};
pub(super) use crate::worker::bus_text::{encode_frame as frame, LIMIT};
#[cfg(test)]
use crate::worker::bus_text::{DIRECTION, FRAME, TEXT};

const JOB_RESPONSE: &str = "pipecat.bus.messages.BusJobResponseMessage";
const JOB_UPDATE: &str = "pipecat.bus.messages.BusJobUpdateMessage";
const JOB_UPDATE_URGENT: &str = "pipecat.bus.messages.BusJobUpdateUrgentMessage";
const JOB_UPDATE_REQUEST: &str = "pipecat.bus.messages.BusJobUpdateRequestMessage";
const JOB_STATUS: &str = "pipecat.pipeline.job_context.JobStatus";

/// Terminal result of a remotely dispatched Pipecat job.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum JobStatus {
    Completed,
    Cancelled,
    Failed,
    Error,
}

pub(super) enum Message {
    Snapshot {
        runner: String,
        workers: Vec<String>,
    },
    Ready {
        runner: String,
        worker: String,
    },
    Frame {
        source: String,
        target: String,
        frame: Box<FrameEnum>,
        direction: FrameDirection,
    },
    JobRequest {
        source: String,
        target: String,
        job_id: String,
        job_name: Option<String>,
        payload: Option<Map<String, Value>>,
    },
    JobCancel {
        source: String,
        target: String,
        job_id: String,
        reason: Option<String>,
    },
    JobUpdate {
        source: String,
        target: String,
        job_id: String,
        urgent: bool,
        update: Option<Map<String, Value>>,
    },
    JobUpdateRequest {
        source: String,
        target: String,
        job_id: String,
    },
    JobResponse {
        source: String,
        target: String,
        job_id: String,
        status: JobStatus,
        response: Option<Map<String, Value>>,
    },
}

#[derive(Deserialize)]
#[serde(tag = "__type__", content = "__data__", deny_unknown_fields)]
enum Bus {
    #[serde(rename = "pipecat.bus.messages.BusWorkerRegistryMessage")]
    Snapshot {
        source: String,
        runner: String,
        workers: Vec<Tagged<Worker>>,
        #[serde(rename = "target")]
        _target: Option<()>,
        #[serde(rename = "id")]
        _id: Option<u64>,
        #[serde(rename = "name")]
        _name: Option<String>,
    },
    #[serde(rename = "pipecat.bus.messages.BusWorkerReadyMessage")]
    Ready {
        source: String,
        runner: String,
        #[serde(rename = "target")]
        _target: Option<()>,
        #[serde(rename = "id")]
        _id: Option<u64>,
        #[serde(rename = "name")]
        _name: Option<String>,
        #[serde(rename = "parent")]
        _parent: Option<String>,
        #[serde(default, rename = "active")]
        _active: bool,
        #[serde(default, rename = "bridged")]
        _bridged: bool,
        #[serde(rename = "started_at")]
        _started_at: Option<f64>,
    },
    #[serde(rename = "pipecat.bus.messages.BusFrameMessage")]
    Frame(FrameEnvelope),
    #[serde(rename = "pipecat.bus.messages.BusJobRequestMessage")]
    JobRequest {
        source: String,
        target: String,
        job_id: String,
        job_name: Option<String>,
        payload: Option<Map<String, Value>>,
        #[serde(rename = "id")]
        _id: Option<u64>,
        #[serde(rename = "name")]
        _name: Option<String>,
    },
    #[serde(rename = "pipecat.bus.messages.BusJobCancelMessage")]
    JobCancel {
        source: String,
        target: String,
        job_id: String,
        reason: Option<String>,
        #[serde(rename = "id")]
        _id: Option<u64>,
        #[serde(rename = "name")]
        _name: Option<String>,
    },
    #[serde(rename = "pipecat.bus.messages.BusJobUpdateMessage")]
    JobUpdate(JobUpdateData),
    #[serde(rename = "pipecat.bus.messages.BusJobUpdateUrgentMessage")]
    JobUpdateUrgent(JobUpdateData),
    #[serde(rename = "pipecat.bus.messages.BusJobUpdateRequestMessage")]
    JobUpdateRequest {
        source: String,
        target: String,
        job_id: String,
        #[serde(rename = "id")]
        _id: Option<u64>,
        #[serde(rename = "name")]
        _name: Option<String>,
    },
    #[serde(rename = "pipecat.bus.messages.BusJobResponseMessage")]
    JobResponse {
        source: String,
        target: String,
        job_id: String,
        status: Tagged<JobStatus>,
        response: Option<Map<String, Value>>,
        #[serde(rename = "id")]
        _id: Option<u64>,
        #[serde(rename = "name")]
        _name: Option<String>,
    },
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct JobUpdateData {
    source: String,
    target: String,
    job_id: String,
    update: Option<Map<String, Value>>,
    #[serde(rename = "id")]
    _id: Option<u64>,
    #[serde(rename = "name")]
    _name: Option<String>,
}

impl JobUpdateData {
    fn into_message(self, urgent: bool) -> Option<Message> {
        if !valid_job_address(&self.source, &self.target, &self.job_id)
            || !plain_job_data(&self.update)
        {
            return None;
        }
        Some(Message::JobUpdate {
            source: self.source,
            target: self.target,
            job_id: self.job_id,
            urgent,
            update: self.update,
        })
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Worker {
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

fn valid_job_address(source: &str, target: &str, job_id: &str) -> bool {
    !source.is_empty() && !target.is_empty() && !job_id.is_empty()
}

fn plain_job_data(data: &Option<Map<String, Value>>) -> bool {
    data.as_ref().is_none_or(|object| plain_object(object, 0))
}

pub(super) fn decode(raw: &[u8]) -> Option<Message> {
    if raw.len() > LIMIT {
        return None;
    }
    match serde_json::from_slice::<Bus>(raw).ok()? {
        Bus::Snapshot {
            source,
            runner,
            workers,
            ..
        } if !runner.is_empty() && source == runner => {
            let workers = workers
                .into_iter()
                .map(|entry| {
                    (entry.kind == ENTRY && !entry.data.name.is_empty()).then_some(entry.data.name)
                })
                .collect::<Option<_>>()?;
            Some(Message::Snapshot { runner, workers })
        }
        Bus::Ready { source, runner, .. } if !runner.is_empty() && !source.is_empty() => {
            Some(Message::Ready {
                runner,
                worker: source,
            })
        }
        Bus::Frame(data) => {
            let (source, target, frame, direction) = data.into_frame()?;
            Some(Message::Frame {
                source,
                target,
                frame: Box::new(frame),
                direction,
            })
        }
        Bus::JobRequest {
            source,
            target,
            job_id,
            job_name,
            payload,
            ..
        } if valid_job_address(&source, &target, &job_id) && plain_job_data(&payload) => {
            Some(Message::JobRequest {
                source,
                target,
                job_id,
                job_name,
                payload,
            })
        }
        Bus::JobCancel {
            source,
            target,
            job_id,
            reason,
            ..
        } if valid_job_address(&source, &target, &job_id) => Some(Message::JobCancel {
            source,
            target,
            job_id,
            reason,
        }),
        Bus::JobUpdate(data) => data.into_message(false),
        Bus::JobUpdateUrgent(data) => data.into_message(true),
        Bus::JobUpdateRequest {
            source,
            target,
            job_id,
            ..
        } if valid_job_address(&source, &target, &job_id) => Some(Message::JobUpdateRequest {
            source,
            target,
            job_id,
        }),
        Bus::JobResponse {
            source,
            target,
            job_id,
            status,
            response,
            ..
        } if valid_job_address(&source, &target, &job_id)
            && status.kind == JOB_STATUS
            && plain_job_data(&response) =>
        {
            Some(Message::JobResponse {
                source,
                target,
                job_id,
                status: status.data,
                response,
            })
        }
        _ => None,
    }
}

pub(super) fn snapshot(runner: &str, workers: Vec<(String, bool)>) -> serde_json::Result<Vec<u8>> {
    if runner.is_empty() || workers.iter().any(|(name, _)| name.is_empty()) {
        return Err(serde_json::Error::io(invalid(
            "empty runner or worker name",
        )));
    }
    let workers: Vec<_> = workers.into_iter().map(|(name, active)| tagged(ENTRY, json!({
        "name": name, "parent": null, "active": active, "bridged": true, "started_at": null
    }))).collect();
    encode(tagged(
        REGISTRY,
        json!({"source": runner, "target": null, "runner": runner, "workers": workers}),
    ))
}

pub(super) fn job_request(
    source: &str,
    target: &str,
    job_id: &str,
    name: &str,
    payload: Option<Map<String, Value>>,
) -> io::Result<Vec<u8>> {
    if !valid_job_address(source, target, job_id) || name.is_empty() {
        return Err(invalid(
            "named job requests require source, target, job_id and name",
        ));
    }
    if !plain_job_data(&payload) {
        return Err(invalid("job payload must contain ordinary JSON values"));
    }
    Ok(encode(tagged(
        "pipecat.bus.messages.BusJobRequestMessage",
        json!({
            "source": source, "target": target, "job_id": job_id, "job_name": name, "payload": payload
        }),
    ))?)
}

pub(super) fn job_cancel(
    source: &str,
    target: &str,
    job_id: &str,
    reason: &str,
) -> io::Result<Vec<u8>> {
    if !valid_job_address(source, target, job_id) {
        return Err(invalid(
            "job cancellation requires source, target and job_id",
        ));
    }
    Ok(encode(tagged(
        "pipecat.bus.messages.BusJobCancelMessage",
        json!({
            "source": source, "target": target, "job_id": job_id, "reason": reason
        }),
    ))?)
}

pub(super) fn job_update(
    source: &str,
    target: &str,
    job_id: &str,
    urgent: bool,
    update: Option<Map<String, Value>>,
) -> io::Result<Vec<u8>> {
    if !valid_job_address(source, target, job_id) {
        return Err(invalid("a job update requires source, target and job_id"));
    }
    if !plain_job_data(&update) {
        return Err(invalid("job update must contain ordinary JSON values"));
    }
    Ok(encode(tagged(
        if urgent {
            JOB_UPDATE_URGENT
        } else {
            JOB_UPDATE
        },
        json!({
            "source":source, "target":target, "job_id":job_id, "update":update
        }),
    ))?)
}

pub(super) fn job_update_request(source: &str, target: &str, job_id: &str) -> io::Result<Vec<u8>> {
    if !valid_job_address(source, target, job_id) {
        return Err(invalid(
            "a job update request requires source, target and job_id",
        ));
    }
    Ok(encode(tagged(
        JOB_UPDATE_REQUEST,
        json!({"source":source, "target":target, "job_id":job_id}),
    ))?)
}

pub(super) fn job_response(
    source: &str,
    target: &str,
    job_id: &str,
    status: JobStatus,
    response: Option<Map<String, Value>>,
) -> io::Result<Vec<u8>> {
    if !valid_job_address(source, target, job_id) {
        return Err(invalid("a job response requires source, target and job_id"));
    }
    if !plain_job_data(&response) {
        return Err(invalid("job response must contain ordinary JSON values"));
    }
    Ok(encode(tagged(
        JOB_RESPONSE,
        json!({
            "source": source, "target": target, "job_id": job_id,
            "status": tagged(JOB_STATUS, json!(status)), "response": response,
        }),
    ))?)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn python_text(direction: &str) -> Value {
        tagged(
            FRAME,
            json!({
                "id": 73, "name": "BusFrameMessage#3", "source": "sender", "target": "receiver",
                "direction": tagged(DIRECTION, json!(direction)), "bridge": null,
                "frame": tagged(TEXT, json!({
                    "id": 72, "name": "TextFrame#2", "pts": 1024, "broadcast_sibling_id": null,
                    "metadata": {"tags": ["fi", "en"], "turn": 1}, "transport_source": "mic", "transport_destination": "left",
                    "interruptible": true, "text": " Hei!", "skip_tts": false,
                    "includes_inter_frame_spaces": true, "append_to_context": false
                }))
            }),
        )
    }

    fn decoded(value: &Value) -> Option<Message> {
        decode(&serde_json::to_vec(value).unwrap())
    }

    #[test]
    fn accepts_addressed_job_requests_and_cancellations() {
        let request = tagged(
            "pipecat.bus.messages.BusJobRequestMessage",
            json!({
                "id": 90, "name": "BusJobRequestMessage#1", "source": "caller", "target": "worker",
                "job_id": "job-7", "job_name": "summary", "payload": {"words": ["hello", "again"]},
            }),
        );
        assert!(matches!(decoded(&request),
            Some(Message::JobRequest { source, target, job_id, job_name: Some(name), payload: Some(map) })
                if source == "caller" && target == "worker" && job_id == "job-7" &&
                    name == "summary" && map["words"] == json!(["hello", "again"])));
        let cancel = tagged(
            "pipecat.bus.messages.BusJobCancelMessage",
            json!({
                "source": "caller", "target": "worker", "job_id": "job-7", "reason": "stopped",
            }),
        );
        assert!(matches!(decoded(&cancel),
            Some(Message::JobCancel { source, target, job_id, reason: Some(reason) })
                if source == "caller" && target == "worker" && job_id == "job-7" && reason == "stopped"));
        for (key, value) in [
            ("target", Value::Null),
            ("source", json!("")),
            ("job_id", json!("")),
            ("payload", json!(["unexpected"])),
            (
                "payload",
                json!({"inner": [tagged("bytes", json!("YQ=="))]}),
            ),
            ("bridge", json!("unexpected")),
        ] {
            let mut invalid = request.clone();
            invalid["__data__"][key] = value;
            assert!(decoded(&invalid).is_none(), "{key}");
        }
    }

    #[test]
    fn emits_upstream_job_status_enum_and_rejects_invalid_response_data() {
        for (status, name) in [
            (JobStatus::Completed, "COMPLETED"),
            (JobStatus::Cancelled, "CANCELLED"),
            (JobStatus::Failed, "FAILED"),
            (JobStatus::Error, "ERROR"),
        ] {
            let raw = job_response("worker", "caller", "job-7", status, None).unwrap();
            assert!(matches!(decode(&raw), Some(Message::JobResponse {
                source, target, job_id, status: received, response: None
            }) if source == "worker" && target == "caller" && job_id == "job-7" && received == status));
            let encoded: Value = serde_json::from_slice(&raw).unwrap();
            assert_eq!(
                encoded,
                tagged(
                    "pipecat.bus.messages.BusJobResponseMessage",
                    json!({
                        "source": "worker", "target": "caller", "job_id": "job-7", "response": null,
                        "status": tagged("pipecat.pipeline.job_context.JobStatus", json!(name)),
                    })
                )
            );
        }
        for data in [
            tagged("bytes", json!("YQ==")),
            json!({"inner": [tagged("bytes", json!("YQ=="))]}),
            json!({"big": "x".repeat(LIMIT)}),
        ] {
            let Value::Object(object) = data else {
                unreachable!()
            };
            assert!(job_response(
                "worker",
                "caller",
                "job-7",
                JobStatus::Completed,
                Some(object)
            )
            .is_err());
        }
    }

    #[test]
    fn remote_job_requests_and_cancellations_preserve_addresses_and_payload() {
        let payload = Map::from_iter([("words".to_owned(), json!(["hello", "again"]))]);
        let raw = job_request(
            "caller",
            "worker",
            "job-9",
            "summary",
            Some(payload.clone()),
        )
        .unwrap();
        assert!(matches!(decode(&raw), Some(Message::JobRequest {
            source, target, job_id, job_name: Some(name), payload: Some(received)
        }) if source == "caller" && target == "worker" && job_id == "job-9" && name == "summary" && received == payload));
        let cancel = job_cancel("caller", "worker", "job-9", "timed out").unwrap();
        assert!(matches!(decode(&cancel), Some(Message::JobCancel {
            source, target, job_id, reason: Some(reason)
        }) if source == "caller" && target == "worker" && job_id == "job-9" && reason == "timed out"));
        let typed = Map::from_iter([("child".to_owned(), tagged("bytes", json!("YQ==")))]);
        assert!(job_request("caller", "worker", "j", "summary", Some(typed)).is_err());
        assert!(job_request("caller", "worker", "j", "", None).is_err());
        assert!(job_cancel("caller", "worker", "j", &"x".repeat(LIMIT)).is_err());
    }

    #[test]
    fn accepts_only_normal_job_responses_with_the_upstream_status_enum() {
        let good = tagged(
            JOB_RESPONSE,
            json!({
                "source":"worker", "target":"caller", "job_id":"id",
                "response":{"nested":[1]}, "status":tagged(JOB_STATUS,json!("COMPLETED"))
            }),
        );
        assert!(
            matches!(decoded(&good), Some(Message::JobResponse {response:Some(object),..}) if object["nested"] == json!([1]))
        );
        for (key, value) in [
            ("status", json!("COMPLETED")),
            ("status", tagged(JOB_STATUS, json!("failed"))),
            ("status", tagged("other.JobStatus", json!("COMPLETED"))),
            ("response", tagged("bytes", json!("YQ=="))),
            ("target", Value::Null),
        ] {
            let mut msg = good.clone();
            msg["__data__"][key] = value;
            assert!(decoded(&msg).is_none(), "{key}");
        }
        for kind in [
            "pipecat.bus.messages.BusJobResponseUrgentMessage",
            "pipecat.bus.messages.BusJobStreamDataMessage",
        ] {
            let mut msg = good.clone();
            msg["__type__"] = json!(kind);
            assert!(decoded(&msg).is_none());
        }
    }

    #[test]
    fn addressed_updates_and_update_requests_match_official_bus_envelopes() {
        let progress = Map::from_iter([("phase".into(), json!("started"))]);
        for (kind, urgent, update) in [
            (JOB_UPDATE, false, Some(progress)),
            (JOB_UPDATE_URGENT, true, None),
        ] {
            let expected = tagged(
                kind,
                json!({"source":"worker","target":"caller","job_id":"j","update":update}),
            );
            assert_eq!(
                serde_json::from_slice::<Value>(
                    &job_update("worker", "caller", "j", urgent, update.clone()).unwrap()
                )
                .unwrap(),
                expected
            );
            let mut python = expected;
            python["__data__"]["id"] = json!(12);
            python["__data__"]["name"] = json!("update#0");
            assert!(
                matches!(decoded(&python),Some(Message::JobUpdate { source, target, job_id, urgent:priority, update:data}) if source=="worker" && target=="caller" && job_id=="j" && priority==urgent && data==update)
            );
            for invalid in [
                json!(3),
                json!([1]),
                json!({"nested":[tagged("bytes",json!("YQ=="))]}),
            ] {
                python["__data__"]["update"] = invalid;
                assert!(decoded(&python).is_none());
            }
        }
        let raw = job_update_request("caller", "worker", "j").unwrap();
        let expected = tagged(
            JOB_UPDATE_REQUEST,
            json!({"source":"caller","target":"worker","job_id":"j"}),
        );
        assert_eq!(serde_json::from_slice::<Value>(&raw).unwrap(), expected);
        assert!(
            matches!(decoded(&expected),Some(Message::JobUpdateRequest {source,target,job_id}) if source=="caller" && target=="worker" && job_id=="j")
        );
        let mut extra = expected.clone();
        extra["__data__"]["update"] = json!(null);
        assert!(decoded(&extra).is_none());
        for unsupported in [
            "pipecat.bus.messages.BusJobStreamDataMessage",
            "pipecat.bus.messages.BusJobStreamStartMessage",
            "pipecat.bus.messages.BusJobUpdateRequestUrgentMessage",
        ] {
            let mut msg = expected.clone();
            msg["__type__"] = json!(unsupported);
            assert!(decoded(&msg).is_none());
        }
        let typed = Map::from_iter([("child".into(), tagged("bytes", json!("YQ==")))]);
        assert!(job_update("worker", "caller", "j", true, Some(typed)).is_err());
        assert!(job_update("worker", "caller", "", false, None).is_err());
        assert!(job_update_request("", "worker", "j").is_err());
        assert!(job_update_request("caller", "worker", &"x".repeat(LIMIT)).is_err());
    }

    #[test]
    fn addressed_python_text_round_trips_both_directions() {
        for (tag, expected) in [
            ("UPSTREAM", FrameDirection::Upstream),
            ("DOWNSTREAM", FrameDirection::Downstream),
        ] {
            let incoming = python_text(tag);
            let Some(Message::Frame {
                source,
                target,
                frame,
                direction,
            }) = decoded(&incoming)
            else {
                panic!("invalid Pipecat TextFrame");
            };
            let FrameEnum::Text(frame) = *frame else {
                panic!("expected plain text");
            };
            assert_eq!(source, "sender");
            assert_eq!(target, "receiver");
            assert_eq!(direction, expected);
            assert_eq!(frame.text, " Hei!");
            assert_eq!(frame.skip_tts, Some(false));
            assert!(frame.includes_inter_frame_spaces);
            assert!(!frame.append_to_context);
            assert_eq!(frame.pts(), Some(1024));
            assert_eq!(frame.metadata()["tags"], json!(["fi", "en"]));
            assert_eq!(frame.transport_source(), Some("mic"));
            assert_eq!(frame.transport_destination(), Some("left"));

            let raw = self::frame(&source, &target, &frame.into(), direction).unwrap();
            let outbound: Value = serde_json::from_slice(&raw).unwrap();
            let mut canonical = incoming;
            let outer = canonical["__data__"].as_object_mut().unwrap();
            outer.remove("id");
            outer.remove("name");
            let inner = outer["frame"]["__data__"].as_object_mut().unwrap();
            inner.remove("id");
            inner.remove("name");
            inner.remove("broadcast_sibling_id");
            assert_eq!(outbound, canonical);
        }
    }

    #[test]
    fn skips_unaddressed_frames_and_unsupported_messages() {
        for (key, value) in [
            ("bridge", json!("bridge-1")),
            ("target", Value::Null),
            ("source", json!("")),
            ("direction", tagged(DIRECTION, json!("SIDEWAYS"))),
            (
                "frame",
                tagged("pipecat.frames.frames.CancelFrame", json!({})),
            ),
        ] {
            let mut msg = python_text("DOWNSTREAM");
            msg["__data__"][key] = value;
            assert!(decoded(&msg).is_none(), "{key}");
        }
        let mut msg = python_text("UPSTREAM");
        msg["__type__"] = json!("pipecat.bus.messages.BusDeactivateWorkerMessage");
        assert!(decoded(&msg).is_none());
        let mut msg = python_text("UPSTREAM");
        msg["__data__"]["frame"]["__data__"]["interruptible"] = json!(false);
        assert!(decoded(&msg).is_none());
    }

    #[test]
    fn bounds_envelopes_and_rejects_typed_metadata() {
        let mut msg = python_text("UPSTREAM");
        let tagged_bytes = tagged("bytes", json!("YQ=="));
        msg["__data__"]["frame"]["__data__"]["metadata"]["nested"] = json!([tagged_bytes]);
        assert!(decoded(&msg).is_none());
        let mut frame: FrameEnum = TextFrame::new("text").into();
        frame
            .metadata_mut()
            .insert(String::from("nested"), json!([tagged_bytes]));
        assert!(self::frame("sender", "recipient", &frame, FrameDirection::Upstream).is_err());
        let frame = TextFrame::new("x".repeat(LIMIT)).into();
        assert!(self::frame("sender", "recipient", &frame, FrameDirection::Upstream).is_err());
        assert!(decode(&vec![b' '; LIMIT + 1]).is_none());
        assert!(snapshot("sender", vec![("x".repeat(LIMIT), true)]).is_err());
    }

    #[test]
    fn snapshot_replaces_a_runners_discovery_and_ready_identifies_the_source_worker() {
        let raw = snapshot(
            "runner",
            vec![("idle".into(), false), ("active".into(), true)],
        )
        .unwrap();
        let Some(Message::Snapshot { runner, workers }) = decode(&raw) else {
            panic!("invalid snapshot");
        };
        assert_eq!(runner, "runner");
        assert_eq!(workers, ["idle", "active"]);
        let mut registry: Value = serde_json::from_slice(&raw).unwrap();
        assert_eq!(
            registry["__data__"]["workers"][0]["__data__"]["active"],
            false
        );
        assert_eq!(
            registry["__data__"]["workers"][0]["__data__"]["bridged"],
            true
        );
        registry["__data__"]["source"] = json!("different");
        assert!(decoded(&registry).is_none());
        let ready = tagged(
            "pipecat.bus.messages.BusWorkerReadyMessage",
            json!({
                "id": 1, "name": "BusWorkerReadyMessage#0", "source": "child", "target": null, "runner": "runner",
                "parent": "parent", "active": false, "bridged": false, "started_at": 1700000000.1
            }),
        );
        assert!(
            matches!(decoded(&ready), Some(Message::Ready { runner, worker }) if runner == "runner" && worker == "child")
        );
    }

    #[test]
    fn registry_and_job_encoders_emit_pinned_bytes() {
        let text = |bytes: Vec<u8>| String::from_utf8(bytes).unwrap();
        let words = Map::from_iter([
            ("words".to_owned(), json!(["hello", "again"])),
            ("a".to_owned(), json!(1)),
        ]);
        let two = vec![("idle".into(), false), ("active".into(), true)];
        assert_eq!(
            text(snapshot("runner", two).unwrap()),
            r#"{"__data__":{"runner":"runner","source":"runner","target":null,"workers":[{"__data__":{"active":false,"bridged":true,"name":"idle","parent":null,"started_at":null},"__type__":"pipecat.registry.types.WorkerRegistryEntry"},{"__data__":{"active":true,"bridged":true,"name":"active","parent":null,"started_at":null},"__type__":"pipecat.registry.types.WorkerRegistryEntry"}]},"__type__":"pipecat.bus.messages.BusWorkerRegistryMessage"}"#
        );
        assert_eq!(
            text(snapshot("runner", vec![]).unwrap()),
            r#"{"__data__":{"runner":"runner","source":"runner","target":null,"workers":[]},"__type__":"pipecat.bus.messages.BusWorkerRegistryMessage"}"#
        );
        let request =
            |payload| text(job_request("caller", "worker", "job-9", "summary", payload).unwrap());
        assert_eq!(
            request(Some(words.clone())),
            r#"{"__data__":{"job_id":"job-9","job_name":"summary","payload":{"a":1,"words":["hello","again"]},"source":"caller","target":"worker"},"__type__":"pipecat.bus.messages.BusJobRequestMessage"}"#
        );
        assert_eq!(
            request(None),
            r#"{"__data__":{"job_id":"job-9","job_name":"summary","payload":null,"source":"caller","target":"worker"},"__type__":"pipecat.bus.messages.BusJobRequestMessage"}"#
        );
        assert_eq!(
            text(job_cancel("caller", "worker", "job-9", "timed out").unwrap()),
            r#"{"__data__":{"job_id":"job-9","reason":"timed out","source":"caller","target":"worker"},"__type__":"pipecat.bus.messages.BusJobCancelMessage"}"#
        );
        let update =
            |urgent, body| text(job_update("worker", "caller", "job-9", urgent, body).unwrap());
        assert_eq!(
            update(false, Some(words.clone())),
            r#"{"__data__":{"job_id":"job-9","source":"worker","target":"caller","update":{"a":1,"words":["hello","again"]}},"__type__":"pipecat.bus.messages.BusJobUpdateMessage"}"#
        );
        assert_eq!(
            update(true, None),
            r#"{"__data__":{"job_id":"job-9","source":"worker","target":"caller","update":null},"__type__":"pipecat.bus.messages.BusJobUpdateUrgentMessage"}"#
        );
        assert_eq!(
            text(job_update_request("caller", "worker", "job-9").unwrap()),
            r#"{"__data__":{"job_id":"job-9","source":"caller","target":"worker"},"__type__":"pipecat.bus.messages.BusJobUpdateRequestMessage"}"#
        );
        let response =
            |status, body| text(job_response("worker", "caller", "job-9", status, body).unwrap());
        assert_eq!(
            response(JobStatus::Completed, Some(words)),
            r#"{"__data__":{"job_id":"job-9","response":{"a":1,"words":["hello","again"]},"source":"worker","status":{"__data__":"COMPLETED","__type__":"pipecat.pipeline.job_context.JobStatus"},"target":"caller"},"__type__":"pipecat.bus.messages.BusJobResponseMessage"}"#
        );
        assert_eq!(
            response(JobStatus::Error, None),
            r#"{"__data__":{"job_id":"job-9","response":null,"source":"worker","status":{"__data__":"ERROR","__type__":"pipecat.pipeline.job_context.JobStatus"},"target":"caller"},"__type__":"pipecat.bus.messages.BusJobResponseMessage"}"#
        );
    }
}
