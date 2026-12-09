// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use super::LABEL;
use crate::frames::{
    FrameEnum, FrameFields, OutputTransportMessageUrgentFrame, RtviA11ySnapshot,
    RtviUiCancelJobGroupFrame, RtviUiEventFrame, RtviUiSnapshotFrame,
};

/// An application command sent to the RTVI client.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RtviUiCommand {
    pub command: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub payload: Option<Value>,
}

impl RtviUiCommand {
    /// Build a priority transport frame. A transport that supports addressing
    /// can use the frame's destination to send it to a specific participant.
    pub fn into_frame(self) -> OutputTransportMessageUrgentFrame {
        OutputTransportMessageUrgentFrame::new(
            json!({"label": LABEL, "type": "ui-command", "data": self}),
        )
    }
}

/// The four client-facing phases of an RTVI UI job group. `at` is the event
/// timestamp in Unix milliseconds.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum RtviUiJobGroup {
    GroupStarted {
        job_id: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        workers: Option<Vec<String>>,
        #[serde(skip_serializing_if = "Option::is_none")]
        label: Option<String>,
        cancellable: bool,
        at: i64,
    },
    JobUpdate {
        job_id: String,
        worker_name: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        data: Option<Value>,
        at: i64,
    },
    JobCompleted {
        job_id: String,
        worker_name: String,
        status: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        response: Option<Value>,
        at: i64,
    },
    GroupCompleted {
        job_id: String,
        at: i64,
    },
}

impl RtviUiJobGroup {
    pub fn into_frame(self) -> OutputTransportMessageUrgentFrame {
        OutputTransportMessageUrgentFrame::new(
            json!({"label": LABEL, "type": "ui-job-group", "data": self}),
        )
    }
}

#[derive(Deserialize)]
struct EventData {
    event: String,
    payload: Option<Value>,
}

#[derive(Deserialize)]
struct SnapshotData {
    tree: Box<RtviA11ySnapshot>,
}

#[derive(Deserialize)]
struct CancelData {
    job_id: String,
    reason: Option<String>,
}

pub(super) fn input_frame(
    kind: &str,
    msg_id: String,
    data: Value,
    fields: FrameFields,
) -> Result<FrameEnum, serde_json::Error> {
    match kind {
        "ui-event" => {
            let EventData { event, payload } = serde_json::from_value(data)?;
            Ok(RtviUiEventFrame {
                fields,
                msg_id,
                event,
                payload,
            }
            .into())
        }
        "ui-snapshot" => {
            let SnapshotData { tree } = serde_json::from_value(data)?;
            Ok(RtviUiSnapshotFrame {
                fields,
                msg_id,
                tree,
            }
            .into())
        }
        "ui-cancel-job-group" => {
            let CancelData { job_id, reason } = serde_json::from_value(data)?;
            Ok(RtviUiCancelJobGroupFrame {
                fields,
                msg_id,
                job_id,
                reason,
            }
            .into())
        }
        _ => unreachable!("only inbound UI message types enter this parser"),
    }
}
