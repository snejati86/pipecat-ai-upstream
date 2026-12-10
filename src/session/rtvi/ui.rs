// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::messages::ServerMessage;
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
        ServerMessage::UiCommand(&self).into_frame()
    }
}

/// How one worker's job in a UI job group ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RtviUiJobStatus {
    Completed,
    Cancelled,
    Error,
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
        status: RtviUiJobStatus,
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
        ServerMessage::UiJobGroup(&self).into_frame()
    }
}

#[derive(Deserialize)]
pub(super) struct EventData {
    event: String,
    payload: Option<Value>,
}

#[derive(Deserialize)]
pub(super) struct SnapshotData {
    tree: Box<RtviA11ySnapshot>,
}

#[derive(Deserialize)]
pub(super) struct CancelData {
    job_id: String,
    reason: Option<String>,
}

/// A decoded request from the client's UI.
pub(super) enum UiRequest {
    Event(EventData),
    Snapshot(SnapshotData),
    CancelJobGroup(CancelData),
}

impl UiRequest {
    /// Build the typed frame, keeping the identity and addressing of the
    /// transport frame the request arrived in.
    pub(super) fn into_frame(self, msg_id: String, fields: FrameFields) -> FrameEnum {
        match self {
            Self::Event(EventData { event, payload }) => RtviUiEventFrame {
                fields,
                msg_id,
                event,
                payload,
            }
            .into(),
            Self::Snapshot(SnapshotData { tree }) => RtviUiSnapshotFrame {
                fields,
                msg_id,
                tree,
            }
            .into(),
            Self::CancelJobGroup(CancelData { job_id, reason }) => RtviUiCancelJobGroupFrame {
                fields,
                msg_id,
                job_id,
                reason,
            }
            .into(),
        }
    }
}
