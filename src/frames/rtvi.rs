// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use std::{collections::HashMap, fmt};

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use super::{empty_metadata, Frame, FrameFields, SystemFrameMarker, TransportInfo};

/// An element in a client accessibility tree. Platform-specific fields are retained.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RtviA11yNode {
    #[serde(rename = "ref")]
    pub reference: String,
    pub role: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub value: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub state: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub level: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub colcount: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rowcount: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub children: Option<Vec<Self>>,
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

/// The client's selected text and its optional offsets within the element.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RtviA11ySelection {
    #[serde(rename = "ref")]
    pub reference: String,
    pub text: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub start_offset: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub end_offset: Option<i64>,
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

/// Client accessibility state and its capture time in Unix milliseconds.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RtviA11ySnapshot {
    pub root: RtviA11yNode,
    pub captured_at: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub selection: Option<RtviA11ySelection>,
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

/// An application-defined UI event sent by an RTVI client.
#[derive(Debug, Clone)]
pub struct RtviUiEventFrame {
    pub fields: FrameFields,
    pub msg_id: String,
    pub event: String,
    pub payload: Option<Value>,
}

/// A client accessibility-tree snapshot sent over RTVI.
#[derive(Debug, Clone)]
pub struct RtviUiSnapshotFrame {
    pub fields: FrameFields,
    pub msg_id: String,
    pub tree: Box<RtviA11ySnapshot>,
}

/// An RTVI client's request to cancel an application job group. The receiving
/// application decides whether the client may cancel the named group.
#[derive(Debug, Clone)]
pub struct RtviUiCancelJobGroupFrame {
    pub fields: FrameFields,
    pub msg_id: String,
    pub job_id: String,
    pub reason: Option<String>,
}

/// Information about a flow entering a node in RTVI 2.4.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RtviFlowNode {
    pub node: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub previous_node: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub function: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub metadata: Option<Map<String, Value>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub function_metadata: Option<Map<String, Value>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub parent: Option<String>,
}

/// Report a flow transition to clients that negotiated RTVI 2.4 or later.
#[derive(Debug, Clone)]
pub struct RtviFlowNodeEnteredFrame {
    pub fields: FrameFields,
    pub data: Box<RtviFlowNode>,
}

impl RtviFlowNodeEnteredFrame {
    pub fn new(data: RtviFlowNode) -> Self {
        Self {
            fields: FrameFields::new(),
            data: Box::new(data),
        }
    }
}

impl_frame_display_simple!(RtviUiEventFrame);
impl_frame_display_simple!(RtviUiSnapshotFrame);
impl_frame_display_simple!(RtviUiCancelJobGroupFrame);
impl_frame_display_simple!(RtviFlowNodeEnteredFrame);
impl_system_frame!(RtviUiEventFrame);
impl_system_frame!(RtviUiSnapshotFrame);
impl_system_frame!(RtviUiCancelJobGroupFrame);
impl_system_frame!(RtviFlowNodeEnteredFrame);
