// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! Frame serialization for WebSocket transport protocols.

pub mod exotel;
pub mod genesys;
pub mod json;
pub mod plivo;
pub mod protobuf;
pub mod telnyx;
pub mod twilio;
pub mod upstream_protobuf;
pub mod vonage;

use crate::frames::FrameEnum;

/// Serialized frame data - either text or binary.
pub enum SerializedFrame {
    Text(String),
    Binary(Vec<u8>),
}

/// Base trait for frame serializers.
///
/// Both `serialize` and `deserialize` work with `FrameEnum`, the pipeline's
/// canonical frame representation. Serializers use pattern matching for
/// exhaustive, type-safe frame handling.
pub trait FrameSerializer: Send + Sync {
    /// Check if a frame should be ignored during serialization.
    fn should_ignore_frame(&self, _frame: &FrameEnum) -> bool {
        false
    }

    /// Setup the serializer with start frame parameters.
    fn setup(&mut self) {}

    /// Serialize a frame to wire format.
    fn serialize(&self, frame: &FrameEnum) -> Option<SerializedFrame>;

    /// Deserialize wire data to a frame.
    fn deserialize(&self, data: &[u8]) -> Option<FrameEnum>;
}
