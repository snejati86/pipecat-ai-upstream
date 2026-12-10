// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! Telnyx WebSocket handshake for [`TelephonySession`].

use std::collections::HashMap;

use axum::extract::ws::WebSocket;

use crate::serializers::telnyx::{TelnyxFrameSerializer, TelnyxParams};

use super::{handshake, TelephonyError, TelephonyMetadata, TelephonySession};

impl TelephonySession {
    /// Accept a Telnyx Media Streaming WebSocket connection.
    ///
    /// Reads the "start" handshake message from Telnyx through a
    /// [`TelnyxFrameSerializer`], which learns the `stream_id` from it and
    /// then serves the session.
    ///
    /// # Errors
    ///
    /// Returns [`TelephonyError`] if the handshake times out, the connection
    /// closes, or the start message is not received.
    pub async fn telnyx(mut socket: WebSocket, sample_rate: u32) -> Result<Self, TelephonyError> {
        let mut serializer = TelnyxFrameSerializer::awaiting_start(TelnyxParams {
            sample_rate,
            ..TelnyxParams::default()
        });
        let stream_id = handshake(&mut socket, &mut serializer, 3, |s| s.stream_id()).await?;
        tracing::info!(%stream_id, "Telnyx: stream started");

        Ok(TelephonySession {
            socket,
            serializer: Box::new(serializer),
            metadata: TelephonyMetadata {
                provider: "telnyx",
                stream_id,
                custom_params: HashMap::new(),
            },
        })
    }
}
