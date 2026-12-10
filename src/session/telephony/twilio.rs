// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! Twilio WebSocket handshake for [`TelephonySession`].

use axum::extract::ws::WebSocket;

use crate::serializers::twilio::TwilioFrameSerializer;

use super::{handshake, TelephonyError, TelephonyMetadata, TelephonySession};

impl TelephonySession {
    /// Accept a Twilio Media Streams WebSocket connection.
    ///
    /// Reads the "connected" and "start" handshake messages from Twilio
    /// through a [`TwilioFrameSerializer`], which learns the `streamSid` and
    /// custom parameters from them and then serves the session.
    ///
    /// # Errors
    ///
    /// Returns [`TelephonyError`] if the handshake times out, the connection
    /// closes, or the expected messages are not received.
    pub async fn twilio(mut socket: WebSocket, sample_rate: u32) -> Result<Self, TelephonyError> {
        let mut serializer = TwilioFrameSerializer::new(sample_rate);
        let stream_id =
            handshake(&mut socket, &mut serializer, 2, |s| s.stream_sid.as_deref()).await?;
        tracing::info!(%stream_id, "Twilio: stream started");

        Ok(TelephonySession {
            socket,
            metadata: TelephonyMetadata {
                provider: "twilio",
                stream_id,
                custom_params: serializer.custom_parameters.clone(),
            },
            serializer: Box::new(serializer),
        })
    }
}
