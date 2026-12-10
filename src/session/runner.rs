// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! Local development routes for Pipecat network transports.

#[cfg(feature = "smallwebrtc")]
mod smallwebrtc;
#[cfg(feature = "smallwebrtc")]
pub use smallwebrtc::{
    smallwebrtc_router, smallwebrtc_router_with_rtvi, SmallWebRtcRunner, SmallWebRtcSessionInfo,
};

use std::sync::Arc;

use axum::extract::ws::{Message, WebSocketUpgrade};
use axum::routing::get;
use axum::{Json, Router};
use serde_json::json;

use super::websocket::{run_session, Payload, RtviOptions, RtviSessionOptions, WireMessage};
use super::SessionParams;
use crate::processors::Processor;
use crate::serializers::upstream_protobuf::UpstreamProtobufFrameSerializer;

/// Build an Axum router with `GET /status` and an RTVI WebSocket at `/ws-client`.
/// The factory constructs fresh processors and settings after each successful
/// upgrade. The caller owns the listener and can add middleware to the router.
///
/// ```no_run
/// # #[tokio::main]
/// # async fn main() -> std::io::Result<()> {
/// use pipecat::session::{runner::websocket_router, SessionParams};
/// let app = websocket_router(|| (vec![], SessionParams::default()));
/// let listener = tokio::net::TcpListener::bind(("127.0.0.1", 7860)).await?;
/// axum::serve(listener, app).await
/// # }
/// ```
pub fn websocket_router<F>(factory: F) -> Router
where
    F: Fn() -> (Vec<Box<dyn Processor>>, SessionParams) + Send + Sync + 'static,
{
    websocket_router_with_options(factory, RtviOptions::default())
}

/// Build a WebSocket runner with explicit RTVI session options, including
/// application dispatch of raw file envelopes.
pub fn websocket_router_with_options<F>(
    factory: F,
    options: impl Into<RtviSessionOptions>,
) -> Router
where
    F: Fn() -> (Vec<Box<dyn Processor>>, SessionParams) + Send + Sync + 'static,
{
    let options = options.into();
    let factory = Arc::new(factory);
    Router::new()
        .route(
            "/status",
            get(|| async { Json(json!({"status": "ready", "transports": ["websocket"]})) }),
        )
        .route(
            "/ws-client",
            get(move |upgrade: WebSocketUpgrade| async move {
                upgrade.on_upgrade(move |socket| async move {
                    let (processors, params) = factory();
                    if let Err(err) = run_session(
                        socket,
                        UpstreamProtobufFrameSerializer::new(),
                        processors,
                        params,
                        Some(options),
                    )
                    .await
                    {
                        tracing::debug!(%err, "WebSocket development session ended with an error");
                    }
                })
            }),
        )
}

impl WireMessage for Message {
    fn payload(&self) -> Payload<'_> {
        match self {
            Self::Text(text) => Payload::Data(text.as_bytes()),
            Self::Binary(bytes) => Payload::Data(bytes),
            Self::Close(_) => Payload::Close,
            _ => Payload::Control,
        }
    }
}
