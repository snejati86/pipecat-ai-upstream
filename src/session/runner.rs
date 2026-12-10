// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! Local development routes for Pipecat network transports.

#[cfg(feature = "smallwebrtc")]
mod smallwebrtc;
#[cfg(feature = "smallwebrtc")]
pub use smallwebrtc::{smallwebrtc_router, smallwebrtc_router_with_rtvi, SmallWebRtcSessionInfo};

use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use axum::extract::ws::{Message, WebSocketUpgrade};
use axum::routing::get;
use axum::{Json, Router};
use futures_util::{Sink, Stream};
use serde_json::json;
use tokio::task::JoinSet;
use tokio_util::sync::{CancellationToken, WaitForCancellationFutureOwned};

use super::websocket::{run_session, Payload, RtviOptions, RtviSessionOptions, WireMessage};
use super::SessionParams;
use crate::processors::Processor;
use crate::serializers::upstream_protobuf::UpstreamProtobufFrameSerializer;

/// How long a session may take to close after the runner shuts down.
const SHUTDOWN_GRACE: Duration = Duration::from_secs(5);

/// The sessions a runner has started. They are aborted once the runner's
/// router and every clone of this handle have been dropped.
#[derive(Clone, Default)]
pub struct RunnerSessions(Arc<SessionSet>);

#[derive(Default)]
struct SessionSet {
    cancel: CancellationToken,
    tasks: Mutex<JoinSet<()>>,
}

impl RunnerSessions {
    /// Refuse new sessions, close the ones in flight and wait until their
    /// pipelines have shut down. A session that has not closed within five
    /// seconds is aborted.
    pub async fn shutdown(&self) {
        self.shutdown_within(SHUTDOWN_GRACE).await;
    }

    async fn shutdown_within(&self, grace: Duration) {
        self.0.cancel.cancel();
        let mut tasks = std::mem::take(&mut *self.0.tasks.lock().unwrap());
        let closed = tokio::time::timeout(grace, async {
            while let Some(session) = tasks.join_next().await {
                if let Err(err) = session {
                    tracing::warn!(%err, "Runner session did not finish cleanly");
                }
            }
        })
        .await;
        if closed.is_err() {
            tracing::warn!(
                sessions = tasks.len(),
                "Aborting runner sessions that did not close"
            );
            tasks.shutdown().await;
        }
    }

    /// The number of sessions that have not finished.
    pub fn active(&self) -> usize {
        let mut tasks = self.0.tasks.lock().unwrap();
        Self::reap(&mut tasks);
        tasks.len()
    }

    /// Run a session until it ends or the runner shuts down. The session
    /// should end promptly once `cancelled` resolves.
    fn spawn<F>(&self, session: impl FnOnce(WaitForCancellationFutureOwned) -> F)
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let mut tasks = self.0.tasks.lock().unwrap();
        Self::reap(&mut tasks);
        if !self.0.cancel.is_cancelled() {
            tasks.spawn(session(self.0.cancel.clone().cancelled_owned()));
        }
    }

    fn reap(tasks: &mut JoinSet<()>) {
        while let Some(session) = tasks.try_join_next() {
            if let Err(err) = session {
                tracing::warn!(%err, "Runner session did not finish cleanly");
            }
        }
    }
}

/// A client connection that reads as closed once the runner shuts down, so
/// the session ends through its ordinary disconnect path.
struct UntilShutdown<S> {
    socket: S,
    shutdown: Pin<Box<WaitForCancellationFutureOwned>>,
    ended: bool,
}

impl<S: Stream + Unpin> Stream for UntilShutdown<S> {
    type Item = S::Item;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.ended || self.shutdown.as_mut().poll(cx).is_ready() {
            self.ended = true;
            return Poll::Ready(None);
        }
        Pin::new(&mut self.socket).poll_next(cx)
    }
}

impl<S: Sink<M> + Unpin, M> Sink<M> for UntilShutdown<S> {
    type Error = S::Error;

    fn poll_ready(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), S::Error>> {
        Pin::new(&mut self.socket).poll_ready(cx)
    }

    fn start_send(mut self: Pin<&mut Self>, item: M) -> Result<(), S::Error> {
        Pin::new(&mut self.socket).start_send(item)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), S::Error>> {
        Pin::new(&mut self.socket).poll_flush(cx)
    }

    fn poll_close(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), S::Error>> {
        Pin::new(&mut self.socket).poll_close(cx)
    }
}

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
/// application dispatch of raw file envelopes. Its sessions are aborted when
/// the router is dropped.
pub fn websocket_router_with_options<F>(
    factory: F,
    options: impl Into<RtviSessionOptions>,
) -> Router
where
    F: Fn() -> (Vec<Box<dyn Processor>>, SessionParams) + Send + Sync + 'static,
{
    websocket_router_with_sessions(factory, options).0
}

/// Build a WebSocket runner together with the handle that shuts its sessions
/// down, for servers that stop gracefully.
///
/// ```no_run
/// # #[tokio::main]
/// # async fn main() -> std::io::Result<()> {
/// use pipecat::session::{runner::websocket_router_with_sessions, SessionParams};
/// use pipecat::session::websocket::RtviOptions;
/// let (app, sessions) = websocket_router_with_sessions(
///     || (vec![], SessionParams::default()),
///     RtviOptions::default(),
/// );
/// let listener = tokio::net::TcpListener::bind(("127.0.0.1", 7860)).await?;
/// axum::serve(listener, app)
///     .with_graceful_shutdown(async { tokio::signal::ctrl_c().await.ok(); })
///     .await?;
/// sessions.shutdown().await;
/// # Ok(())
/// # }
/// ```
pub fn websocket_router_with_sessions<F>(
    factory: F,
    options: impl Into<RtviSessionOptions>,
) -> (Router, RunnerSessions)
where
    F: Fn() -> (Vec<Box<dyn Processor>>, SessionParams) + Send + Sync + 'static,
{
    let options = options.into();
    let factory = Arc::new(factory);
    let sessions = RunnerSessions::default();
    let started = sessions.clone();
    let router = Router::new()
        .route(
            "/status",
            get(|| async { Json(json!({"status": "ready", "transports": ["websocket"]})) }),
        )
        .route(
            "/ws-client",
            get(move |upgrade: WebSocketUpgrade| async move {
                upgrade.on_upgrade(move |socket| async move {
                    started.spawn(|shutdown| async move {
                        let (processors, params) = factory();
                        let socket = UntilShutdown {
                            socket,
                            shutdown: Box::pin(shutdown),
                            ended: false,
                        };
                        if let Err(err) = run_session(
                            socket,
                            UpstreamProtobufFrameSerializer::new(),
                            processors,
                            params,
                            Some(options),
                        )
                        .await
                        {
                            tracing::warn!(%err, "WebSocket session ended with an error");
                        }
                    });
                })
            }),
        );
    (router, sessions)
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

#[cfg(test)]
mod tests {
    use futures_util::{SinkExt, StreamExt};
    use tokio::time::timeout;
    use tokio_tungstenite::{connect_async, tungstenite};

    use super::*;
    use crate::frames::{FrameEnum, OutputTransportMessageFrame};
    use crate::serializers::{FrameSerializer, SerializedFrame};

    #[tokio::test]
    async fn shutdown_ends_in_flight_sessions_and_refuses_new_ones() {
        let (router, sessions) = websocket_router_with_sessions(
            || (vec![], SessionParams::default()),
            RtviOptions::default(),
        );
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .unwrap();
        let url = format!("ws://{}/ws-client", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });

        timeout(Duration::from_secs(10), async {
            let (mut client, _) = connect_async(&url).await.unwrap();
            let codec = UpstreamProtobufFrameSerializer::new();
            let ready = OutputTransportMessageFrame::new(json!({
                "label": "rtvi-ai", "type": "client-ready", "id": "1", "data": {"version": "2.4.0"}
            }));
            let Some(SerializedFrame::Binary(bytes)) = codec.serialize(&ready.into()) else {
                panic!("RTVI request must be binary");
            };
            client
                .send(tungstenite::Message::Binary(bytes))
                .await
                .unwrap();
            let reply = client.next().await.unwrap().unwrap();
            assert!(matches!(
                codec.deserialize(&reply.into_data()),
                Some(FrameEnum::InputTransportMessage(reply)) if reply.message["type"] == "bot-ready"
            ));
            assert_eq!(sessions.active(), 1);

            // The client stays connected and silent, so only the runner can end the session.
            sessions.shutdown().await;
            assert_eq!(sessions.active(), 0);
            assert!(matches!(
                client.next().await,
                Some(Ok(tungstenite::Message::Close(_)))
            ));

            let (mut late, _) = connect_async(&url).await.unwrap();
            assert!(!matches!(late.next().await, Some(Ok(message)) if message.is_binary()));
            assert_eq!(sessions.active(), 0);
        })
        .await
        .expect("runner shutdown must not wait for the client");
        server.abort();
    }

    #[tokio::test]
    async fn shutdown_aborts_a_session_that_does_not_close() {
        let sessions = RunnerSessions::default();
        let (held, released) = tokio::sync::oneshot::channel::<()>();
        sessions.spawn(|_shutdown| async move {
            let _held = held;
            std::future::pending::<()>().await;
        });
        assert_eq!(sessions.active(), 1);
        timeout(
            Duration::from_secs(5),
            sessions.shutdown_within(Duration::from_millis(20)),
        )
        .await
        .unwrap();
        assert_eq!(sessions.active(), 0);
        // The session's state was dropped rather than leaked.
        assert!(released.await.is_err());
    }
}
