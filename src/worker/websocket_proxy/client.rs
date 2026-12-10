// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use std::time::Duration;

use tokio::{
    sync::{mpsc, watch},
    task::JoinHandle,
    time::timeout,
};
use tokio_tungstenite::{connect_async_with_config, tungstenite::client::IntoClientRequest};
use tokio_util::sync::CancellationToken;

use super::{
    bus_text, BusBridgeProcessor, DirectedFrame, ProxyError, ProxyRoute, Registry,
    WebSocketProxyServer, WorkerBus,
};
use crate::worker::WorkerReadyData;

#[derive(Clone)]
pub(super) enum Connection {
    Inactive,
    Connected,
    Ready(WorkerReadyData),
}

/// An initially inactive connection between one local bridge and one remote worker.
/// Activate it after installing its bridge in the local worker. Each activation
/// uses a fresh socket and outbound mailbox. Peer closure clears readiness.
pub struct WebSocketProxyClient {
    route: ProxyRoute,
    outgoing: watch::Sender<Option<mpsc::Sender<DirectedFrame>>>,
    state: watch::Sender<Connection>,
    stop: CancellationToken,
    task: Option<JoinHandle<Result<(), ProxyError>>>,
}

impl WorkerBus {
    /// Create a client and its local pipeline bridge. Outbound text processed
    /// while disconnected is discarded. Other frame types stay in the pipeline.
    pub fn websocket_text_proxy_client(
        &self,
        proxy: &str,
        local_worker: &str,
        remote_worker: &str,
    ) -> Result<(BusBridgeProcessor, WebSocketProxyClient), ProxyError> {
        self.make_proxy_client(
            proxy,
            local_worker,
            remote_worker,
            bus_text::keep_local_for_text,
        )
    }

    /// Bridge plain text and streaming LLM response boundaries and tokens.
    pub fn websocket_llm_proxy_client(
        &self,
        proxy: &str,
        local_worker: &str,
        remote_worker: &str,
    ) -> Result<(BusBridgeProcessor, WebSocketProxyClient), ProxyError> {
        self.make_proxy_client(proxy, local_worker, remote_worker, bus_text::keep_local)
    }

    fn make_proxy_client(
        &self,
        proxy: &str,
        local_worker: &str,
        remote_worker: &str,
        keep_local: fn(&crate::frames::FrameEnum) -> bool,
    ) -> Result<(BusBridgeProcessor, WebSocketProxyClient), ProxyError> {
        let (route, incoming) = ProxyRoute::new(proxy, local_worker, remote_worker, keep_local)?;
        let (outgoing, active) = watch::channel(None);
        let bridge =
            BusBridgeProcessor::routed_endpoint(self, local_worker, proxy, active, incoming)
                .with_local_frames(keep_local);
        Ok((
            bridge,
            WebSocketProxyClient {
                route,
                outgoing,
                state: watch::channel(Connection::Inactive).0,
                stop: CancellationToken::new(),
                task: None,
            },
        ))
    }
}

impl WebSocketProxyClient {
    /// Open a ws/wss connection with a ten-second handshake deadline. Pass a
    /// URL or a complete WebSocket handshake request to include custom headers.
    /// A peer disconnect requires another explicit activation.
    pub async fn activate(
        &mut self,
        request: impl IntoClientRequest + Unpin,
    ) -> Result<(), ProxyError> {
        if let Some(task) = &self.task {
            if !task.is_finished() && !matches!(*self.state.borrow(), Connection::Inactive) {
                return Err(ProxyError::AlreadyActive);
            }
            if let Err(error) = self.shutdown().await {
                tracing::debug!(%error, "previous WebSocket worker proxy connection ended");
            }
        }
        let connect =
            connect_async_with_config(request, Some(WebSocketProxyServer::socket_config()), false);
        let (socket, _) = tokio::select! {
            biased;
            _ = self.route.inbound.closed() => return Err(ProxyError::BridgeClosed),
            result = timeout(Duration::from_secs(10), connect) => {
                result.map_err(|_| ProxyError::HandshakeTimeout)??
            }
        };
        let (sender, outbound) = mpsc::channel(64);
        self.stop = CancellationToken::new();
        let stop = self.stop.clone();
        let route = self.route.clone();
        let state = self.state.clone();
        let outgoing = self.outgoing.clone();
        state.send_replace(Connection::Connected);
        outgoing.send_replace(Some(sender));
        self.task = Some(tokio::spawn(async move {
            let result = route
                .run(socket, stop, outbound, Registry::Discover(&state))
                .await;
            outgoing.send_replace(None);
            state.send_replace(Connection::Inactive);
            result
        }));
        Ok(())
    }

    /// The configured remote worker's identity from the current connection.
    pub fn ready_worker(&self) -> Option<WorkerReadyData> {
        match &*self.state.borrow() {
            Connection::Ready(worker) => Some(worker.clone()),
            _ => None,
        }
    }

    /// Wait for the official registry on an activated connection. Returns an
    /// error if the connection closes before the configured worker is ready.
    pub async fn wait_for_worker(&self) -> Result<WorkerReadyData, ProxyError> {
        let mut state = self.state.subscribe();
        loop {
            match &*state.borrow_and_update() {
                Connection::Ready(worker) => return Ok(worker.clone()),
                Connection::Inactive => return Err(ProxyError::Inactive),
                Connection::Connected => {}
            }
            state.changed().await.map_err(|_| ProxyError::Closed)?;
        }
    }

    /// Close this connection, withdraw its readiness, and reap the socket task.
    /// The same client can be activated again while its local bridge exists.
    pub async fn shutdown(&mut self) -> Result<(), ProxyError> {
        self.outgoing.send_replace(None);
        self.stop.cancel();
        if let Some(task) = self.task.as_mut() {
            let result = task.await;
            self.task = None;
            self.state.send_replace(Connection::Inactive);
            result??;
        }
        Ok(())
    }
}

impl Drop for WebSocketProxyClient {
    fn drop(&mut self) {
        self.outgoing.send_replace(None);
        self.stop.cancel();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        frames::TextFrame, pipeline::ChannelPipeline, processors::FrameDirection,
        worker::WorkerOptions,
    };
    use futures_util::{SinkExt, StreamExt};
    use tokio::{net::TcpListener, sync::oneshot};
    use tokio_tungstenite::{accept_async, tungstenite::Message};

    type TestError = Box<dyn std::error::Error + Send + Sync>;

    #[tokio::test]
    async fn inactive_text_is_not_replayed_and_peer_close_clears_discovery() -> Result<(), TestError>
    {
        timeout(Duration::from_secs(10), async {
            let bus = WorkerBus::new("local-runner");
            let (bridge, mut client) =
                bus.websocket_text_proxy_client("local-proxy", "local", "remote")?;
            let mut worker = bus.start(
                "local",
                ChannelPipeline::new(vec![Box::new(bridge)]),
                WorkerOptions::default(),
            )?;
            worker.wait_ready().await?;
            assert!(matches!(
                client.wait_for_worker().await,
                Err(ProxyError::Inactive)
            ));
            for _ in 0..70 {
                bus.queue_frame(
                    "local",
                    TextFrame::new("old").into(),
                    FrameDirection::Downstream,
                )
                .await?;
            }
            bus.flush("local", Duration::from_secs(3)).await?;
            let listener = TcpListener::bind(("127.0.0.1", 0)).await?;
            let url = format!("ws://{}", listener.local_addr()?);
            let (release, proceed) = oneshot::channel();
            let (checked, waiting) = oneshot::channel();
            let peer = tokio::spawn(async move {
                let (stream, _) = listener.accept().await?;
                let mut socket = accept_async(stream).await?;
                let unaddressed = bus_text::proxy_registry("wrong-proxy", "wrong-runner", "other")?;
                socket.send(Message::Binary(unaddressed)).await?;
                checked.send(()).unwrap();
                proceed.await?;
                let ready = bus_text::proxy_registry("remote-proxy", "remote-runner", "remote")?;
                socket
                    .send(Message::Text(String::from_utf8(ready)?))
                    .await?;
                let data = socket.next().await.unwrap()?.into_data();
                let (source, target, crate::frames::FrameEnum::Text(text), direction) =
                    bus_text::decode(&data).unwrap()
                else {
                    panic!("expected text")
                };
                assert_eq!(
                    (
                        source.as_str(),
                        target.as_str(),
                        text.text.as_str(),
                        direction
                    ),
                    ("local", "remote", "current", FrameDirection::Upstream)
                );
                socket.close(None).await?;
                assert!(matches!(
                    socket.next().await.transpose()?,
                    None | Some(Message::Close(_))
                ));
                Ok::<_, TestError>(listener)
            });
            client.activate(url.as_str()).await?;
            assert!(matches!(
                client.activate(url.as_str()).await,
                Err(ProxyError::AlreadyActive)
            ));
            waiting.await?;
            assert!(timeout(Duration::from_millis(20), client.wait_for_worker())
                .await
                .is_err());
            release.send(()).unwrap();
            assert_eq!(client.wait_for_worker().await?.runner, "remote-runner");
            bus.queue_frame(
                "local",
                TextFrame::new("current").into(),
                FrameDirection::Upstream,
            )
            .await?;
            let listener = peer.await??;
            let mut state = client.state.subscribe();
            state
                .wait_for(|s| matches!(s, Connection::Inactive))
                .await?;
            assert!(client.ready_worker().is_none());
            assert!(timeout(Duration::from_millis(20), listener.accept())
                .await
                .is_err());
            client.shutdown().await?;
            bus.end("local").await?;
            worker.join().await?;
            Ok(())
        })
        .await?
    }

    #[tokio::test]
    async fn ending_local_worker_closes_socket_before_remote_readiness() -> Result<(), TestError> {
        timeout(Duration::from_secs(10), async {
            let bus = WorkerBus::default();
            let (bridge, mut client) =
                bus.websocket_text_proxy_client("proxy", "local", "remote")?;
            let mut worker = bus.start(
                "local",
                ChannelPipeline::new(vec![Box::new(bridge)]),
                WorkerOptions::default(),
            )?;
            worker.wait_ready().await?;
            let listener = TcpListener::bind(("127.0.0.1", 0)).await?;
            let url = format!("ws://{}", listener.local_addr()?);
            let peer = tokio::spawn(async move {
                let (stream, _) = listener.accept().await?;
                let mut socket = accept_async(stream).await?;
                assert!(matches!(
                    socket.next().await.transpose()?,
                    Some(Message::Close(_))
                ));
                Ok::<_, TestError>(())
            });
            client.activate(url.as_str()).await?;
            bus.end("local").await?;
            worker.join().await?;
            assert!(matches!(
                client.wait_for_worker().await,
                Err(ProxyError::Inactive)
            ));
            client.shutdown().await?;
            peer.await??;
            assert!(matches!(
                client.activate(url.as_str()).await,
                Err(ProxyError::BridgeClosed)
            ));
            Ok(())
        })
        .await?
    }
}
