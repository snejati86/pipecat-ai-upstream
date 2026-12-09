// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! Addressed Pipecat 1.18 worker-bus text over WebSockets.

mod client;
use client::Connection;
pub use client::WebSocketProxyClient;

use std::{io, time::Duration};

use futures_util::{SinkExt, StreamExt};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    sync::{mpsc, watch},
    time::timeout,
};
use tokio_tungstenite::{
    tungstenite::{protocol::WebSocketConfig, Error, Message},
    WebSocketStream,
};
use tokio_util::sync::CancellationToken;

use super::{bus_text, BusBridgeProcessor, WorkerBus};
use crate::pipeline::DirectedFrame;

/// One accepted connection, paired with a bridge in the named local worker's
/// pipeline. The application owns the WebSocket upgrade and authentication.
pub struct WebSocketProxyServer {
    bus: WorkerBus,
    proxy: String,
    route: ProxyRoute,
    outbound: mpsc::Receiver<DirectedFrame>,
}

#[derive(Clone)]
struct ProxyRoute {
    local: String,
    remote: String,
    inbound: mpsc::Sender<DirectedFrame>,
    keep_local: fn(&crate::frames::FrameEnum) -> bool,
}

#[derive(Clone, Copy)]
enum Registry<'a> {
    Advertise { bus: &'a WorkerBus, proxy: &'a str },
    Discover(&'a watch::Sender<Connection>),
}

impl WorkerBus {
    /// Create a single-use proxy and its mid-pipeline bridge. The bridge sends
    /// plain TextFrames to the configured peer and resumes incoming text after
    /// the bridge (before it for upstream frames). Other frames remain local.
    pub fn websocket_text_proxy(
        &self,
        proxy: &str,
        local_worker: &str,
        remote_worker: &str,
    ) -> io::Result<(BusBridgeProcessor, WebSocketProxyServer)> {
        self.make_proxy(
            proxy,
            local_worker,
            remote_worker,
            bus_text::keep_local_for_text,
        )
    }

    /// Bridge plain text and streaming LLM response boundaries and tokens.
    pub fn websocket_llm_proxy(
        &self,
        proxy: &str,
        local_worker: &str,
        remote_worker: &str,
    ) -> io::Result<(BusBridgeProcessor, WebSocketProxyServer)> {
        self.make_proxy(proxy, local_worker, remote_worker, bus_text::keep_local)
    }

    fn make_proxy(
        &self,
        proxy: &str,
        local_worker: &str,
        remote_worker: &str,
        keep_local: fn(&crate::frames::FrameEnum) -> bool,
    ) -> io::Result<(BusBridgeProcessor, WebSocketProxyServer)> {
        let (route, from_peer) = ProxyRoute::new(proxy, local_worker, remote_worker, keep_local)?;
        let (to_peer, outbound) = mpsc::channel(64);
        let bridge = BusBridgeProcessor::endpoint(self, local_worker, proxy, to_peer, from_peer)
            .with_local_frames(keep_local);
        let server = WebSocketProxyServer {
            bus: self.clone(),
            proxy: proxy.into(),
            route,
            outbound,
        };
        Ok((bridge, server))
    }
}

impl WebSocketProxyServer {
    /// Match the bus envelope limit when accepting the WebSocket upgrade.
    pub fn socket_config() -> WebSocketConfig {
        WebSocketConfig {
            max_message_size: Some(bus_text::LIMIT),
            max_frame_size: Some(bus_text::LIMIT),
            ..Default::default()
        }
    }

    /// Serve binary JSON messages until peer close, bridge cleanup, or stop.
    /// Closing the socket leaves the application-owned local worker running.
    /// A full inbound mailbox terminates the connection with WouldBlock.
    pub async fn serve<S>(
        self,
        socket: WebSocketStream<S>,
        stop: CancellationToken,
    ) -> Result<(), Error>
    where
        S: AsyncRead + AsyncWrite + Unpin,
    {
        self.route
            .run(
                socket,
                stop,
                self.outbound,
                Registry::Advertise {
                    bus: &self.bus,
                    proxy: &self.proxy,
                },
            )
            .await
    }
}

impl ProxyRoute {
    fn new(
        proxy: &str,
        local_worker: &str,
        remote_worker: &str,
        keep_local: fn(&crate::frames::FrameEnum) -> bool,
    ) -> io::Result<(Self, mpsc::Receiver<DirectedFrame>)> {
        if proxy.is_empty()
            || local_worker.is_empty()
            || remote_worker.is_empty()
            || local_worker == remote_worker
            || proxy == local_worker
            || proxy == remote_worker
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "proxy and worker names must be nonempty and distinct",
            ));
        }
        let (inbound, receiver) = mpsc::channel(64);
        Ok((
            Self {
                local: local_worker.into(),
                remote: remote_worker.into(),
                inbound,
                keep_local,
            },
            receiver,
        ))
    }

    async fn run<S>(
        &self,
        socket: WebSocketStream<S>,
        stop: CancellationToken,
        mut outbound: mpsc::Receiver<DirectedFrame>,
        registry: Registry<'_>,
    ) -> Result<(), Error>
    where
        S: AsyncRead + AsyncWrite + Unpin,
    {
        let Self {
            local,
            remote,
            inbound,
            keep_local,
        } = self;
        let (mut writer, mut reader) = socket.split();
        let result = {
            let receive = async {
                while let Some(message) = reader.next().await {
                    let data = match message? {
                        Message::Binary(data) => data,
                        Message::Text(text) if matches!(registry, Registry::Discover(_)) => {
                            text.into_bytes()
                        }
                        Message::Close(_) => break,
                        _ => continue,
                    };
                    let Some((source, target, frame, direction)) = bus_text::decode(&data) else {
                        if let Registry::Discover(state) = registry {
                            if let Some(worker) = bus_text::proxy_ready(&data, remote) {
                                state.send_replace(Connection::Ready(worker));
                            }
                        }
                        continue;
                    };
                    if source != *remote || target != *local || keep_local(&frame) {
                        continue;
                    }
                    match inbound.try_send(DirectedFrame { frame, direction }) {
                        Ok(()) => {}
                        Err(mpsc::error::TrySendError::Closed(_)) => break,
                        Err(mpsc::error::TrySendError::Full(_)) => {
                            return Err(Error::Io(io::Error::new(
                                io::ErrorKind::WouldBlock,
                                "WebSocket worker bridge input is full",
                            )))
                        }
                    }
                }
                Ok(())
            };
            let send = async {
                if let Registry::Advertise { bus, proxy } = registry {
                    let Some(ready) = bus.watch_worker(local).recv().await else {
                        return Ok(());
                    };
                    write(
                        &mut writer,
                        bus_text::proxy_registry(proxy, &ready.runner, local)?,
                    )
                    .await?;
                }
                while let Some(frame) = outbound.recv().await {
                    match bus_text::encode_frame(local, remote, &frame.frame, frame.direction) {
                        Ok(bytes) => write(&mut writer, bytes).await?,
                        Err(error) if error.kind() == io::ErrorKind::Unsupported => {}
                        Err(error) => {
                            tracing::warn!(worker = %local, %error, "skipping unencodable proxy frame")
                        }
                    }
                }
                Ok(())
            };
            tokio::select! {
                _ = stop.cancelled() => Ok(()),
                _ = inbound.closed() => Ok(()),
                result = receive => result,
                result = send => result,
            }
        };
        let _ = timeout(Duration::from_secs(1), writer.close()).await;
        result
    }
}

async fn write<S: futures_util::Sink<Message, Error = Error> + Unpin>(
    writer: &mut S,
    data: Vec<u8>,
) -> Result<(), Error> {
    timeout(Duration::from_secs(3), writer.send(Message::Binary(data)))
        .await
        .map_err(|_| {
            io::Error::new(
                io::ErrorKind::TimedOut,
                "WebSocket worker proxy write timed out",
            )
        })?
}
