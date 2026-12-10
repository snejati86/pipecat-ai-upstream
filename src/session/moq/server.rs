// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use std::{net::SocketAddr, path::PathBuf};

use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

use super::{MoqError, MoqSessionParams};
use crate::{processors::Processor, session::SessionParams};

/// TLS identity presented by the WebTransport listener.
#[derive(Clone, Debug)]
pub enum MoqServerTls {
    /// Mint a self-signed certificate for the supplied hostname. Out-of-band
    /// clients can pin its SHA-256 fingerprint using `cert_fingerprints()`.
    Generate(String),
    /// Serve the PEM certificate chain and its matching private key.
    Pem { cert: PathBuf, key: PathBuf },
}

/// A bound WebTransport listener hosting one Pipecat pipeline. Each connected
/// peer can publish and subscribe on the listener's shared origin.
pub struct MoqServer {
    listener: moq_tokio::Listener,
    address: SocketAddr,
}

impl MoqServer {
    /// Bind UDP and initialize the TLS identity. Port zero selects an available port.
    pub async fn bind(address: SocketAddr, tls: MoqServerTls) -> Result<Self, MoqError> {
        let mut config = moq_tokio::listen::Config::default();
        config.bind = Some(moq_tokio::listen::Bind::Addr(address));
        match tls {
            MoqServerTls::Generate(host) => config.tls.generate.push(host),
            MoqServerTls::Pem { cert, key } => {
                config.tls.cert.push(cert);
                config.tls.key.push(key);
            }
        }
        let listener = config.init(Default::default())?.listen().await?;
        let address = listener.local_addr()?;
        Ok(Self { listener, address })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.address
    }

    /// SHA-256 fingerprints of the served certificates, encoded as hexadecimal.
    pub fn cert_fingerprints(&self) -> Vec<String> {
        self.listener.certificates().fingerprints()
    }

    /// Wait for the configured request broadcast, drive its bot pipeline, and
    /// drain the response to subscribers before releasing the listening port.
    pub async fn run(
        mut self,
        config: MoqSessionParams,
        processors: Vec<Box<dyn Processor>>,
        params: SessionParams,
    ) -> Result<(), MoqError> {
        let shared = super::Origin::new();
        let mut sessions = JoinSet::new();
        let stop = CancellationToken::new();
        let listen = async {
            loop {
                tokio::select! {
                    request = self.listener.accept() => {
                        let request = request.ok_or(MoqError::ListenerClosed)?;
                        let request = request.with_publisher(&*shared).with_subscriber(shared.producer.clone());
                        let stop = stop.clone();
                        sessions.spawn(async move {
                            let session = tokio::select! {
                                _ = stop.cancelled() => return,
                                result = request.ok() => match result {
                                    Ok(session) => session,
                                    Err(error) => {
                                        tracing::debug!(%error, "MoQ peer handshake ended");
                                        return;
                                    }
                                }
                            };
                            tokio::select! {
                                _ = session.closed() => {}
                                _ = stop.cancelled() => {
                                    if let Err(error) = session.close().await {
                                        tracing::debug!(%error, "MoQ peer closed during drain");
                                    }
                                }
                            }
                        });
                    }
                    Some(joined) = sessions.join_next(), if !sessions.is_empty() => joined?,
                }
            }
        };
        let result = {
            let (notify, stopped) = tokio::sync::oneshot::channel::<Result<(), MoqError>>();
            let pipeline = super::run_tracks(&shared, &shared, config, processors, params, async {
                stopped.await.unwrap_or(Err(MoqError::ListenerClosed))
            });
            tokio::pin!(pipeline);
            // Keep accepting peers even while an application processor or output sink
            // applies backpressure. A listener failure still runs track cleanup.
            tokio::select! {
                result = &mut pipeline => result,
                result = listen => {
                    let _ = notify.send(result);
                    pipeline.await
                }
            }
        };
        // run_tracks has finished the published tracks. Saving session.close()
        // for this point lets MoQ deliver their FIN and final transcript entry.
        stop.cancel();
        while sessions.join_next().await.is_some() {}
        self.listener.close().await;
        result.map(|_| ())
    }
}
