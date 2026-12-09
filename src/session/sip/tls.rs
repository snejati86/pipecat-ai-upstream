// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use std::{
    io,
    net::{Ipv4Addr, SocketAddrV4},
    sync::Arc,
    time::Duration,
};

use rsipstack::transaction::endpoint::EndpointInnerRef;
use rsipstack::transport::{tls::TlsConnection, SipAddr, SipConnection};
use rustls::pki_types::{pem::PemObject, CertificateDer, PrivateKeyDer, ServerName};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinSet;
use tokio::time::timeout;
use tokio_rustls::{client::TlsStream, TlsAcceptor, TlsConnector};
use tokio_util::sync::CancellationToken;

/// Server identity and TLS policy used for inbound SIP signaling.
#[derive(Clone)]
pub struct SipTlsConfig {
    acceptor: TlsAcceptor,
    pub(super) require_sdes: bool,
}

impl SipTlsConfig {
    /// Load a PEM leaf-first certificate chain and matching private key.
    pub fn from_pem(chain: &[u8], key: &[u8]) -> io::Result<Self> {
        Ok(Self::from_server_config(Arc::new(Self::server_identity(
            chain, key, None,
        )?)))
    }

    fn server_identity(
        chain: &[u8],
        key: &[u8],
        client_ca: Option<&[u8]>,
    ) -> io::Result<rustls::ServerConfig> {
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let builder = rustls::ServerConfig::builder_with_provider(provider.clone())
            .with_safe_default_protocol_versions()
            .map_err(io::Error::other)?;
        let builder = match client_ca {
            None => builder.with_no_client_auth(),
            Some(client_ca) => {
                let mut roots = rustls::RootCertStore::empty();
                for cert in CertificateDer::pem_slice_iter(client_ca) {
                    roots
                        .add(cert.map_err(io::Error::other)?)
                        .map_err(io::Error::other)?;
                }
                let verifier = rustls::server::WebPkiClientVerifier::builder_with_provider(
                    Arc::new(roots),
                    provider,
                )
                .build()
                .map_err(io::Error::other)?;
                builder.with_client_cert_verifier(verifier)
            }
        };
        let chain = CertificateDer::pem_slice_iter(chain)
            .collect::<Result<Vec<_>, _>>()
            .map_err(io::Error::other)?;
        let key = PrivateKeyDer::from_pem_slice(key).map_err(io::Error::other)?;
        builder
            .with_single_cert(chain, key)
            .map_err(io::Error::other)
    }

    /// Require authenticated RTP/SAVP over TLS using this server identity.
    /// The signaling connection must originate at the session's trusted peer IP.
    #[cfg(feature = "sip-srtp")]
    pub fn from_sdes_pem(chain: &[u8], key: &[u8]) -> io::Result<Self> {
        Self::sdes(chain, key, None)
    }

    /// Require mutually authenticated TLS and authenticated RTP/SAVP. All
    /// client certificates must chain to the supplied PEM client trust anchors.
    #[cfg(feature = "sip-srtp")]
    pub fn from_sdes_pem_with_client_ca(
        chain: &[u8],
        key: &[u8],
        client_ca: &[u8],
    ) -> io::Result<Self> {
        Self::sdes(chain, key, Some(client_ca))
    }

    #[cfg(feature = "sip-srtp")]
    fn sdes(chain: &[u8], key: &[u8], client_ca: Option<&[u8]>) -> io::Result<Self> {
        let mut config = Self::server_identity(chain, key, client_ca)?;
        // SDES transmits master keys inside TLS application data.
        config.key_log = Arc::new(rustls::NoKeyLog {});
        config.enable_secret_extraction = false;
        Ok(Self {
            acceptor: TlsAcceptor::from(Arc::new(config)),
            require_sdes: true,
        })
    }

    /// Use an application-supplied rustls configuration, including its
    /// certificate resolver, trust policy, and optional client authentication.
    pub fn from_server_config(config: Arc<rustls::ServerConfig>) -> Self {
        Self {
            acceptor: TlsAcceptor::from(config),
            require_sdes: false,
        }
    }
}

/// Trust anchors, expected server identity, and optional client certificate
/// for a registrar connection. The certificate name is independent of the
/// concrete IP address used to reach the registrar.
#[derive(Clone)]
pub struct SipRegistrarTlsConfig {
    name: ServerName<'static>,
    client: rustls::ClientConfig,
}

impl SipRegistrarTlsConfig {
    /// Verify the registrar's certificate chain against the supplied PEM CAs
    /// and match its subject alternative name to this DNS name or IP address.
    pub fn from_ca_pem(server_name: &str, ca: &[u8]) -> io::Result<Self> {
        let name = ServerName::try_from(server_name.to_owned()).map_err(io::Error::other)?;
        let mut roots = rustls::RootCertStore::empty();
        for cert in CertificateDer::pem_slice_iter(ca) {
            roots
                .add(cert.map_err(io::Error::other)?)
                .map_err(io::Error::other)?;
        }
        if roots.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "SIP registrar requires at least one trusted CA",
            ));
        }
        let client = rustls::ClientConfig::builder_with_provider(Arc::new(
            rustls::crypto::aws_lc_rs::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .map_err(io::Error::other)?
        .with_root_certificates(roots)
        .with_no_client_auth();
        Ok(Self { name, client })
    }

    /// Present a PEM leaf-first client certificate chain and matching private
    /// key when the registrar requests mutual TLS.
    pub fn with_client_identity(mut self, chain: &[u8], key: &[u8]) -> io::Result<Self> {
        let chain = CertificateDer::pem_slice_iter(chain)
            .collect::<Result<Vec<_>, _>>()
            .map_err(io::Error::other)?;
        let key = PrivateKeyDer::from_pem_slice(key).map_err(io::Error::other)?;
        let identity =
            rustls::sign::CertifiedKey::from_der(chain, key, self.client.crypto_provider())
                .map_err(io::Error::other)?;
        self.client.client_auth_cert_resolver =
            Arc::new(rustls::sign::SingleCertAndKey::from(identity));
        Ok(self)
    }

    pub(super) async fn connect(self, registrar: SocketAddrV4) -> io::Result<TlsStream<TcpStream>> {
        timeout(Duration::from_secs(10), async {
            let socket = TcpStream::connect(registrar).await?;
            TlsConnector::from(Arc::new(self.client))
                .connect(self.name, socket)
                .await
        })
        .await
        .map_err(|_| {
            io::Error::new(
                io::ErrorKind::TimedOut,
                "SIP registrar TLS connection timed out",
            )
        })?
    }
}

// Endpoint processes transport events in wire order. Waiting for its Closed
// event lets a final deregistration response reach its transaction first.
pub(super) struct RegistrarFlowClosed(pub(super) CancellationToken);

#[async_trait::async_trait]
impl rsipstack::transaction::endpoint::TransportEventInspector for RegistrarFlowClosed {
    async fn handle(
        &self,
        event: rsipstack::transport::TransportEvent,
    ) -> Option<rsipstack::transport::TransportEvent> {
        if matches!(event, rsipstack::transport::TransportEvent::Closed(_)) {
            self.0.cancel();
        }
        Some(event)
    }
}

pub(super) async fn listen(
    listener: TcpListener,
    config: SipTlsConfig,
    trusted_peer: Ipv4Addr,
    endpoint: EndpointInnerRef,
    stop: CancellationToken,
) -> io::Result<()> {
    let sip_address = |addr: std::net::SocketAddr| SipAddr {
        r#type: Some(rsipstack::sip::Transport::Tls),
        addr: addr.into(),
    };
    let local = sip_address(listener.local_addr()?);
    let mut handshakes = JoinSet::new();
    loop {
        tokio::select! {
            _ = stop.cancelled() => return Ok(()),
            Some(result) = handshakes.join_next() => { result.map_err(io::Error::other)??; }
            accepted = listener.accept(), if handshakes.len() < 16 => {
                let (stream, remote) = accepted?;
                if remote.ip() != trusted_peer { continue; }
                let local = local.clone();
                let acceptor = config.acceptor.clone();
                let endpoint = endpoint.clone();
                let connection_stop = stop.child_token();
                handshakes.spawn(async move {
                    let Ok(Ok(stream)) = timeout(Duration::from_secs(10), acceptor.accept(stream)).await else {
                        // A non-TLS connection or a refused certificate leaves the listener available.
                        return Ok::<(), io::Error>(());
                    };
                    let flow = TlsConnection::from_server_stream(stream, local, sip_address(remote), Some(connection_stop)).await.map_err(super::error)?;
                    endpoint.transport_layer.add_connection(SipConnection::Tls(flow));
                    Ok(())
                });
            }
        }
    }
}
