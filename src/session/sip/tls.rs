// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use std::{
    io,
    net::{Ipv4Addr, SocketAddr, SocketAddrV4},
    sync::Arc,
    time::Duration,
};

use rsipstack::transaction::{endpoint::EndpointInnerRef, EndpointBuilder};
use rsipstack::transport::{tls::TlsConnection, SipAddr, SipConnection};
use rustls::pki_types::{pem::PemObject, CertificateDer, PrivateKeyDer, ServerName};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinSet;
use tokio::time::timeout;
use tokio_rustls::{client::TlsStream, TlsAcceptor, TlsConnector};
use tokio_util::sync::CancellationToken;

use super::SipError;

/// TLS certificates, keys or trust anchors that cannot configure a session.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum SipTlsError {
    /// A certificate or private key is not valid PEM.
    #[error(transparent)]
    Pem(#[from] rustls::pki_types::pem::Error),
    /// The server name is neither a DNS name nor an IP address.
    #[error(transparent)]
    ServerName(#[from] rustls::pki_types::InvalidDnsNameError),
    /// The client trust anchors cannot verify certificates.
    #[error(transparent)]
    ClientVerifier(#[from] rustls::server::VerifierBuilderError),
    /// The TLS library rejected a certificate, key or protocol setting.
    #[error(transparent)]
    Rustls(#[from] rustls::Error),
}

/// Server identity and TLS policy used for inbound SIP signaling.
#[derive(Clone)]
pub struct SipTlsConfig {
    acceptor: TlsAcceptor,
    require_sdes: bool,
}

/// The secure signalling transport of one session.
pub(super) enum Transport {
    /// Accept the trusted peer's connections on a caller-bound listener.
    Listener(TcpListener, SipTlsConfig),
    /// The verified connection to a registrar, which also carries its calls.
    Registrar(Box<TlsStream<TcpStream>>),
}

impl Transport {
    pub(super) fn requires_sdes(&self) -> bool {
        matches!(self, Self::Listener(_, config) if config.require_sdes)
    }

    pub(super) fn local_addr(&self) -> io::Result<SocketAddr> {
        match self {
            Self::Listener(listener, _) => listener.local_addr(),
            Self::Registrar(stream) => stream.get_ref().0.local_addr(),
        }
    }

    /// The registrar connection that new requests are pinned to.
    pub(super) fn next_hop(&self) -> io::Result<Option<SipAddr>> {
        match self {
            Self::Listener(..) => Ok(None),
            Self::Registrar(stream) => Ok(Some(SipAddr::from(stream.get_ref().0.peer_addr()?))),
        }
    }

    /// Give the endpoint this transport. A listener keeps accepting in `tasks`.
    pub(super) async fn attach(
        self,
        endpoint: &EndpointInnerRef,
        trusted_peer: Ipv4Addr,
        stop: &CancellationToken,
        tasks: &mut JoinSet<Result<(), SipError>>,
    ) -> Result<(), SipError> {
        match self {
            Self::Registrar(stream) => {
                let remote = stream.get_ref().0.peer_addr()?.into();
                let connection =
                    TlsConnection::from_client_stream(*stream, remote, Some(stop.child_token()))
                        .await?;
                endpoint
                    .transport_layer
                    .add_connection(SipConnection::Tls(connection));
            }
            Self::Listener(listener, config) => {
                tasks.spawn(listen(
                    listener,
                    config,
                    trusted_peer,
                    endpoint.clone(),
                    stop.clone(),
                ));
            }
        }
        Ok(())
    }
}

/// Cancel `lost` when the registrar's connection closes.
pub(super) fn watch_registrar_flow(builder: &mut EndpointBuilder, lost: CancellationToken) {
    builder.with_transport_inspector(Box::new(RegistrarFlowClosed(lost)));
}

impl SipTlsConfig {
    /// Load a PEM leaf-first certificate chain and matching private key.
    pub fn from_pem(chain: &[u8], key: &[u8]) -> Result<Self, SipError> {
        Ok(Self::from_server_config(Arc::new(Self::server_identity(
            chain, key, None,
        )?)))
    }

    fn server_identity(
        chain: &[u8],
        key: &[u8],
        client_ca: Option<&[u8]>,
    ) -> Result<rustls::ServerConfig, SipTlsError> {
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let builder = rustls::ServerConfig::builder_with_provider(provider.clone())
            .with_safe_default_protocol_versions()?;
        let builder = match client_ca {
            None => builder.with_no_client_auth(),
            Some(client_ca) => {
                let mut roots = rustls::RootCertStore::empty();
                for cert in CertificateDer::pem_slice_iter(client_ca) {
                    roots.add(cert?)?;
                }
                let verifier = rustls::server::WebPkiClientVerifier::builder_with_provider(
                    Arc::new(roots),
                    provider,
                )
                .build()?;
                builder.with_client_cert_verifier(verifier)
            }
        };
        let chain = CertificateDer::pem_slice_iter(chain).collect::<Result<Vec<_>, _>>()?;
        let key = PrivateKeyDer::from_pem_slice(key)?;
        Ok(builder.with_single_cert(chain, key)?)
    }

    /// Require authenticated RTP/SAVP over TLS using this server identity.
    /// The signaling connection must originate at the session's trusted peer IP.
    #[cfg(feature = "sip-srtp")]
    pub fn from_sdes_pem(chain: &[u8], key: &[u8]) -> Result<Self, SipError> {
        Self::sdes(chain, key, None)
    }

    /// Require mutually authenticated TLS and authenticated RTP/SAVP. All
    /// client certificates must chain to the supplied PEM client trust anchors.
    #[cfg(feature = "sip-srtp")]
    pub fn from_sdes_pem_with_client_ca(
        chain: &[u8],
        key: &[u8],
        client_ca: &[u8],
    ) -> Result<Self, SipError> {
        Self::sdes(chain, key, Some(client_ca))
    }

    #[cfg(feature = "sip-srtp")]
    fn sdes(chain: &[u8], key: &[u8], client_ca: Option<&[u8]>) -> Result<Self, SipError> {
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
    pub fn from_ca_pem(server_name: &str, ca: &[u8]) -> Result<Self, SipError> {
        let name = ServerName::try_from(server_name.to_owned()).map_err(SipTlsError::from)?;
        let roots = Self::trust_anchors(ca)?;
        if roots.is_empty() {
            return Err(SipError::Config(
                "SIP registrar requires at least one trusted CA",
            ));
        }
        let client = rustls::ClientConfig::builder_with_provider(Arc::new(
            rustls::crypto::aws_lc_rs::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .map_err(SipTlsError::from)?
        .with_root_certificates(roots)
        .with_no_client_auth();
        Ok(Self { name, client })
    }

    fn trust_anchors(ca: &[u8]) -> Result<rustls::RootCertStore, SipTlsError> {
        let mut roots = rustls::RootCertStore::empty();
        for cert in CertificateDer::pem_slice_iter(ca) {
            roots.add(cert?)?;
        }
        Ok(roots)
    }

    fn client_identity(
        &self,
        chain: &[u8],
        key: &[u8],
    ) -> Result<rustls::sign::CertifiedKey, SipTlsError> {
        let chain = CertificateDer::pem_slice_iter(chain).collect::<Result<Vec<_>, _>>()?;
        let key = PrivateKeyDer::from_pem_slice(key)?;
        Ok(rustls::sign::CertifiedKey::from_der(
            chain,
            key,
            self.client.crypto_provider(),
        )?)
    }

    /// Present a PEM leaf-first client certificate chain and matching private
    /// key when the registrar requests mutual TLS.
    pub fn with_client_identity(mut self, chain: &[u8], key: &[u8]) -> Result<Self, SipError> {
        let identity = self.client_identity(chain, key)?;
        self.client.client_auth_cert_resolver =
            Arc::new(rustls::sign::SingleCertAndKey::from(identity));
        Ok(self)
    }

    pub(super) async fn connect(
        self,
        registrar: SocketAddrV4,
    ) -> Result<TlsStream<TcpStream>, SipError> {
        let stream = timeout(Duration::from_secs(10), async {
            let socket = TcpStream::connect(registrar).await?;
            TlsConnector::from(Arc::new(self.client))
                .connect(self.name, socket)
                .await
        })
        .await
        .map_err(|_| SipError::Timeout("SIP registrar TLS connection timed out"))??;
        Ok(stream)
    }
}

// Endpoint processes transport events in wire order. Waiting for its Closed
// event lets a final deregistration response reach its transaction first.
struct RegistrarFlowClosed(CancellationToken);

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

async fn listen(
    listener: TcpListener,
    config: SipTlsConfig,
    trusted_peer: Ipv4Addr,
    endpoint: EndpointInnerRef,
    stop: CancellationToken,
) -> Result<(), SipError> {
    let sip_address = |addr: std::net::SocketAddr| SipAddr {
        r#type: Some(rsipstack::sip::Transport::Tls),
        addr: addr.into(),
    };
    let local = sip_address(listener.local_addr()?);
    let mut handshakes = JoinSet::new();
    loop {
        tokio::select! {
            _ = stop.cancelled() => return Ok(()),
            Some(result) = handshakes.join_next() => { result??; }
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
                        return Ok::<(), SipError>(());
                    };
                    let flow = TlsConnection::from_server_stream(stream, local, sip_address(remote), Some(connection_stop)).await?;
                    endpoint.transport_layer.add_connection(SipConnection::Tls(flow));
                    Ok(())
                });
            }
        }
    }
}
