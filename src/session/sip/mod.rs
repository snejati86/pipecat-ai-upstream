// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! Inbound SIP over UDP, with bidirectional G.711 μ-law and A-law
//! (PCMU and PCMA, 8 kHz mono). The SIP transaction and dialog state
//! machines are provided by rsipstack. The caller supplies an explicitly
//! bound IPv4 signaling socket and a trusted peer IP for signaling and media.
//! An account can register with the trusted proxy. Negotiated RFC 4733
//! keypad events are delivered and sent as pipeline frames. Each invocation
//! handles one dialog.
//! The direct TLS listener supports mandatory SRTP when built with `sip-srtp`
//! and configured with an SDES identity. The adjacent RTCP port is reserved.

mod codec;
mod error;
mod media;
mod outbound;
#[path = "../moq/output.rs"]
mod output;
pub use error::SipError;
pub use outbound::run_outbound_sip_session;
mod registration;
#[cfg(feature = "sip-srtp")]
mod srtp;
#[cfg(not(feature = "sip-srtp"))]
#[path = "srtp_off.rs"]
mod srtp;
mod telephone_event;
mod transfer;
pub use transfer::{
    attended_transfer, blind_transfer, consultation_dialog, SipConsultation, SipTransferReceipt,
};
#[cfg(feature = "sip-tls")]
mod tls;
#[cfg(not(feature = "sip-tls"))]
#[path = "tls_off.rs"]
mod tls;
#[cfg(feature = "sip-tls")]
pub use tls::{SipRegistrarTlsConfig, SipTlsConfig, SipTlsError};

use codec::AudioFormat;
use telephone_event::TelephoneEvents;

pub use registration::SipRegistration;

use std::io::{self, Cursor};
use std::net::{IpAddr, Ipv4Addr, SocketAddr, SocketAddrV4};
use std::sync::Arc;

use futures_util::FutureExt;
use rsipstack::{
    dialog::{
        dialog::{DialogState, TerminatedReason},
        dialog_layer::DialogLayer,
        invite_dialog::InviteDialog,
    },
    sip::{Header, Headers, Method, StatusCode, Uri},
    transaction::EndpointBuilder,
    transport::{udp::UdpConnection, SipConnection, TransportLayer},
};
use sdp::description::session::SessionDescription;
use tokio::{net::UdpSocket, sync::mpsc, task::JoinSet};
use tokio_util::sync::CancellationToken;

use super::SessionParams;
use crate::processors::Processor;

/// Which side of an offer/answer exchange a session description comes from.
#[derive(Clone, Copy, PartialEq, Eq)]
enum SdpKind {
    /// The peer's offer in an inbound INVITE.
    Offer,
    /// The peer's answer to the fixed offer of an outbound INVITE.
    Answer,
}

/// The media protection a session description has to negotiate.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Protection {
    /// Plain RTP/AVP.
    Clear,
    /// RTP/SAVP keyed with SDES.
    Sdes,
}

impl Protection {
    fn required_by(signaling: &Signaling) -> Self {
        match signaling {
            Signaling::Tls(transport) if transport.requires_sdes() => Self::Sdes,
            _ => Self::Clear,
        }
    }
}

enum OfferedSecurity {
    Clear,
    Sdes(srtp::SdesOffer),
}

struct NegotiatedMedia {
    remote: SocketAddrV4,
    audio: AudioFormat,
    events: Option<TelephoneEvents>,
    security: OfferedSecurity,
}

fn direct_unicast(ip: Ipv4Addr) -> bool {
    !ip.is_unspecified() && !ip.is_multicast() && !ip.is_broadcast()
}

fn media_description(
    headers: &Headers,
    body: &[u8],
    trusted_peer: Ipv4Addr,
    kind: SdpKind,
    protection: Protection,
) -> Option<NegotiatedMedia> {
    let has_sdp = headers.iter().any(|header| {
        matches!(header, Header::ContentType(value) if value.value().split(';').next().is_some_and(|v| v.trim().eq_ignore_ascii_case("application/sdp")))
    });
    if !has_sdp {
        return None;
    }
    let offer = SessionDescription::unmarshal(&mut Cursor::new(body)).ok()?;
    let [audio] = offer.media_descriptions.as_slice() else {
        return None;
    };
    let format = &audio.media_name;
    if format.media != "audio"
        || format.port.range.unwrap_or(1) != 1
        || offer.encryption_key.is_some()
        || audio.encryption_key.is_some()
    {
        return None;
    }
    if offer.attributes.iter().any(|a| a.key == "crypto") {
        return None;
    }
    let security = match protection {
        Protection::Sdes => OfferedSecurity::Sdes(srtp::SdesOffer::negotiate(audio)?),
        Protection::Clear => {
            if format.protos != ["RTP", "AVP"] || audio.has_attribute("crypto") {
                return None;
            }
            OfferedSecurity::Clear
        }
    };
    // The outbound offer has a single G.711 codec and a fixed event payload.
    if kind == SdpKind::Answer && format.formats.iter().any(|pt| pt != "0" && pt != "101") {
        return None;
    }
    for attr in offer.attributes.iter().chain(&audio.attributes) {
        match attr.key.as_str() {
            "sendonly" | "recvonly" | "inactive" | "key-mgmt" | "setup" | "fingerprint"
            | "ice-ufrag" | "ice-pwd" | "rtcp-mux-only" => return None,
            "maxptime" if attr.value.as_deref()?.parse::<u16>().ok()? < 20 => return None,
            _ => {}
        }
    }
    let c = audio
        .connection_information
        .as_ref()
        .or(offer.connection_information.as_ref())?;
    let address = c.address.as_ref()?;
    let ip = address.address.parse::<Ipv4Addr>().ok()?;
    let port = u16::try_from(format.port.value).ok()?;
    if c.network_type != "IN"
        || c.address_type != "IP4"
        || ip != trusted_peer
        || address.ttl.is_some()
        || address.range.is_some()
        || port == 0
    {
        return None;
    }
    Some(NegotiatedMedia {
        remote: SocketAddrV4::new(ip, port),
        audio: AudioFormat::negotiate(audio, &offer.attributes)?,
        events: TelephoneEvents::negotiate(audio),
        security,
    })
}

struct MediaPorts {
    // The answer's crypto attribute and the SRTP contexts of a secured call.
    secure: Option<(String, srtp::SrtpMedia)>,
    audio: AudioFormat,
    events: Option<TelephoneEvents>,
    rtp: UdpSocket,
    // Reserve the adjacent RTCP port throughout the call.
    _rtcp: UdpSocket,
}

impl MediaPorts {
    async fn bind(
        local: Ipv4Addr,
        remote: Option<SocketAddrV4>,
        audio: AudioFormat,
        events: Option<TelephoneEvents>,
        security: OfferedSecurity,
    ) -> Result<Self, SipError> {
        let secure = match security {
            OfferedSecurity::Clear => None,
            OfferedSecurity::Sdes(offer) => Some(offer.answer()?),
        };
        for _ in 0..64 {
            let rtp = UdpSocket::bind((local, 0)).await?;
            let port = rtp.local_addr()?.port();
            if !port.is_multiple_of(2) {
                continue;
            }
            match UdpSocket::bind((local, port + 1)).await {
                Ok(rtcp) => {
                    if let Some(remote) = remote {
                        rtp.connect(remote).await?;
                    }
                    return Ok(Self {
                        secure,
                        rtp,
                        _rtcp: rtcp,
                        audio,
                        events,
                    });
                }
                Err(e) if e.kind() == io::ErrorKind::AddrInUse => continue,
                Err(e) => return Err(e.into()),
            }
        }
        Err(io::Error::new(io::ErrorKind::AddrInUse, "no available RTP/RTCP port pair").into())
    }

    fn answer(&self) -> Result<Vec<u8>, SipError> {
        let addr = self.rtp.local_addr()?;
        let ip = addr.ip();
        let port = addr.port();
        let session = rand::random::<u32>();
        let audio_payload = self.audio.payload_type();
        let codec = self.audio.name();
        let (payload, attributes) = self
            .events
            .map(|events| (format!(" {}", events.payload_type), events.attributes()))
            .unwrap_or_default();
        let (profile, key) = self
            .secure
            .as_ref()
            .map_or(("RTP/AVP", ""), |(attr, _)| ("RTP/SAVP", attr.as_str()));
        Ok(format!("v=0\r\no=pipecat {session} 1 IN IP4 {ip}\r\ns=Pipecat\r\nc=IN IP4 {ip}\r\nt=0 0\r\nm=audio {port} {profile} {audio_payload}{payload}\r\na=rtpmap:{audio_payload} {codec}/8000\r\n{key}{attributes}a=sendrecv\r\na=ptime:20\r\n").into_bytes())
    }
}

struct Call {
    dialog: InviteDialog,
    ports: Option<MediaPorts>,
    consultation_target: Result<Uri, transfer::NoConsultation>,
}

/// Accept one call and drive its pipeline until BYE, cancellation, or local
/// pipeline termination. Unsupported offers receive 488 and the socket keeps
/// listening. A concurrent second caller receives 486. Bind to a concrete
/// IPv4 interface address that the peer can reach. No registrar is contacted.
/// Audio frames use the negotiated 8 kHz mono PCM16 format. This transport
/// exchanges negotiated 8 kHz RFC 4733 DTMF with the pipeline. TLS/SRTP,
/// re-INVITE and video are unsupported. Downstream [`blind_transfer`] and
/// [`attended_transfer`] frames request an in-dialog transfer.
pub async fn run_sip_session(
    socket: UdpSocket,
    trusted_peer: Ipv4Addr,
    processors: Vec<Box<dyn Processor>>,
    params: SessionParams,
) -> Result<(), SipError> {
    serve(
        Signaling::Udp(socket, None),
        trusted_peer,
        processors,
        params,
        None,
        CancellationToken::new(),
    )
    .await
}

/// Register, accept one call from the trusted registrar/proxy, then remove the
/// binding. The registrar's IP is also the permitted signaling and media peer.
/// A registrar challenge is answered using the configured Digest credentials.
/// Cancelling `shutdown` ends the call and unregisters. Await this function for
/// the BYE and REGISTER transactions to finish.
pub async fn run_registered_sip_session(
    socket: UdpSocket,
    account: SipRegistration,
    processors: Vec<Box<dyn Processor>>,
    params: SessionParams,
    shutdown: CancellationToken,
) -> Result<(), SipError> {
    serve(
        Signaling::Udp(socket, None),
        *account.registrar.ip(),
        processors,
        params,
        Some(account),
        shutdown.child_token(),
    )
    .await
}

/// Register with one registrar over authenticated TLS. The registrar/proxy
/// must send the inbound INVITE over this same connection and anchor the RTP
/// media at its configured IPv4 address. The session refreshes the binding
/// and deregisters after the call or on cancellation. A lost TLS flow ends
/// the session; a new invocation establishes a new verified connection.
#[cfg(feature = "sip-tls")]
pub async fn run_registered_tls_sip_session(
    account: SipRegistration,
    tls: SipRegistrarTlsConfig,
    processors: Vec<Box<dyn Processor>>,
    params: SessionParams,
    shutdown: CancellationToken,
) -> Result<(), SipError> {
    account.target()?;
    if !direct_unicast(*account.registrar.ip()) || params.pipeline_sample_rate != 8000 {
        return Err(SipError::Config(
            "registered SIP requires a unicast IPv4 registrar and an 8000 Hz pipeline",
        ));
    }
    let stream = tokio::select! {
        biased;
        _ = shutdown.cancelled() => return Ok(()),
        result = tls.connect(account.registrar) => result?,
    };
    serve(
        tls::Transport::Registrar(Box::new(stream)).into(),
        *account.registrar.ip(),
        processors,
        params,
        Some(account),
        shutdown.child_token(),
    )
    .await
}

enum Signaling {
    Udp(UdpSocket, Option<Box<outbound::Destination>>),
    Tls(tls::Transport),
}

impl From<tls::Transport> for Signaling {
    fn from(transport: tls::Transport) -> Self {
        Self::Tls(transport)
    }
}

/// Accept one inbound call on a caller-bound SIP/TLS listener. The TLS
/// configuration selects clear or secured G.711 RTP. The peer IP applies to
/// the signaling connection and SDP media. Cancel the token to stop an idle
/// listener or finish an active call and await the BYE transaction.
#[cfg(feature = "sip-tls")]
pub async fn run_tls_sip_session(
    listener: tokio::net::TcpListener,
    trusted_peer: Ipv4Addr,
    tls: SipTlsConfig,
    processors: Vec<Box<dyn Processor>>,
    params: SessionParams,
    shutdown: CancellationToken,
) -> Result<(), SipError> {
    serve(
        tls::Transport::Listener(listener, tls).into(),
        trusted_peer,
        processors,
        params,
        None,
        shutdown,
    )
    .await
}

/// Run one session on its signalling transport. Stack errors can quote
/// peer-supplied text from malformed SIP. A session with TLS signalling keeps
/// that text out of the error it returns. A UDP session reports it verbatim.
async fn serve(
    signaling: Signaling,
    trusted_peer: Ipv4Addr,
    processors: Vec<Box<dyn Processor>>,
    params: SessionParams,
    account: Option<SipRegistration>,
    shutdown: CancellationToken,
) -> Result<(), SipError> {
    let confidential = !matches!(signaling, Signaling::Udp(..));
    // The session state machine is far larger than its arguments. Keep it on
    // the heap so that callers can hold, move and spawn a small future.
    Box::pin(session(
        signaling,
        trusted_peer,
        processors,
        params,
        account,
        shutdown,
        confidential,
    ))
    .await
    .map_err(|error| error.sealed(confidential))
}

async fn session(
    signaling: Signaling,
    trusted_peer: Ipv4Addr,
    processors: Vec<Box<dyn Processor>>,
    params: SessionParams,
    account: Option<SipRegistration>,
    shutdown: CancellationToken,
    confidential: bool,
) -> Result<(), SipError> {
    let protection = Protection::required_by(&signaling);
    let (address, scheme, outbound) = match &signaling {
        Signaling::Udp(socket, destination) => (
            socket.local_addr()?,
            "sip",
            destination.as_ref().map(|d| SocketAddr::V4(d.peer).into()),
        ),
        Signaling::Tls(transport) => (transport.local_addr()?, "sips", transport.next_hop()?),
    };
    let SocketAddr::V4(local) = address else {
        return Err(SipError::Config("SIP requires an IPv4 bind address"));
    };
    if !direct_unicast(*local.ip())
        || !direct_unicast(trusted_peer)
        || params.pipeline_sample_rate != 8000
    {
        return Err(SipError::Config(
            "SIP requires concrete IPv4 endpoints and an 8000 Hz pipeline",
        ));
    }
    let stop = CancellationToken::new();
    let _stop_on_drop = stop.clone().drop_guard();
    let secure_registration = outbound
        .as_ref()
        .filter(|_| account.is_some())
        .map(|_| local);
    let mut transport = TransportLayer::new(stop.clone());
    // Pin new requests to the supplied next hop for outbound calls and TLS
    // registration. On a TLS account this address is the authenticated flow's
    // cache key. An unspecified dial transport prevents a reconnect after loss.
    transport.outbound = outbound;
    let flow_lost = CancellationToken::new();
    transport.set_whitelist(move |ip: IpAddr| std::future::ready(ip == IpAddr::V4(trusted_peer)));
    let mut builder = EndpointBuilder::new();
    builder
        .with_transport_layer(transport)
        .with_cancel_token(stop.clone());
    if secure_registration.is_some() {
        tls::watch_registrar_flow(&mut builder, flow_lost.clone());
    }
    let endpoint = Arc::new(builder.build());
    let mut transactions = JoinSet::new();
    let dial = match signaling {
        Signaling::Udp(socket, target) => {
            let udp =
                UdpConnection::from_socket(Arc::new(socket), None, Some(stop.clone())).await?;
            endpoint
                .inner
                .transport_layer
                .add_transport(SipConnection::Udp(udp));
            target
        }
        Signaling::Tls(transport) => {
            transport
                .attach(&endpoint.inner, trusted_peer, &stop, &mut transactions)
                .await?;
            None
        }
    };
    let mut incoming = endpoint.incoming_transactions()?;
    let layer = Arc::new(DialogLayer::new(endpoint.inner.clone()));
    let contact = Uri::try_from(format!("{scheme}:pipecat@{local}").as_str())
        .map_err(rsipstack::Error::from)?;
    let registration_endpoint = endpoint.inner.clone();
    let (events, mut states) = mpsc::unbounded_channel();
    transactions.spawn(async move {
        endpoint.serve().await;
        Err(SipError::Closed("SIP endpoint closed"))
    });
    let call = async {
        let mut call = match dial {
            Some(target) => {
                let Some(connected) = outbound::establish(
                    &layer,
                    *target,
                    &contact,
                    *local.ip(),
                    events.clone(),
                    &shutdown,
                )
                .await?
                else {
                    return Ok(());
                };
                Some(connected)
            }
            None => None,
        };

        let media_stop = stop.child_token();
        let _end_consultation = media_stop.clone().drop_guard();
        let mut media_tasks = JoinSet::new();
        let mut pipeline = Some((processors, params));
        let (transfer_tx, mut transfer_rx) = mpsc::channel(1);
        let mut transfers = transfer::Transfers::new(confidential);
        loop {
            tokio::select! {
                _ = shutdown.cancelled() => {
                    if let Some(call) = &call {
                        call.dialog.hangup().await?;
                    }
                    media_stop.cancel();
                    if let Some(result) = media_tasks.join_next().await {
                        result??;
                    }
                    return Ok(());
                }
                Some(request) = transfer_rx.recv() => {
                    if let Some(call) = &call { transfers.start(request, &call.dialog, &call.consultation_target, &media_stop); }
                }
                succeeded = transfers.finished() => {
                    if succeeded {
                        // The referee can release its old RTP port as soon as
                        // it sees our BYE. Stop the pacer first.
                        media_stop.cancel();
                        if let Some(result) = media_tasks.join_next().await {
                            result??;
                        }
                        if let Some(call) = &call { call.dialog.hangup().await?; }
                        return Ok(());
                    }
                }
                Some(result) = transactions.join_next(), if !transactions.is_empty() => {
                    result??;
                }
                Some(result) = media_tasks.join_next(), if !media_tasks.is_empty() => {
                    let result = result?;
                    if let Some(call) = &call {
                        call.dialog.hangup().await?;
                    }
                    return result;
                }
                Some(mut tx) = incoming.recv() => {
                    if let Some(mut dialog) = layer.match_dialog(&tx) {
                        match tx.original.method {
                            // UDP can deliver another ACK to a retransmitted final response.
                            Method::Ack if dialog.state().is_confirmed() => {}
                            Method::Bye | Method::Ack | Method::Cancel => {
                                dialog.handle(&mut tx).await?;
                            }
                            Method::Notify => {
                                let status = transfers.notify(&tx.original);
                                tx.reply(status).await?;
                            }
                            Method::Invite | Method::Update => {
                                tx.reply(StatusCode::NotAcceptableHere).await?;
                            }
                            _ => tx.reply(StatusCode::MethodNotAllowed).await?,
                        }
                        continue;
                    }
                    if tx.original.method != Method::Invite {
                        if tx.original.method != Method::Ack {
                            tx.reply(StatusCode::CallTransactionDoesNotExist).await?;
                        }
                        continue;
                    }
                    if call.is_some() {
                        tx.reply(StatusCode::BusyHere).await?;
                        continue;
                    }
                    let Some(offer) = media_description(&tx.original.headers, &tx.original.body, trusted_peer, SdpKind::Offer, protection) else {
                        tx.reply(StatusCode::NotAcceptableHere).await?;
                        continue;
                    };
                    let ports = MediaPorts::bind(*local.ip(), Some(offer.remote), offer.audio, offer.events, offer.security).await?;
                    let mut dialog = layer
                        .get_or_create_server_invite(&tx, events.clone(), None, Some(contact.clone()))
                        ?;
                    call = Some(Call { dialog: dialog.clone(), ports: Some(ports), consultation_target: transfer::consultation_target(&tx.original) });
                    transactions.spawn(async move { dialog.handle(&mut tx).await.map_err(SipError::from) });
                }
                Some(state) = states.recv() => match state {
                    DialogState::Calling(_) => {
                        if let Some(Call { dialog, ports: Some(ports), .. }) = &call {
                            if dialog.role() != rsipstack::transaction::key::TransactionRole::Server { continue; }
                            let answer = ports.answer()?;
                            let headers = vec![Header::ContentType("application/sdp".into())];
                            dialog.ringing(None, None)?;
                            dialog.accept(Some(headers), Some(answer))?;
                        }
                    }
                    DialogState::Confirmed(_, _) => {
                        let ports = call.as_mut().and_then(|call| call.ports.take());
                        if let (Some(ports), Some((processors, params))) = (ports, pipeline.take()) {
                            let stop = media_stop.clone();
                            let transfer_tx = transfer_tx.clone();
                            media_tasks.spawn(async move {
                                media::run(ports, processors, params, stop, transfer_tx).await
                            });
                        }
                    }
                    DialogState::Terminated(id, reason) => {
                        // A referee can send BYE immediately after the final
                        // NOTIFY. Deliver an already confirmed result before
                        // dropping the pending receipt with the original leg.
                        let _ = transfers.finished().now_or_never();
                        layer.remove_dialog(&id);
                        media_stop.cancel();
                        if let Some(result) = media_tasks.join_next().await {
                            result??;
                        }
                        return match reason {
                            TerminatedReason::UacCancel | TerminatedReason::UacBye
                                | TerminatedReason::UasBye => Ok(()),
                            TerminatedReason::Timeout => Err(SipError::Timeout("SIP dialog timed out")),
                            reason => Err(SipError::DialogEnded(reason)),
                        };
                    }
                    _ => {}
                }
            }
        }
    };
    match account {
        Some(account) => {
            tokio::select! {
                biased;
                result = registration::run(registration_endpoint, account, secure_registration, shutdown.clone(), call) => result,
                _ = flow_lost.cancelled() => Err(SipError::Closed("authenticated SIP registrar TLS connection closed")),
            }
        }
        None => call.await,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn socket() -> UdpSocket {
        UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap()
    }

    // A caller may hold these futures on a thread with a small stack, nest
    // them in its own state machine or move them into a task.
    #[tokio::test]
    async fn session_futures_hold_their_arguments_and_not_the_state_machine() {
        const LIMIT: usize = 2048;
        let peer = Ipv4Addr::LOCALHOST;
        let inbound = run_sip_session(socket().await, peer, vec![], SessionParams::default());
        let registered = run_registered_sip_session(
            socket().await,
            SipRegistration::new(
                SocketAddrV4::new(peer, 5060),
                "bot",
                "example.org",
                "secret",
            ),
            vec![],
            SessionParams::default(),
            CancellationToken::new(),
        );
        let outbound = run_outbound_sip_session(
            socket().await,
            SocketAddrV4::new(peer, 5060),
            "sip:agent@127.0.0.1",
            vec![],
            SessionParams::default(),
            CancellationToken::new(),
        );
        for (name, size) in [
            ("run_sip_session", std::mem::size_of_val(&inbound)),
            (
                "run_registered_sip_session",
                std::mem::size_of_val(&registered),
            ),
            ("run_outbound_sip_session", std::mem::size_of_val(&outbound)),
        ] {
            println!("{name}: {size} bytes");
            assert!(size < LIMIT, "{name} is a {size} byte future");
        }
    }
}
