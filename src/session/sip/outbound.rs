// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use std::{
    io,
    net::{Ipv4Addr, SocketAddr, SocketAddrV4},
    sync::Arc,
    time::Duration,
};

use rsipstack::{
    dialog::{dialog::DialogStateSender, dialog_layer::DialogLayer, invitation::InviteOption},
    sip::{Param, Scheme, Transport, Uri},
};
use tokio::{net::UdpSocket, time::timeout};
use tokio_util::sync::CancellationToken;

use super::{
    media_description, transfer, AudioFormat, Call, MediaPorts, Signaling, TelephoneEvents,
};
use crate::{processors::Processor, session::SessionParams};

pub(super) struct Destination {
    pub(super) peer: SocketAddrV4,
    uri: Uri,
}

/// Dial a SIP target through one trusted IPv4 UDP peer and run a pipeline on
/// the confirmed call. The remote peer must anchor the negotiated PCMU/8000
/// RTP at its own IP. Offering RFC 4733 telephone events is supported.
/// A confirmed call can supply a [super::consultation_dialog] reference for
/// an attended transfer. Cancel the token to withdraw a ringing INVITE or end
/// an established call.
pub async fn run_outbound_sip_session(
    socket: UdpSocket,
    peer: SocketAddrV4,
    target: &str,
    processors: Vec<Box<dyn Processor>>,
    params: SessionParams,
    shutdown: CancellationToken,
) -> io::Result<()> {
    let uri = transfer::plain_target(target)?;
    if !super::direct_unicast(*peer.ip())
        || peer.port() == 0
        || uri.scheme != Some(Scheme::Sip)
        || uri
            .params
            .iter()
            .any(|p| matches!(p, Param::Transport(t) if *t != Transport::Udp))
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "outbound native SIP requires an IPv4 UDP destination and SIP target",
        ));
    }
    // Constrain incoming UDP datagrams to the same proxy address and port used
    // for the INVITE and all in-dialog signaling.
    socket.connect(peer).await?;
    super::serve(
        Signaling::Udp(socket, Some(Destination { peer, uri })),
        *peer.ip(),
        processors,
        params,
        None,
        shutdown,
    )
    .await
}

pub(super) async fn establish(
    layer: &Arc<DialogLayer>,
    target: Destination,
    contact: &Uri,
    local: Ipv4Addr,
    events: DialogStateSender,
    shutdown: &CancellationToken,
) -> io::Result<Option<Call>> {
    if shutdown.is_cancelled() {
        return Ok(None);
    }
    let mut ports = MediaPorts::bind(
        local,
        None,
        AudioFormat::Pcmu(0),
        Some(TelephoneEvents::offer()),
        super::OfferedSecurity::Clear,
    )
    .await?;
    let options = InviteOption {
        caller: contact.clone(),
        callee: target.uri,
        destination: Some(SocketAddr::V4(target.peer).into()),
        contact: contact.clone(),
        content_type: Some("application/sdp".into()),
        offer: Some(ports.answer()?),
        ..Default::default()
    };
    let (dialog, mut invite) = layer
        .do_invite_async(options, events)
        .map_err(super::error)?;
    let result = tokio::select! {
        result = &mut invite => result.map_err(super::error)?.map_err(super::error)?,
        _ = shutdown.cancelled() => {
            // The stack defers CANCEL until a provisional response, and ACKs
            // and hangs up a racing success. Keep the endpoint serving until
            // that INVITE transaction has finished.
            dialog.hangup().await.map_err(super::error)?;
            let completion = timeout(Duration::from_secs(35), invite).await
                .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "SIP cancellation timed out"))?;
            completion.map_err(super::error)?.map_err(super::error)?;
            return Ok(None);
        }
    };
    let response = result.1.ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::TimedOut,
            "outbound SIP INVITE received no final response",
        )
    })?;
    if !(200..300).contains(&response.status_code.code()) {
        return Err(io::Error::other(format!(
            "SIP INVITE returned {}",
            response.status_code
        )));
    }
    let configured = async {
        let media = media_description(
            &response.headers,
            &response.body,
            *target.peer.ip(),
            true,
            false,
        )
        .filter(|m| {
            m.audio == AudioFormat::Pcmu(0) && m.events.is_none_or(|e| e.payload_type == 101)
        })
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "unsupported SIP answer or untrusted RTP address",
            )
        })?;
        ports.rtp.connect(media.remote).await?;
        ports.audio = media.audio;
        ports.events = media.events;
        Ok::<_, io::Error>(())
    }
    .await;
    if let Err(error) = configured {
        dialog.hangup().await.map_err(super::error)?;
        return Err(error);
    }
    Ok(Some(Call {
        dialog,
        ports: Some(ports),
        consultation_target: transfer::consultation_target(&response),
    }))
}
