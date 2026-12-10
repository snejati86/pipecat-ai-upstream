// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! The secure-signalling interface of a build without `sip-tls`. No session
//! can be given a TLS transport there, so [`Transport`] has no value.

use std::io;
use std::net::{Ipv4Addr, SocketAddr};

use rsipstack::transaction::{endpoint::EndpointInnerRef, EndpointBuilder};
use rsipstack::transport::SipAddr;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

use super::SipError;

pub(super) enum Transport {}

impl Transport {
    pub(super) fn requires_sdes(&self) -> bool {
        match *self {}
    }

    pub(super) fn local_addr(&self) -> io::Result<SocketAddr> {
        match *self {}
    }

    pub(super) fn next_hop(&self) -> io::Result<Option<SipAddr>> {
        match *self {}
    }

    pub(super) async fn attach(
        self,
        _endpoint: &EndpointInnerRef,
        _trusted_peer: Ipv4Addr,
        _stop: &CancellationToken,
        _tasks: &mut JoinSet<Result<(), SipError>>,
    ) -> Result<(), SipError> {
        match self {}
    }
}

pub(super) fn watch_registrar_flow(_builder: &mut EndpointBuilder, _lost: CancellationToken) {}
