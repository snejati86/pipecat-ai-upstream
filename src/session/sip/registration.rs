// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use std::future::Future;
use std::io;
use std::net::SocketAddrV4;
use std::time::Duration;

use rsipstack::dialog::{authenticate::Credential, registration::Registration};
use rsipstack::sip::{Auth, Param, Transport, Uri};
use rsipstack::transaction::endpoint::EndpointInnerRef;
use tokio::time::{sleep, timeout};
use tokio_util::sync::CancellationToken;

/// A SIP account registered with one trusted registrar/proxy. The domain
/// is the SIP account domain (optionally with a port). Packets always go to
/// `registrar`, including challenge responses when the domain is a DNS name.
pub struct SipRegistration {
    /// Concrete trusted registrar/proxy endpoint.
    pub registrar: SocketAddrV4,
    /// Username of the SIP address of record.
    pub user: String,
    /// Domain of the SIP address of record.
    pub domain: String,
    /// Optional Digest username, when different from the address of record.
    pub auth_user: Option<String>,
    /// Digest password. The client only supplies credentials after a challenge.
    pub password: String,
    /// Requested binding lifetime in seconds. Defaults to 240.
    pub expires: u32,
}

impl SipRegistration {
    /// Create an account using the address-of-record username for Digest.
    pub fn new(
        registrar: SocketAddrV4,
        user: impl Into<String>,
        domain: impl Into<String>,
        password: impl Into<String>,
    ) -> Self {
        Self {
            registrar,
            user: user.into(),
            domain: domain.into(),
            auth_user: None,
            password: password.into(),
            expires: 240,
        }
    }

    pub(super) fn target(&self) -> io::Result<Uri> {
        let invalid = || {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid SIP registration account or registrar",
            )
        };
        if self.registrar.port() == 0
            || self.expires == 0
            || self.user.is_empty()
            || self.domain.is_empty()
            || self
                .domain
                .chars()
                .any(|c| c.is_whitespace() || c.is_control())
            || self
                .user
                .chars()
                .any(|c| c.is_whitespace() || c.is_control() || "@:;?<>\r\n\"\\".contains(c))
            || self
                .auth_user
                .as_deref()
                .is_some_and(|s| s.chars().any(char::is_control))
        {
            return Err(invalid());
        }
        let uri = Uri::try_from(format!("sip:{}", self.domain).as_str()).map_err(|_| invalid())?;
        if uri.auth.is_some()
            || !uri.headers.is_empty()
            || !uri.params.is_empty()
            || uri.host_with_port.to_string() != self.domain
        {
            return Err(invalid());
        }
        Ok(uri)
    }
}

async fn update(registration: &mut Registration, target: &Uri, expires: u32) -> io::Result<()> {
    // SIP's default UDP non-INVITE transaction timeout is 64 * T1 (32 s).
    let response = timeout(
        Duration::from_secs(35),
        registration.register(target.clone(), Some(expires)),
    )
    .await
    .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "SIP REGISTER timed out"))?
    .map_err(super::error)?;
    match response.status_code.code() {
        200..=299 if expires == 0 || registration.expires() > 0 => Ok(()),
        200..=299 => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "registrar granted a zero-second binding",
        )),
        401 | 403 | 407 => Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!("SIP REGISTER returned {}", response.status_code),
        )),
        _ => Err(super::error(format!(
            "SIP REGISTER returned {}",
            response.status_code
        ))),
    }
}

pub(super) async fn run(
    endpoint: EndpointInnerRef,
    account: SipRegistration,
    secure_local: Option<SocketAddrV4>,
    shutdown: CancellationToken,
    call: impl Future<Output = io::Result<()>>,
) -> io::Result<()> {
    let mut target = account.target()?;
    if shutdown.is_cancelled() {
        return Ok(());
    }
    // rsipstack selects the REGISTER proxy transport from this URI parameter.
    // Carry it on Contact through the challenge and renewal transactions too.
    let contact = secure_local.map(|local| {
        target.params.push(Param::Transport(Transport::Tls));
        let mut contact = target.clone();
        contact.auth = Some(Auth {
            user: account.user.clone(),
            password: None,
        });
        contact.host_with_port = std::net::SocketAddr::V4(local).into();
        contact.into()
    });
    let credential = Credential {
        username: account.user,
        auth_username: account.auth_user,
        password: account.password,
        realm: None,
    };
    let mut registration = Registration::new(endpoint, Some(credential));
    registration.outbound_proxy = Some(account.registrar.into());
    registration.contact = contact;
    let initial = tokio::select! {
        result = update(&mut registration, &target, account.expires) => Some(result),
        _ = shutdown.cancelled() => None,
    };
    let result = match initial {
        None => Ok(()),
        Some(Err(err)) => return Err(err),
        Some(Ok(())) => {
            tokio::pin!(call);
            let refresh = async {
                loop {
                    // The registrar can grant less time than requested.
                    sleep(Duration::from_millis(
                        750 * u64::from(registration.expires()),
                    ))
                    .await;
                    if let Err(err) = update(&mut registration, &target, account.expires).await {
                        break err;
                    }
                }
            };
            tokio::select! {
                result = &mut call => result,
                result = refresh => {
                    shutdown.cancel();
                    let _ = call.await;
                    Err(result)
                }
            }
        }
    };
    let removed = update(&mut registration, &target, 0).await;
    result.and(removed)
}
