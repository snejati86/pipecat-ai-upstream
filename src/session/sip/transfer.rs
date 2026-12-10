// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use std::{
    fmt::Write,
    future::{pending, Future},
    sync::Arc,
    time::Duration,
};

use futures_util::future::BoxFuture;
use rsipstack::{
    dialog::{invite_dialog::InviteDialog, DialogId},
    sip::{Header, HeadersExt, Method, Param, Request, Scheme, StatusCode, Uri},
};
use tokio::{
    sync::{mpsc, oneshot},
    time::{timeout_at, Instant},
};

use tokio_util::sync::CancellationToken;

use super::SipError;
use crate::frames::{ExtensionFrame, FrameEnum};

const PLAIN_TARGET: &str =
    "expected a SIP or SIPS target URI without credentials or embedded headers";

/// Receipt for a downstream SIP transfer request.
pub struct SipTransferReceipt(oneshot::Receiver<Result<(), SipError>>);

impl SipTransferReceipt {
    /// Wait for the peer to accept the REFER and report a successful final
    /// status for the target call. A rejection or failed target leaves the
    /// original call active. Closing the session releases any waiting receipt.
    pub async fn wait(self) -> Result<(), SipError> {
        self.0
            .await
            .map_err(|_| SipError::Closed("SIP transfer ended with the call or pipeline"))?
    }
}

/// Create a downstream frame requesting an RFC 3515 blind transfer and its
/// receipt. Send the frame before awaiting the receipt in a separate task so
/// the pipeline can continue processing. Supports plain SIP/SIPS target URIs.
/// A transfer has up to 60 seconds to complete once signaling starts.
pub fn blind_transfer(target: &str) -> Result<(FrameEnum, SipTransferReceipt), SipError> {
    Ok(refer(
        Target::Blind(plain_target(target)?.to_string()),
        "SipBlindTransfer",
    ))
}

pub(super) fn plain_target(target: &str) -> Result<Uri, SipError> {
    let invalid = || SipError::Config(PLAIN_TARGET);
    if target.is_empty()
        || !target.is_ascii()
        || target
            .bytes()
            .any(|c| c.is_ascii_control() || c.is_ascii_whitespace() || b"<>\"?,".contains(&c))
    {
        return Err(invalid());
    }
    let uri = Uri::try_from(target).map_err(|_| invalid())?;
    if !matches!(uri.scheme, Some(Scheme::Sip | Scheme::Sips))
        || uri.host_with_port.host.to_string().is_empty()
        || uri
            .auth
            .as_ref()
            .is_some_and(|auth| auth.password.is_some() || auth.user.is_empty())
        || uri
            .params
            .iter()
            .any(|param| matches!(param, Param::Method(method) if *method != Method::Invite))
        || !uri.headers.is_empty()
    {
        return Err(invalid());
    }
    Ok(uri)
}

/// An opaque reference to the remote party in a confirmed consultation call.
#[derive(Clone)]
pub struct SipConsultation(Arc<ConsultationDialog>);

struct ConsultationDialog {
    id: DialogId,
    target: Uri,
    ended: CancellationToken,
}

/// Why a call cannot be the consultation leg of an attended transfer.
#[derive(Clone, Copy, Debug)]
pub(super) enum NoConsultation {
    /// The peer did not advertise RFC 3891 Replaces.
    Replaces,
    /// The peer did not supply exactly one well-formed Contact.
    Contact,
    /// The peer's Contact is not a plain SIP or SIPS URI.
    Target,
}

impl From<NoConsultation> for SipError {
    fn from(reason: NoConsultation) -> Self {
        match reason {
            NoConsultation::Replaces => {
                Self::Unsupported("consultation peer did not advertise Replaces")
            }
            NoConsultation::Contact => Self::Protocol("consultation requires one Contact"),
            NoConsultation::Target => Self::Config(PLAIN_TARGET),
        }
    }
}

pub(super) fn consultation_target(invite: &impl HeadersExt) -> Result<Uri, NoConsultation> {
    let supports_replaces = invite.headers().iter().any(|header| {
        let options = match header {
            Header::Supported(value) => value.value(),
            Header::Require(value) => value.value(),
            _ => return false,
        };
        options
            .split(',')
            .any(|name| name.trim().eq_ignore_ascii_case("replaces"))
    });
    if !supports_replaces {
        return Err(NoConsultation::Replaces);
    }
    let contacts = invite
        .typed_contact_headers()
        .map_err(|_| NoConsultation::Contact)?;
    let [contact] = contacts.as_slice() else {
        return Err(NoConsultation::Contact);
    };
    plain_target(&contact.uri.to_string()).map_err(|_| NoConsultation::Target)
}

impl SipConsultation {
    fn capture(
        dialog: &InviteDialog,
        peer: &Result<Uri, NoConsultation>,
        ended: &CancellationToken,
    ) -> Result<Self, SipError> {
        let target = peer.clone()?;
        let id = dialog.id();
        let token = |c: u8| c.is_ascii_alphanumeric() || b"-.!%*_+`'~".contains(&c);
        let word = |part: &str| {
            !part.is_empty()
                && part
                    .bytes()
                    .all(|c| token(c) || br#"()<>:\"/[]?{}"#.contains(&c))
        };
        let mut parts = id.call_id.split('@');
        if !parts.next().is_some_and(word)
            || parts.next().is_some_and(|part| !word(part))
            || parts.next().is_some()
            || [&id.local_tag, &id.remote_tag]
                .iter()
                .any(|tag| tag.is_empty() || !tag.bytes().all(token))
        {
            return Err(SipError::Protocol(
                "invalid SIP consultation dialog identifiers",
            ));
        }
        Ok(Self(Arc::new(ConsultationDialog {
            id,
            target,
            ended: ended.clone(),
        })))
    }

    fn active(&self) -> Result<(), SipError> {
        if self.0.ended.is_cancelled() {
            return Err(SipError::NotConnected("SIP consultation call has ended"));
        }
        Ok(())
    }
}

/// Send the frame downstream on the consultation leg, then await its confirmed
/// dialog reference from another task. Its peer must advertise RFC 3891 Replaces.
pub fn consultation_dialog() -> (
    FrameEnum,
    impl Future<Output = Result<SipConsultation, SipError>>,
) {
    let (tx, rx) = oneshot::channel();
    let frame = ExtensionFrame::new(
        Box::new(TransferCommand::Consultation(tx)),
        "SipConsultationDialog",
    )
    .with_uninterruptible(true);
    (frame.into(), async {
        rx.await
            .map_err(|_| SipError::Closed("SIP consultation ended with the pipeline"))?
    })
}

/// Request an attended transfer on the original call using a separate, active
/// consultation dialog. Both parties must already have a confirmed call with
/// a native session. Supply the returned frame to the original pipeline.
/// A successful receipt confirms the referee established the replacement call.
pub fn attended_transfer(
    consultation: &SipConsultation,
) -> Result<(FrameEnum, SipTransferReceipt), SipError> {
    consultation.active()?;
    Ok(refer(
        Target::Attended(consultation.clone()),
        "SipAttendedTransfer",
    ))
}

enum Target {
    Blind(String),
    Attended(SipConsultation),
}

impl Target {
    fn refer_to(&self, original: &DialogId) -> Result<String, SipError> {
        match self {
            Self::Blind(uri) => Ok(format!("<{uri}>")),
            Self::Attended(consultation) => {
                consultation.active()?;
                let id = &consultation.0.id;
                if id == original {
                    return Err(SipError::Config(
                        "SIP consultation must be a different call",
                    ));
                }
                // The replacement INVITE is received by the consultation peer.
                // Its local tag is our remote tag (RFC 3891, section 3).
                let value = format!(
                    "{};to-tag={};from-tag={}",
                    id.call_id, id.remote_tag, id.local_tag
                );
                let mut target = format!("<{}?Replaces=", consultation.0.target);
                for byte in value.bytes() {
                    if byte.is_ascii_alphanumeric() || b"-._~".contains(&byte) {
                        target.push(char::from(byte));
                    } else {
                        write!(target, "%{byte:02X}").expect("writing to String");
                    }
                }
                // RFC 5589 section 7.3 asks the referee to require Replaces on the new INVITE.
                target.push_str("&Require=replaces>");
                Ok(target)
            }
        }
    }
}

fn refer(target: Target, name: &'static str) -> (FrameEnum, SipTransferReceipt) {
    let (result, receipt) = oneshot::channel();
    let command = TransferCommand::Refer(TransferRequest { target, result });
    let frame = ExtensionFrame::new(Box::new(command), name).with_uninterruptible(true);
    (frame.into(), SipTransferReceipt(receipt))
}

pub(super) enum TransferCommand {
    Refer(TransferRequest),
    Consultation(oneshot::Sender<Result<SipConsultation, SipError>>),
}

impl TransferCommand {
    pub(super) fn enqueue(frame: ExtensionFrame, sender: &mpsc::Sender<Self>) {
        if let Ok(command) = frame.data.downcast::<Self>() {
            if let Err(mpsc::error::TrySendError::Full(command)) = sender.try_send(*command) {
                let busy = SipError::Busy("SIP transfer command queue is busy");
                match command {
                    Self::Refer(request) => {
                        let _ = request.result.send(Err(busy));
                    }
                    Self::Consultation(result) => {
                        let _ = result.send(Err(busy));
                    }
                }
            }
        }
    }
}

pub(super) struct TransferRequest {
    target: Target,
    result: oneshot::Sender<Result<(), SipError>>,
}

struct Pending {
    result: oneshot::Sender<Result<(), SipError>>,
    deadline: Instant,
    cseq: u32,
    allow_no_id: bool,
    acceptance: Option<BoxFuture<'static, Result<(), SipError>>>,
    final_code: Option<u16>,
}

#[derive(Default)]
pub(super) struct Transfers {
    current: Option<Pending>,
    attempted: bool,
    /// Whether receipts withhold peer-influenced failure detail.
    confidential: bool,
}

impl Transfers {
    pub(super) fn new(confidential: bool) -> Self {
        Self {
            confidential,
            ..Default::default()
        }
    }

    pub(super) fn start(
        &mut self,
        command: TransferCommand,
        dialog: &InviteDialog,
        peer: &Result<Uri, NoConsultation>,
        ended: &CancellationToken,
    ) {
        let request = match command {
            TransferCommand::Consultation(result) => {
                let _ = result.send(SipConsultation::capture(dialog, peer, ended));
                return;
            }
            TransferCommand::Refer(request) => request,
        };
        if self.current.is_some() {
            let _ = request
                .result
                .send(Err(SipError::Busy("a SIP transfer is already pending")));
            return;
        }
        let target = match request.target.refer_to(&dialog.id()) {
            Ok(target) => target,
            Err(error) => {
                let _ = request.result.send(Err(error));
                return;
            }
        };
        let dialog = dialog.clone();
        // This request is the only new local in-dialog transaction while the
        // call remains active. Match even a NOTIFY that races the REFER 202.
        let cseq = dialog.snapshot().local_cseq.wrapping_add(1);
        let acceptance = Box::pin(async move {
            let response = dialog
                .refer(target, None, None)
                .await?
                .ok_or(SipError::Protocol("missing SIP REFER response"))?;
            if (200..300).contains(&response.status_code.code()) {
                Ok(())
            } else {
                Err(SipError::Rejected {
                    method: "REFER",
                    status: response.status_code,
                })
            }
        });
        self.current = Some(Pending {
            result: request.result,
            deadline: Instant::now() + Duration::from_secs(60),
            cseq,
            allow_no_id: !self.attempted,
            acceptance: Some(acceptance),
            final_code: None,
        });
        self.attempted = true;
    }

    pub(super) fn notify(&mut self, request: &Request) -> StatusCode {
        let Some(current) = self.current.as_mut() else {
            return StatusCode::CallTransactionDoesNotExist;
        };
        match notification(request, current.cseq, current.allow_no_id) {
            Ok(final_code) => {
                if current.final_code.is_none() {
                    current.final_code = final_code;
                }
                StatusCode::OK
            }
            Err(code) => code,
        }
    }

    /// A successful terminal NOTIFY and a successful REFER response may
    /// arrive in either order. Cancellation by select! preserves both.
    pub(super) async fn finished(&mut self) -> bool {
        let confidential = self.confidential;
        let Some(current) = self.current.as_mut() else {
            return pending().await;
        };
        let result = timeout_at(current.deadline, async {
            if let Some(acceptance) = &mut current.acceptance {
                acceptance.await?;
                current.acceptance = None;
            }
            match current.final_code {
                Some(200..=299) => Ok(()),
                Some(code) => Err(SipError::TransferFailed(code)),
                None => pending().await,
            }
        })
        .await
        .unwrap_or(Err(SipError::Timeout("SIP transfer timed out")))
        .map_err(|error| error.sealed(confidential));
        let transferred = result.is_ok();
        let completed = self.current.take().expect("active transfer");
        let _ = completed.result.send(result);
        transferred
    }
}

fn notification(
    request: &Request,
    expected: u32,
    allow_no_id: bool,
) -> Result<Option<u16>, StatusCode> {
    let mut event = None;
    let mut state = None;
    let mut mime = None;
    for header in request.headers.iter() {
        let duplicate = match header {
            Header::Event(h) => event.replace(h.value()),
            Header::SubscriptionState(h) => state.replace(h.value()),
            Header::ContentType(h) => mime.replace(h.value()),
            _ => None,
        };
        if duplicate.is_some() {
            return Err(StatusCode::BadRequest);
        }
    }
    let mut parts = event
        .ok_or(StatusCode::BadRequest)?
        .split(';')
        .map(str::trim);
    if !parts
        .next()
        .is_some_and(|name| name.eq_ignore_ascii_case("refer"))
    {
        return Err(StatusCode::BadEvent);
    }
    let mut found_id = false;
    for parameter in parts {
        let (name, value) = parameter.split_once('=').unwrap_or((parameter, ""));
        if name.trim().eq_ignore_ascii_case("id") {
            if found_id || value.trim().parse::<u32>().ok() != Some(expected) {
                return Err(StatusCode::CallTransactionDoesNotExist);
            }
            found_id = true;
        }
    }
    if !found_id && !allow_no_id {
        return Err(StatusCode::CallTransactionDoesNotExist);
    }
    if !mime
        .and_then(|m| m.split(';').next())
        .is_some_and(|v| v.trim().eq_ignore_ascii_case("message/sipfrag"))
    {
        return Err(StatusCode::UnsupportedMediaType);
    }
    let state = state
        .and_then(|s| s.split(';').next())
        .ok_or(StatusCode::BadRequest)?
        .trim();
    let line = request
        .body
        .split(|byte| *byte == b'\n')
        .next()
        .unwrap_or_default();
    let mut words = std::str::from_utf8(line)
        .map_err(|_| StatusCode::BadRequest)?
        .split_ascii_whitespace();
    if words.next() != Some("SIP/2.0") {
        return Err(StatusCode::BadRequest);
    }
    let code = words
        .next()
        .filter(|value| value.len() == 3)
        .and_then(|v| v.parse::<u16>().ok())
        .ok_or(StatusCode::BadRequest)?;
    if state.eq_ignore_ascii_case("terminated") && (200..700).contains(&code) {
        Ok(Some(code))
    } else if (state.eq_ignore_ascii_case("active") || state.eq_ignore_ascii_case("pending"))
        && (100..200).contains(&code)
    {
        Ok(None)
    } else {
        Err(StatusCode::BadRequest)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_blind_targets_and_rejects_embedded_headers_or_passwords() {
        for target in [
            "sip:agent@127.0.0.1:5060",
            "sips:agent@example.org;transport=tls",
        ] {
            assert!(blind_transfer(target).is_ok(), "{target}");
        }
        for target in [
            "tel:5555",
            "sip:a\r\nFoo: b",
            "sip:a@b?Replaces=dialog",
            "sip:a:p@b",
            "sip:a@b;method=BYE",
            "<sip:agent@b>",
        ] {
            assert!(blind_transfer(target).is_err(), "{target:?}");
        }
    }

    #[test]
    fn attended_target_encodes_dialog_in_remote_orientation_and_rejects_self() {
        let id = DialogId {
            call_id: "consult+call@localhost".into(),
            local_tag: "rust%tag".into(),
            remote_tag: "peer-tag".into(),
        };
        let ended = CancellationToken::new();
        let target = Target::Attended(SipConsultation(Arc::new(ConsultationDialog {
            id: id.clone(),
            target: plain_target("sip:agent@localhost").unwrap(),
            ended: ended.clone(),
        })));
        assert!(matches!(target.refer_to(&id), Err(SipError::Config(_))));
        let original = DialogId {
            call_id: "original".into(),
            ..id
        };
        assert_eq!(target.refer_to(&original).unwrap(), "<sip:agent@localhost?Replaces=consult%2Bcall%40localhost%3Bto-tag%3Dpeer-tag%3Bfrom-tag%3Drust%25tag&Require=replaces>");
        ended.cancel();
        assert!(matches!(
            target.refer_to(&original),
            Err(SipError::NotConnected(_))
        ));
    }

    #[tokio::test]
    async fn timeout_resolves_receipt_and_does_not_close_call() {
        let (result, receipt) = oneshot::channel();
        let mut transfers = Transfers {
            confidential: false,
            attempted: true,
            current: Some(Pending {
                result,
                cseq: 25,
                allow_no_id: true,
                deadline: Instant::now(),
                acceptance: None,
                final_code: None,
            }),
        };
        assert!(!transfers.finished().await);
        assert!(matches!(
            SipTransferReceipt(receipt).wait().await,
            Err(SipError::Timeout(_))
        ));
        assert!(transfers.current.is_none());
    }
}
