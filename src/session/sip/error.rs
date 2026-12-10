// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use std::io;

use rsipstack::dialog::dialog::TerminatedReason;
use rsipstack::sip::StatusCode;

/// Errors from SIP signalling, registration, transfers and RTP media.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum SipError {
    /// The addresses, account, target or session parameters cannot describe
    /// a SIP session.
    #[error("{0}")]
    Config(&'static str),
    /// A socket or TLS stream operation failed.
    #[error(transparent)]
    Io(#[from] io::Error),
    /// TLS certificates, keys or trust anchors were not usable.
    #[cfg(feature = "sip-tls")]
    #[error(transparent)]
    Tls(#[from] super::tls::SipTlsError),
    /// The registrar refused the account's credentials.
    #[error("SIP REGISTER returned {0}")]
    Unauthorized(StatusCode),
    /// The peer answered a request with a failure status.
    #[error("SIP {method} returned {status}")]
    Rejected {
        method: &'static str,
        status: StatusCode,
    },
    /// The transfer target reported this final status for the referred call.
    #[error("SIP transfer target returned {0}")]
    TransferFailed(u16),
    /// A signalling step did not finish in time.
    #[error("{0}")]
    Timeout(&'static str),
    /// The peer's SIP, SDP or RTP cannot be used for this call.
    #[error("{0}")]
    Protocol(&'static str),
    /// The peer did not advertise an extension the operation needs.
    #[error("{0}")]
    Unsupported(&'static str),
    /// The call an operation refers to has ended.
    #[error("{0}")]
    NotConnected(&'static str),
    /// Another transfer command is still in progress.
    #[error("{0}")]
    Busy(&'static str),
    /// The endpoint, connection, call or pipeline behind an operation closed.
    #[error("{0}")]
    Closed(&'static str),
    /// The dialog ended for a reason other than a hangup.
    #[error("SIP dialog ended: {0:?}")]
    DialogEnded(TerminatedReason),
    /// SRTP keying or packet protection failed.
    #[error("{0}")]
    Srtp(&'static str),
    /// Output PCM is not in the negotiated telephony format.
    #[error("{0}")]
    InvalidFrame(&'static str),
    /// The SIP stack failed an operation.
    #[error(transparent)]
    Stack(Box<rsipstack::Error>),
    /// A stack or peer failure on a session with TLS signalling. Its
    /// description can quote text from the peer's SIP messages, which such a
    /// session keeps out of application errors and logs.
    #[error("SIP protocol operation failed")]
    Redacted,
    /// A session task panicked.
    #[error(transparent)]
    Task(#[from] tokio::task::JoinError),
}

impl From<rsipstack::Error> for SipError {
    fn from(error: rsipstack::Error) -> Self {
        Self::Stack(Box::new(error))
    }
}

impl SipError {
    /// Withhold peer-influenced detail when the session's signalling is
    /// confidential. A clear UDP session reports the failure verbatim.
    pub(super) fn sealed(self, confidential: bool) -> Self {
        match self {
            Self::Stack(_) | Self::Rejected { .. } | Self::DialogEnded(_) | Self::Task(_)
                if confidential =>
            {
                Self::Redacted
            }
            error => error,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn stack_failure() -> SipError {
        rsipstack::Error::Error("Call-ID: peer-chosen@example".into()).into()
    }

    #[test]
    fn only_a_confidential_session_withholds_stack_detail() {
        let clear = stack_failure().sealed(false);
        assert!(matches!(clear, SipError::Stack(_)));
        assert!(clear.to_string().contains("peer-chosen@example"));

        let sealed = stack_failure().sealed(true);
        assert!(matches!(sealed, SipError::Redacted));
        assert_eq!(sealed.to_string(), "SIP protocol operation failed");
        let rejected = SipError::Rejected {
            method: "REGISTER",
            status: StatusCode::Other(599, "peer text".into()),
        };
        assert!(matches!(rejected.sealed(true), SipError::Redacted));
    }

    #[test]
    fn local_conditions_keep_their_variant_on_a_confidential_session() {
        for error in [
            SipError::Config("SIP requires an IPv4 bind address"),
            SipError::Timeout("SIP REGISTER timed out"),
            SipError::Unauthorized(StatusCode::Forbidden),
            SipError::Closed("SIP endpoint closed"),
            SipError::Io(io::ErrorKind::AddrInUse.into()),
        ] {
            let before = std::mem::discriminant(&error);
            assert_eq!(before, std::mem::discriminant(&error.sealed(true)));
        }
    }
}
