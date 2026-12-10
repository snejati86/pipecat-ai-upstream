// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use crate::audio::resampler::ResampleError;

/// Errors from TLS, WebTransport, MoQ tracks, or the negotiated media format.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum MoqError {
    /// The URL, broadcast paths, track names or sample rate cannot describe a session.
    #[error("{0}")]
    Config(&'static str),
    /// The relay URL could not be parsed.
    #[error(transparent)]
    Url(<reqwest::Url as std::str::FromStr>::Err),
    /// The local TLS identity or trust store could not be used, or the peer's
    /// certificate was rejected. A redial cannot succeed.
    #[error(transparent)]
    Tls(moq_tokio::Error),
    /// The peer answered the connection attempt with rejected credentials, a
    /// refused redirect or a terminal HTTP status.
    #[error(transparent)]
    Refused(moq_tokio::Error),
    /// The peer denied access to a broadcast or track.
    #[error(transparent)]
    Unauthorized(moq_net::Error),
    /// The connection could not be established, or was lost.
    #[error(transparent)]
    Connection(moq_tokio::Error),
    /// An established session, broadcast or track failed.
    #[error(transparent)]
    Session(moq_net::Error),
    /// The configured connection timeout passed before the peer was ready.
    #[error("MoQ connection timed out")]
    Timeout,
    /// Opus encoding or decoding failed.
    #[error(transparent)]
    Audio(#[from] moq_audio::Error),
    /// The catalog or one of its renditions could not be published or read.
    #[error(transparent)]
    Catalog(#[from] moq_mux::Error),
    /// The JSON transcript track could not be read.
    #[error(transparent)]
    Transcript(#[from] moq_json::Error),
    /// PCM could not be converted between the pipeline and Opus sample rates.
    #[error(transparent)]
    Resample(#[from] ResampleError),
    /// The audio presentation time no longer fits a MoQ timestamp.
    #[error("audio presentation time exceeds the MoQ timestamp range")]
    TimestampRange,
    /// An output frame cannot be published on its track.
    #[error("{0}")]
    InvalidFrame(&'static str),
    /// The peer's catalog ended without offering an Opus rendition.
    #[error("audio catalog closed before advertising Opus")]
    NoOpusRendition,
    /// A frame was forwarded while no connection was established.
    #[error("no active MoQ link")]
    NotConnected,
    /// The listener stopped accepting peers.
    #[error("MoQ listener closed")]
    ListenerClosed,
    /// A peer connection task failed.
    #[error(transparent)]
    Task(#[from] tokio::task::JoinError),
}

impl MoqError {
    /// Whether a new connection attempt can succeed where this one failed.
    /// Rejected certificates and credentials, configuration errors and an
    /// exhausted timeout are final.
    pub fn is_transient(&self) -> bool {
        matches!(
            self,
            Self::Connection(_)
                | Self::Session(_)
                | Self::Audio(_)
                | Self::Catalog(_)
                | Self::Transcript(_)
        )
    }
}

impl From<moq_tokio::Error> for MoqError {
    fn from(error: moq_tokio::Error) -> Self {
        use moq_tokio::Error;
        if error.is_auth() || matches!(error, Error::PinnedRedirect | Error::RefusedRedirect(_)) {
            return Self::Refused(error);
        }
        if matches!(error, Error::Tls(_)) {
            return Self::Tls(error);
        }
        if let Some(status) = error.status() {
            return if matches!(status, 408 | 429 | 502 | 503 | 504) {
                Self::Connection(error)
            } else {
                Self::Refused(error)
            };
        }
        if reports_tls_failure(&error) {
            return Self::Tls(error);
        }
        match error {
            Error::MoqNet(session) => session.into(),
            error => Self::Connection(error),
        }
    }
}

impl From<moq_net::Error> for MoqError {
    fn from(error: moq_net::Error) -> Self {
        use moq_net::{Error, SessionError};
        match error {
            Error::Unauthorized | Error::Session(SessionError::Unauthorized) => {
                Self::Unauthorized(error)
            }
            error => Self::Session(error),
        }
    }
}

impl From<tokio::time::error::Elapsed> for MoqError {
    fn from(_: tokio::time::error::Elapsed) -> Self {
        Self::Timeout
    }
}

/// The QUIC backend reports a failed handshake, including a certificate that
/// does not match the configured roots or pins and a TLS alert from the peer,
/// only as the text of its connection error. This is the one place that reads
/// that text; every later decision matches on [`MoqError::Tls`].
fn reports_tls_failure(error: &moq_tokio::Error) -> bool {
    let message = error.to_string().to_ascii_lowercase();
    [
        "cryptographic handshake failed",
        "certificate",
        "fingerprint",
    ]
    .iter()
    .any(|marker| message.contains(marker))
}

#[cfg(test)]
mod tests {
    use super::*;
    use moq_tokio::ConnectError;

    fn backend(message: &str) -> moq_tokio::Error {
        moq_tokio::Error::Reconnect(message.into())
    }

    #[test]
    fn connection_errors_are_classified_once_into_final_and_transient_variants() {
        for message in [
            "the cryptographic handshake failed: error 42",
            "invalid peer certificate: UnknownIssuer",
            "server Fingerprint does not match a pinned value",
        ] {
            let error = MoqError::from(backend(message));
            assert!(matches!(error, MoqError::Tls(_)), "{message}");
            assert!(!error.is_transient());
            assert_eq!(error.to_string(), message);
        }
        let lost = MoqError::from(backend("connection reset by peer"));
        assert!(matches!(lost, MoqError::Connection(_)));
        assert!(lost.is_transient());

        for refused in [
            moq_tokio::Error::Connect(ConnectError::Unauthorized),
            moq_tokio::Error::Connect(ConnectError::Forbidden),
            moq_tokio::Error::PinnedRedirect,
            moq_tokio::Error::RefusedRedirect("certificate".into()),
        ] {
            let error = MoqError::from(refused);
            assert!(matches!(error, MoqError::Refused(_)), "{error}");
            assert!(!error.is_transient());
        }
    }

    #[test]
    fn session_errors_redial_unless_the_peer_denied_access() {
        for denied in [
            moq_net::Error::Unauthorized,
            moq_net::Error::Session(moq_net::SessionError::Unauthorized),
        ] {
            let error = MoqError::from(denied);
            assert!(matches!(error, MoqError::Unauthorized(_)));
            assert!(!error.is_transient());
            // The connection layer wraps the same refusal after a handshake.
            assert!(
                !MoqError::from(moq_tokio::Error::MoqNet(moq_net::Error::Unauthorized))
                    .is_transient()
            );
        }
        for lost in [moq_net::Error::Closed, moq_net::Error::Timeout] {
            assert!(MoqError::from(lost.clone()).is_transient());
            assert!(matches!(
                MoqError::from(moq_tokio::Error::MoqNet(lost)),
                MoqError::Session(_)
            ));
        }
        assert!(!MoqError::Timeout.is_transient());
        assert!(!MoqError::Config("invalid").is_transient());
        assert!(!MoqError::ListenerClosed.is_transient());
    }
}
