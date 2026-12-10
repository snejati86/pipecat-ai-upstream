// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use std::fmt;

use webrtc::peer_connection::peer_connection_state::RTCPeerConnectionState;

use crate::audio::resampler::ResampleError;

/// A step of connection setup that has its own deadline.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SmallWebRtcStage {
    /// Gathering local ICE candidates for the SDP answer.
    IceGathering,
    /// ICE and DTLS on the answered peer connection.
    Connection,
    /// The client's data channel opening.
    DataChannel,
}

impl fmt::Display for SmallWebRtcStage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::IceGathering => "ICE gathering timed out",
            Self::Connection => "peer connection timed out",
            Self::DataChannel => "data channel did not open",
        })
    }
}

/// Errors from SmallWebRTC signalling, media negotiation and playback.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum SmallWebRtcError {
    /// The named peer connection was closed or replaced. Signalling for it
    /// should be answered as not found.
    #[error("peer connection closed")]
    Closed,
    /// The peer connection reached a terminal state before connecting.
    #[error("peer connection {0:?}")]
    State(RTCPeerConnectionState),
    #[error("{0}")]
    Timeout(SmallWebRtcStage),
    /// The offer has no audio section this transport can answer.
    #[error("SDP offer has no active audio with Opus/48000/2 or static PCMU")]
    NoSupportedAudio,
    /// A reoffer is missing the named BUNDLE ICE attribute.
    #[error("Missing {0} in reoffer")]
    MissingIceAttribute(&'static str),
    /// A reoffer's BUNDLE sections disagree on the named ICE attribute.
    #[error("Invalid BUNDLE {0} in reoffer")]
    InconsistentIceAttribute(&'static str),
    /// A reoffer changes negotiated media. The client must offer with `restart_pc`.
    #[error("Changing {0} requires restart_pc")]
    RestartRequired(&'static str),
    #[error("data channel unavailable")]
    DataChannelUnavailable,
    #[error("missing local description")]
    MissingLocalDescription,
    /// The session parameters cannot describe a session.
    #[error("{0}")]
    Config(&'static str),
    /// An output frame cannot be encoded for the negotiated media.
    #[error("{0}")]
    InvalidFrame(&'static str),
    /// The Opus codec failed.
    #[error(transparent)]
    Opus(#[from] moq_audio::Error),
    /// PCM could not be converted between the pipeline and codec sample rates.
    #[error(transparent)]
    Resample(#[from] ResampleError),
    /// The H.264 codec failed.
    #[cfg(feature = "smallwebrtc-video")]
    #[error(transparent)]
    H264(#[from] openh264::Error),
    /// The playback or camera encoder of a closed peer connection has stopped.
    #[error("{0} stopped")]
    MediaStopped(&'static str),
    /// The WebRTC stack rejected an operation.
    #[error(transparent)]
    WebRtc(webrtc::Error),
}

impl From<webrtc::Error> for SmallWebRtcError {
    fn from(error: webrtc::Error) -> Self {
        match error {
            webrtc::Error::ErrConnectionClosed => Self::Closed,
            error => Self::WebRtc(error),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_closed_connection_is_matchable_and_messages_name_the_failed_step() {
        assert!(matches!(
            SmallWebRtcError::from(webrtc::Error::ErrConnectionClosed),
            SmallWebRtcError::Closed
        ));
        assert!(matches!(
            SmallWebRtcError::from(webrtc::Error::ErrNoRemoteDescription),
            SmallWebRtcError::WebRtc(_)
        ));
        for (error, message) in [
            (
                SmallWebRtcError::Timeout(SmallWebRtcStage::IceGathering),
                "ICE gathering timed out",
            ),
            (
                SmallWebRtcError::State(RTCPeerConnectionState::Failed),
                "peer connection Failed",
            ),
            (
                SmallWebRtcError::MissingIceAttribute("ice-pwd"),
                "Missing ice-pwd in reoffer",
            ),
            (
                SmallWebRtcError::RestartRequired("video negotiation"),
                "Changing video negotiation requires restart_pc",
            ),
        ] {
            assert_eq!(error.to_string(), message);
        }
    }
}
