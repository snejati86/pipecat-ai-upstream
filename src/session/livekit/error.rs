// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use ::livekit::{prelude::RoomError, webrtc::RtcError};

use crate::audio::resampler::ResampleError;

/// Errors from joining a LiveKit room and exchanging media and messages with it.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum LiveKitError {
    /// The session parameters ask for a zero pipeline sample rate.
    #[error("LiveKit input audio sample rate must be positive")]
    InvalidSampleRate,
    /// The configured output camera is empty or larger than 4096 × 2160 pixels.
    #[error("unsupported LiveKit output video dimensions")]
    UnsupportedVideoDimensions,
    /// The capture handle already controls a running session.
    #[error("LiveKit video capture control already has an active session")]
    CaptureInUse,
    /// The capture handle is not installed in a running session.
    #[error("no active LiveKit video session")]
    NoVideoSession,
    /// An output audio frame has no sample rate or no channels.
    #[error("invalid LiveKit PCM16 audio frame")]
    InvalidAudio,
    /// An output transport message is neither a JSON object nor a string.
    #[error("LiveKit transport messages must contain an object or string")]
    InvalidMessage,
    /// The room refused the join, a publication or a data packet, or failed to close.
    #[error(transparent)]
    Room(Box<RoomError>),
    /// The published microphone refused a frame.
    #[error(transparent)]
    Rtc(#[from] RtcError),
    #[error("could not encode a LiveKit data message: {0}")]
    Json(#[from] serde_json::Error),
    #[error(transparent)]
    Resample(#[from] ResampleError),
    /// Closing the room was cancelled or panicked.
    #[error("LiveKit room shutdown did not complete: {0}")]
    Task(#[from] tokio::task::JoinError),
}

impl From<RoomError> for LiveKitError {
    fn from(error: RoomError) -> Self {
        Self::Room(Box::new(error))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn room_failures_keep_their_cause_and_local_conditions_are_matchable() {
        let error = LiveKitError::from(RoomError::TrackAlreadyPublished);
        assert!(matches!(
            &error,
            LiveKitError::Room(cause) if matches!(**cause, RoomError::TrackAlreadyPublished)
        ));
        assert_eq!(
            error.to_string(),
            RoomError::TrackAlreadyPublished.to_string()
        );
        let json = serde_json::from_str::<serde_json::Value>("{").unwrap_err();
        let error = LiveKitError::from(json);
        assert!(std::error::Error::source(&error).is_some());
        assert!(error.to_string().starts_with("could not encode"));
    }
}
