// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

/// Why a client request was rejected. The display text is the `error` string
/// reported to the client.
#[derive(Debug, thiserror::Error)]
pub(super) enum RtviError {
    #[error("Invalid RTVI transport message: {0}")]
    Envelope(#[source] serde_json::Error),
    #[error("Unsupported type {0}")]
    UnsupportedType(String),
    #[error(transparent)]
    Payload(#[from] serde_json::Error),
    #[error("Missing or incompatible RTVI protocol version")]
    IncompatibleVersion,
    #[error("Missing client-message type")]
    MissingClientMessageType,
    #[error("Invalid function call result")]
    InvalidFunctionCallResult,
    #[error("dtmf requires a nonempty list of buttons")]
    MissingDtmfButtons,
    #[error("invalid dtmf button")]
    InvalidDtmfButton,
    #[error("invalid channel count")]
    InvalidChannelCount,
    #[error("invalid sample rate")]
    InvalidSampleRate,
    #[error("missing base64Audio")]
    MissingAudio,
    #[error("missing base64AudioBatch")]
    MissingAudioBatch,
    #[error("invalid Base64 audio")]
    InvalidAudioEncoding,
    #[error("audio must be sample-aligned PCM16")]
    MisalignedAudio,
    #[error("Invalid file MIME type")]
    InvalidFileMimeType,
    #[error(transparent)]
    InvalidDataUrl(#[from] crate::utils::helpers::DataUrlError),
    #[error("Invalid base64 file data")]
    InvalidFileEncoding,
    #[error("Missing file URL")]
    MissingFileUrl,
    #[error("Could not apply preceding input and output settings before the document")]
    DocumentOrdering,
}
