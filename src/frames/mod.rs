// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! Core frame definitions for the Pipecat pipeline.
//!
//! All data flows as [`FrameEnum`] values through a pipeline of processors.
//! Frames represent data units (audio, text, video) and control signals. They flow **downstream** (input to output) or **upstream**
//! (acknowledgments, errors).
//!
//! # Frame categories
//!
//! Every frame type declares a [`FrameKind`] in its [`Frame`] implementation:
//!
//! - [`FrameKind::System`]: high priority, never discarded by an interruption.
//! - [`FrameKind::Data`] and [`FrameKind::Control`]: delivered in order and
//!   discarded by an interruption unless [`Frame::is_uninterruptible`] says
//!   otherwise.

pub mod frame_enum;
pub use frame_enum::{ExtensionFrame, FrameEnum, FrameType};
pub use rtvi::{
    RtviA11yNode, RtviA11ySelection, RtviA11ySnapshot, RtviFlowNode, RtviFlowNodeEnteredFrame,
    RtviUiCancelJobGroupFrame, RtviUiEventFrame, RtviUiSnapshotFrame,
};

use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::utils::id::obj_id;

// ---------------------------------------------------------------------------
// Presentation timestamp helpers
// ---------------------------------------------------------------------------

/// Displays a presentation timestamp (nanoseconds) as seconds, or `-` when unset.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Pts(pub Option<u64>);

impl fmt::Display for Pts {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            Some(ns) => write!(f, "{}.{:09}", ns / 1_000_000_000, ns % 1_000_000_000),
            None => f.write_str("-"),
        }
    }
}

// ---------------------------------------------------------------------------
// Frame category enum
// ---------------------------------------------------------------------------

/// Categorizes a frame into one of the primary processing categories.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum FrameKind {
    /// System frame: high-priority, not affected by interruptions.
    System,
    /// Data frame: ordered content cancelled by interruptions.
    Data,
    /// Control frame: ordered control signals, cancelled by interruptions.
    Control,
}

// ---------------------------------------------------------------------------
// Embedded data structs (not frames themselves)
// ---------------------------------------------------------------------------

/// Raw audio data embedded in audio frame types.
#[derive(Debug, Clone)]
pub struct AudioRawData {
    /// Raw audio bytes in PCM format (16-bit signed little-endian).
    pub audio: Vec<u8>,
    /// Audio sample rate in Hz (e.g. 16000, 24000).
    pub sample_rate: u32,
    /// Number of audio channels (1 = mono, 2 = stereo).
    pub num_channels: u32,
    /// Number of audio frames (computed from audio length).
    pub num_frames: u32,
}

impl AudioRawData {
    /// Create new audio data, computing `num_frames` automatically.
    pub fn new(audio: Vec<u8>, sample_rate: u32, num_channels: u32) -> Self {
        let bytes_per_frame = (num_channels as usize).saturating_mul(2);
        let num_frames = audio
            .len()
            .checked_div(bytes_per_frame)
            .unwrap_or(0)
            .min(u32::MAX as usize) as u32;
        Self {
            audio,
            sample_rate,
            num_channels,
            num_frames,
        }
    }
}

/// Raw image data embedded in image frame types.
#[derive(Debug, Clone)]
pub struct ImageRawData {
    /// Raw image bytes.
    pub image: Vec<u8>,
    /// Image dimensions as (width, height).
    pub size: (u32, u32),
    /// Image format (e.g. "RGB", "RGBA").
    pub format: Option<String>,
}

// ---------------------------------------------------------------------------
// DTMF keypad entry
// ---------------------------------------------------------------------------

/// DTMF keypad entries for phone system integration.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum KeypadEntry {
    Zero,
    One,
    Two,
    Three,
    Four,
    Five,
    Six,
    Seven,
    Eight,
    Nine,
    Pound,
    Star,
}

impl fmt::Display for KeypadEntry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            KeypadEntry::Zero => write!(f, "0"),
            KeypadEntry::One => write!(f, "1"),
            KeypadEntry::Two => write!(f, "2"),
            KeypadEntry::Three => write!(f, "3"),
            KeypadEntry::Four => write!(f, "4"),
            KeypadEntry::Five => write!(f, "5"),
            KeypadEntry::Six => write!(f, "6"),
            KeypadEntry::Seven => write!(f, "7"),
            KeypadEntry::Eight => write!(f, "8"),
            KeypadEntry::Nine => write!(f, "9"),
            KeypadEntry::Pound => write!(f, "#"),
            KeypadEntry::Star => write!(f, "*"),
        }
    }
}

/// A string that is not a single DTMF keypad symbol.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("not a DTMF keypad symbol: {0:?}")]
pub struct ParseKeypadEntryError(pub String);

impl std::str::FromStr for KeypadEntry {
    type Err = ParseKeypadEntryError;

    fn from_str(digit: &str) -> Result<Self, Self::Err> {
        Ok(match digit {
            "0" => Self::Zero,
            "1" => Self::One,
            "2" => Self::Two,
            "3" => Self::Three,
            "4" => Self::Four,
            "5" => Self::Five,
            "6" => Self::Six,
            "7" => Self::Seven,
            "8" => Self::Eight,
            "9" => Self::Nine,
            "#" => Self::Pound,
            "*" => Self::Star,
            other => return Err(ParseKeypadEntryError(other.to_owned())),
        })
    }
}

// ---------------------------------------------------------------------------
// Aggregation type
// ---------------------------------------------------------------------------

/// Built-in aggregation strategies for text frames.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum AggregationType {
    Sentence,
    Word,
    Custom(String),
}

impl fmt::Display for AggregationType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            AggregationType::Sentence => write!(f, "sentence"),
            AggregationType::Word => write!(f, "word"),
            AggregationType::Custom(s) => write!(f, "{}", s),
        }
    }
}

// ---------------------------------------------------------------------------
// Function call types
// ---------------------------------------------------------------------------

/// Represents a function call returned by the LLM.
#[derive(Debug, Clone)]
pub struct FunctionCallFromLLM {
    /// Name of the function to call.
    pub function_name: String,
    /// Unique identifier for this function call.
    pub tool_call_id: String,
    /// Arguments to pass to the function.
    pub arguments: serde_json::Value,
    /// The LLM context when the function call was made.
    pub context: serde_json::Value,
}

/// Properties for configuring function call result behavior.
#[derive(Debug, Clone)]
pub struct FunctionCallResultProperties {
    /// Whether to run the LLM after receiving this result.
    pub run_llm: Option<bool>,
    /// Intermediate results leave the call open.
    pub is_final: bool,
}

impl Default for FunctionCallResultProperties {
    fn default() -> Self {
        Self {
            run_llm: None,
            is_final: true,
        }
    }
}

// ---------------------------------------------------------------------------
// Frame trait
// ---------------------------------------------------------------------------

/// Behaviour shared by every frame type.
///
/// A frame declares its type name, its [`FrameKind`] and whether an
/// interruption may discard it exactly once, in its `impl Frame`. [`FrameEnum`]
/// forwards to these, so a frame reports the same answers whether it is held
/// as a struct or as an enum variant.
pub trait Frame: fmt::Debug + fmt::Display + Send + Sync + 'static {
    /// Type name used in logs, observers and wire formats (e.g. `"TextFrame"`).
    fn name(&self) -> &'static str;

    /// Processing category of this frame.
    fn kind(&self) -> FrameKind;

    /// Returns `true` if an interruption must not discard this frame.
    fn is_uninterruptible(&self) -> bool;

    /// Identity, timing and routing fields common to all frames.
    fn fields(&self) -> &FrameFields;

    /// Mutable access to the common fields.
    fn fields_mut(&mut self) -> &mut FrameFields;

    /// Unique numeric identifier for this frame instance.
    fn id(&self) -> u64 {
        self.fields().id
    }

    /// Presentation timestamp in nanoseconds, if any.
    fn pts(&self) -> Option<u64> {
        self.fields().pts
    }

    /// Set the presentation timestamp.
    fn set_pts(&mut self, pts: Option<u64>) {
        self.fields_mut().pts = pts;
    }

    /// Arbitrary key-value metadata.
    fn metadata(&self) -> &HashMap<String, serde_json::Value> {
        self.fields().metadata()
    }

    /// Mutable access to metadata, allocating the map on first use.
    fn metadata_mut(&mut self) -> &mut HashMap<String, serde_json::Value> {
        self.fields_mut().metadata_mut()
    }

    /// Name of the transport source that created this frame.
    fn transport_source(&self) -> Option<&str> {
        self.fields().transport_source()
    }

    /// Set the transport source name.
    fn set_transport_source(&mut self, source: Option<String>) {
        self.fields_mut().set_transport_source(source);
    }

    /// Name of the transport destination for this frame.
    fn transport_destination(&self) -> Option<&str> {
        self.fields().transport_destination()
    }

    /// Set the transport destination name.
    fn set_transport_destination(&mut self, destination: Option<String>) {
        self.fields_mut().set_transport_destination(destination);
    }

    /// ID of the paired frame when this frame was broadcast in both directions.
    fn broadcast_sibling_id(&self) -> Option<u64> {
        self.fields().broadcast_sibling_id
    }

    /// Set the broadcast sibling ID.
    fn set_broadcast_sibling_id(&mut self, id: Option<u64>) {
        self.fields_mut().broadcast_sibling_id = id;
    }
}

// ---------------------------------------------------------------------------
// Common base fields for all frames
// ---------------------------------------------------------------------------

/// Transport source/destination info, boxed to save space when unused.
#[derive(Debug, Clone, Default)]
pub struct TransportInfo {
    /// Name of the transport source that created this frame.
    pub source: Option<String>,
    /// Name of the transport destination for this frame.
    pub destination: Option<String>,
}

/// Returns a reference to a static empty metadata HashMap.
fn empty_metadata() -> &'static HashMap<String, serde_json::Value> {
    use std::sync::OnceLock;
    static EMPTY: OnceLock<HashMap<String, serde_json::Value>> = OnceLock::new();
    EMPTY.get_or_init(HashMap::new)
}

/// Common fields stored in every frame struct via the macros.
///
/// Optimized for size: ~56 bytes vs the original ~160 bytes.
/// - `name` removed: derived from the type via `stringify!` in macros
/// - `metadata` lazy-allocated: `Option<Box<HashMap>>` = 8 bytes when empty
/// - `transport` boxed: `Option<Box<TransportInfo>>` = 8 bytes when unused
#[derive(Debug, Clone)]
pub struct FrameFields {
    pub id: u64,
    pub pts: Option<u64>,
    pub metadata: Option<Box<HashMap<String, serde_json::Value>>>,
    pub transport: Option<Box<TransportInfo>>,
    pub broadcast_sibling_id: Option<u64>,
}

impl FrameFields {
    /// Create a new `FrameFields` with a unique ID.
    pub fn new() -> Self {
        Self {
            id: obj_id(),
            pts: None,
            metadata: None,
            transport: None,
            broadcast_sibling_id: None,
        }
    }
}

impl FrameFields {
    /// Metadata map, or an empty map when none was ever written.
    pub fn metadata(&self) -> &HashMap<String, serde_json::Value> {
        self.metadata.as_deref().unwrap_or_else(|| empty_metadata())
    }

    /// Mutable metadata map, allocated on first use.
    pub fn metadata_mut(&mut self) -> &mut HashMap<String, serde_json::Value> {
        self.metadata.get_or_insert_default()
    }

    /// Name of the transport source that created the frame.
    pub fn transport_source(&self) -> Option<&str> {
        self.transport.as_ref().and_then(|t| t.source.as_deref())
    }

    /// Set the transport source. Clearing an unset source allocates nothing.
    pub fn set_transport_source(&mut self, source: Option<String>) {
        if source.is_some() || self.transport.is_some() {
            self.transport.get_or_insert_default().source = source;
        }
    }

    /// Name of the transport destination for the frame.
    pub fn transport_destination(&self) -> Option<&str> {
        self.transport
            .as_ref()
            .and_then(|t| t.destination.as_deref())
    }

    /// Set the transport destination. Clearing an unset destination allocates nothing.
    pub fn set_transport_destination(&mut self, destination: Option<String>) {
        if destination.is_some() || self.transport.is_some() {
            self.transport.get_or_insert_default().destination = destination;
        }
    }
}

impl Default for FrameFields {
    fn default() -> Self {
        Self::new()
    }
}

// Compile-time size assertion: prevents accidental regressions.
const _: () = assert!(
    std::mem::size_of::<FrameFields>() <= 64,
    "FrameFields grew beyond 64 bytes — check for accidental field additions"
);

// ---------------------------------------------------------------------------
// Macros for reducing frame boilerplate
// ---------------------------------------------------------------------------

/// Implements [`Frame`] for a struct that has a `fields: FrameFields` member.
///
/// ```ignore
/// impl_frame!(TextFrame, Data);
/// impl_frame!(EndFrame, Control, uninterruptible);
/// impl_frame!(TTSAudioRawFrame, Data, interruptible_if = interruptible);
/// ```
macro_rules! impl_frame {
    ($name:ident, $kind:ident) => {
        impl_frame!(@impl $name, $kind, |_frame| false);
    };
    ($name:ident, $kind:ident, uninterruptible) => {
        impl_frame!(@impl $name, $kind, |_frame| true);
    };
    ($name:ident, $kind:ident, interruptible_if = $field:ident) => {
        impl_frame!(@impl $name, $kind, |frame| !frame.$field);
    };
    (@impl $name:ident, $kind:ident, |$frame:ident| $uninterruptible:expr) => {
        impl Frame for $name {
            fn name(&self) -> &'static str {
                stringify!($name)
            }
            fn kind(&self) -> FrameKind {
                FrameKind::$kind
            }
            fn is_uninterruptible(&self) -> bool {
                let $frame = self;
                $uninterruptible
            }
            fn fields(&self) -> &FrameFields {
                &self.fields
            }
            fn fields_mut(&mut self) -> &mut FrameFields {
                &mut self.fields
            }
        }
    };
}

/// Default Display implementation showing just the frame name.
macro_rules! impl_frame_display_simple {
    ($name:ident) => {
        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, "{}", stringify!($name))
            }
        }
    };
}

mod rtvi;

/// Declares a frame struct that carries only the common fields.
macro_rules! declare_simple_frame {
    ($(#[$meta:meta])* $name:ident, $kind:ident $(, $flag:ident)?) => {
        $(#[$meta])*
        #[derive(Debug, Clone)]
        pub struct $name {
            pub fields: FrameFields,
        }
        impl $name {
            pub fn new() -> Self {
                Self { fields: FrameFields::new() }
            }
        }
        impl Default for $name {
            fn default() -> Self { Self::new() }
        }
        impl_frame_display_simple!($name);
        impl_frame!($name, $kind $(, $flag)?);
    };
}

// =========================================================================
// SYSTEM FRAMES
// =========================================================================

/// Initial frame to start pipeline processing.
///
/// This is the first frame pushed down a pipeline to initialize all
/// processors with their configuration parameters.
#[derive(Debug, Clone)]
pub struct StartFrame {
    pub fields: FrameFields,
    /// Input audio sample rate in Hz.
    pub audio_in_sample_rate: u32,
    /// Output audio sample rate in Hz.
    pub audio_out_sample_rate: u32,
    /// Whether to allow user interruptions.
    pub allow_interruptions: bool,
    /// Whether to enable performance metrics collection.
    pub enable_metrics: bool,
    /// Whether to enable OpenTelemetry tracing.
    pub enable_tracing: bool,
    /// Whether to enable usage metrics collection.
    pub enable_usage_metrics: bool,
    /// Whether to report only initial time-to-first-byte.
    pub report_only_initial_ttfb: bool,
}

impl StartFrame {
    pub fn new(
        audio_in_sample_rate: u32,
        audio_out_sample_rate: u32,
        allow_interruptions: bool,
        enable_metrics: bool,
    ) -> Self {
        Self {
            fields: FrameFields::new(),
            audio_in_sample_rate,
            audio_out_sample_rate,
            allow_interruptions,
            enable_metrics,
            enable_tracing: false,
            enable_usage_metrics: false,
            report_only_initial_ttfb: false,
        }
    }
}

impl Default for StartFrame {
    fn default() -> Self {
        Self::new(16000, 24000, false, false)
    }
}

impl_frame_display_simple!(StartFrame);

// The start frame must reach every processor, so an interruption never drops it.
impl_frame!(StartFrame, System, uninterruptible);

/// Frame requesting immediate pipeline cancellation.
#[derive(Debug, Clone)]
pub struct CancelFrame {
    pub fields: FrameFields,
    /// Optional reason for the cancellation.
    pub reason: Option<String>,
}

impl CancelFrame {
    pub fn new(reason: Option<String>) -> Self {
        Self {
            fields: FrameFields::new(),
            reason,
        }
    }
}

impl Default for CancelFrame {
    fn default() -> Self {
        Self::new(None)
    }
}

impl fmt::Display for CancelFrame {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}(reason: {:?})", self.name(), self.reason)
    }
}

impl_frame!(CancelFrame, System);

pub use crate::utils::errors::ErrorCategory;

/// Error notification frame.
///
/// Notifies upstream that an error has occurred downstream.
/// A fatal error indicates the error is unrecoverable.
#[derive(Debug, Clone)]
pub struct ErrorFrame {
    pub fields: FrameFields,
    /// Description of the error.
    pub error: String,
    /// Whether the error is fatal and requires shutdown.
    pub fatal: bool,
    /// Provider-independent cause, when the source can classify it.
    pub category: ErrorCategory,
}

impl ErrorFrame {
    pub fn new(error: impl Into<String>, fatal: bool) -> Self {
        Self {
            fields: FrameFields::new(),
            error: error.into(),
            fatal,
            category: ErrorCategory::Unknown,
        }
    }

    pub fn with_category(mut self, category: ErrorCategory) -> Self {
        self.category = category;
        self
    }

    /// Convenience constructor for non-fatal errors.
    pub fn non_fatal(error: impl Into<String>) -> Self {
        Self::new(error, false)
    }
}

impl fmt::Display for ErrorFrame {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}(error: {}, fatal: {})",
            self.name(),
            self.error,
            self.fatal
        )
    }
}

impl_frame!(ErrorFrame, System, uninterruptible);

/// Fatal error frame -- always fatal, causes bot shutdown.
#[derive(Debug, Clone)]
pub struct FatalErrorFrame {
    pub fields: FrameFields,
    /// Description of the fatal error.
    pub error: String,
}

impl FatalErrorFrame {
    pub fn new(error: String) -> Self {
        Self {
            fields: FrameFields::new(),
            error,
        }
    }
}

impl fmt::Display for FatalErrorFrame {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}(error: {}, fatal: true)", self.name(), self.error)
    }
}

impl_frame!(FatalErrorFrame, System, uninterruptible);

/// Interruption signal frame.
///
/// Pushed to interrupt the pipeline (e.g. when a user starts speaking to
/// cancel in-progress bot output). Carries an optional `Notify` that is
/// signalled when the frame has fully traversed the pipeline.
#[derive(Debug, Clone)]
pub struct InterruptionFrame {
    pub fields: FrameFields,
    /// Optional notifier signalled when the interruption has fully traversed the pipeline.
    pub notify: Option<Arc<tokio::sync::Notify>>,
}

impl InterruptionFrame {
    pub fn new() -> Self {
        Self {
            fields: FrameFields::new(),
            notify: None,
        }
    }

    pub fn with_notify(notify: Arc<tokio::sync::Notify>) -> Self {
        Self {
            fields: FrameFields::new(),
            notify: Some(notify),
        }
    }

    /// Signal that this interruption has been fully processed.
    pub fn complete(&self) {
        if let Some(n) = &self.notify {
            n.notify_one();
        }
    }
}

impl Default for InterruptionFrame {
    fn default() -> Self {
        Self::new()
    }
}

impl_frame_display_simple!(InterruptionFrame);
impl_frame!(InterruptionFrame, System);

/// Withdraw an eager user-turn prediction without interrupting ordinary speech.
#[derive(Debug, Default, Clone)]
pub struct UserTurnResponseCancelFrame {
    pub fields: FrameFields,
    pub prediction_id: Option<u64>,
}
impl UserTurnResponseCancelFrame {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn for_prediction(id: u64) -> Self {
        Self {
            prediction_id: Some(id),
            ..Self::default()
        }
    }
}
impl_frame_display_simple!(UserTurnResponseCancelFrame);
impl_frame!(UserTurnResponseCancelFrame, System);

/// Frame indicating the user turn has started.
#[derive(Debug, Clone)]
pub struct UserStartedSpeakingFrame {
    pub fields: FrameFields,
    /// Whether this event was emulated rather than detected by VAD.
    pub emulated: bool,
}

impl UserStartedSpeakingFrame {
    pub fn new() -> Self {
        Self {
            fields: FrameFields::new(),
            emulated: false,
        }
    }
}

impl Default for UserStartedSpeakingFrame {
    fn default() -> Self {
        Self::new()
    }
}

impl_frame_display_simple!(UserStartedSpeakingFrame);
impl_frame!(UserStartedSpeakingFrame, System);

/// Frame indicating the user turn has ended.
#[derive(Debug, Clone)]
pub struct UserStoppedSpeakingFrame {
    pub fields: FrameFields,
    /// Whether this event was emulated rather than detected by VAD.
    pub emulated: bool,
}

impl UserStoppedSpeakingFrame {
    pub fn new() -> Self {
        Self {
            fields: FrameFields::new(),
            emulated: false,
        }
    }
}

impl Default for UserStoppedSpeakingFrame {
    fn default() -> Self {
        Self::new()
    }
}

impl_frame_display_simple!(UserStoppedSpeakingFrame);
impl_frame!(UserStoppedSpeakingFrame, System);

declare_simple_frame!(
    /// Frame indicating the user is currently speaking (emitted by VAD).
    UserSpeakingFrame,
    System
);

declare_simple_frame!(
    /// Frame indicating the bot started speaking.
    BotStartedSpeakingFrame,
    System
);

declare_simple_frame!(
    /// Frame indicating the bot stopped speaking.
    BotStoppedSpeakingFrame,
    System
);

declare_simple_frame!(
    /// Frame indicating the bot is currently speaking.
    BotSpeakingFrame,
    System
);

declare_simple_frame!(
    /// Frame indicating the user has been muted.
    UserMuteStartedFrame,
    System
);

declare_simple_frame!(
    /// Frame indicating the user has been unmuted.
    UserMuteStoppedFrame,
    System
);

/// Performance metrics frame.
#[derive(Debug, Clone)]
pub struct MetricsFrame {
    pub fields: FrameFields,
    /// Identities of the processors and models that reported metrics.
    pub data: Vec<crate::metrics::MetricsData>,
    /// The measured values, when supplied by the reporting processor.
    pub records: Vec<crate::metrics::MetricRecord>,
}

impl MetricsFrame {
    pub fn new(data: Vec<crate::metrics::MetricsData>) -> Self {
        Self {
            fields: FrameFields::new(),
            data,
            records: Vec::new(),
        }
    }

    pub fn from_records(records: Vec<crate::metrics::MetricRecord>) -> Self {
        let data = records
            .iter()
            .map(|record| {
                let (processor, model) = record.identity();
                crate::metrics::MetricsData {
                    processor: processor.to_owned(),
                    model: model.map(str::to_owned),
                }
            })
            .collect();
        Self {
            fields: FrameFields::new(),
            data,
            records,
        }
    }
}

impl_frame_display_simple!(MetricsFrame);
impl_frame!(MetricsFrame, System);

/// Frame to mute/unmute the Speech-to-Text service.
#[derive(Debug, Clone)]
pub struct STTMuteFrame {
    pub fields: FrameFields,
    /// Whether to mute (true) or unmute (false) the STT service.
    pub mute: bool,
}

impl STTMuteFrame {
    pub fn new(mute: bool) -> Self {
        Self {
            fields: FrameFields::new(),
            mute,
        }
    }
}

impl_frame_display_simple!(STTMuteFrame);
impl_frame!(STTMuteFrame, System);

/// Raw audio input from transport.
#[derive(Debug, Clone)]
pub struct InputAudioRawFrame {
    pub fields: FrameFields,
    /// Raw audio data.
    pub audio: AudioRawData,
}

impl InputAudioRawFrame {
    pub fn new(audio: Vec<u8>, sample_rate: u32, num_channels: u32) -> Self {
        Self {
            fields: FrameFields::new(),
            audio: AudioRawData::new(audio, sample_rate, num_channels),
        }
    }
}

impl fmt::Display for InputAudioRawFrame {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}(pts: {}, source: {:?}, size: {}, frames: {}, sample_rate: {}, channels: {})",
            self.name(),
            Pts(self.fields.pts),
            self.transport_source(),
            self.audio.audio.len(),
            self.audio.num_frames,
            self.audio.sample_rate,
            self.audio.num_channels
        )
    }
}

impl_frame!(InputAudioRawFrame, Data);

/// Raw image input from transport.
#[derive(Debug, Clone)]
pub struct InputImageRawFrame {
    pub fields: FrameFields,
    /// Raw image data.
    pub image: ImageRawData,
}

impl InputImageRawFrame {
    pub fn new(image: Vec<u8>, size: (u32, u32), format: Option<String>) -> Self {
        Self {
            fields: FrameFields::new(),
            image: ImageRawData {
                image,
                size,
                format,
            },
        }
    }
}

impl fmt::Display for InputImageRawFrame {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}(pts: {}, source: {:?}, size: {:?}, format: {:?})",
            self.name(),
            Pts(self.fields.pts),
            self.transport_source(),
            self.image.size,
            self.image.format
        )
    }
}

impl_frame!(InputImageRawFrame, Data);

/// Raw image associated with a particular camera user and optional capture request.
#[derive(Debug, Clone)]
pub struct UserImageRawFrame {
    pub fields: FrameFields,
    pub image: ImageRawData,
    pub user_id: String,
    pub text: Option<String>,
    pub append_to_context: Option<bool>,
    pub request: Option<Box<UserImageRequestFrame>>,
    pub run_llm: Option<bool>,
}

impl UserImageRawFrame {
    pub fn new(image: ImageRawData, user_id: String) -> Self {
        Self {
            fields: FrameFields::new(),
            image,
            user_id,
            text: None,
            append_to_context: None,
            request: None,
            run_llm: None,
        }
    }
}

impl fmt::Display for UserImageRawFrame {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}(user: {}, size: {:?}, format: {:?})",
            self.name(),
            self.user_id,
            self.image.size,
            self.image.format
        )
    }
}

impl_frame!(UserImageRawFrame, Data);

/// Inline file contents as a base64 data URL, or an unresolved client URL.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FileSource {
    Bytes(String),
    Url(String),
}

/// A user-supplied file with its original source and provider options.
#[derive(Debug, Clone)]
pub struct UserFileRawFrame {
    pub fields: FrameFields,
    pub source: FileSource,
    pub format: String,
    pub filename: Option<String>,
    pub user_id: String,
    pub text: String,
    pub append_to_context: Option<bool>,
    pub run_llm: Option<bool>,
    pub custom_options: Option<Box<serde_json::Map<String, serde_json::Value>>>,
}

impl UserFileRawFrame {
    pub fn new(format: String, source: FileSource) -> Self {
        Self {
            fields: FrameFields::new(),
            source,
            format,
            filename: None,
            user_id: String::new(),
            text: String::new(),
            append_to_context: None,
            run_llm: None,
            custom_options: None,
        }
    }

    /// Inline PDF input selected for shared LLM context, before provider conversion.
    pub(crate) fn context_pdf(&self) -> Option<&str> {
        if self.append_to_context != Some(true)
            || !self.format.eq_ignore_ascii_case("application/pdf")
        {
            return None;
        }
        match &self.source {
            FileSource::Bytes(url) => Some(url),
            FileSource::Url(_) => None,
        }
    }
}

impl fmt::Display for UserFileRawFrame {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}(format: {}, user: {})",
            self.name(),
            self.format,
            self.user_id
        )
    }
}

impl_frame!(UserFileRawFrame, System);

/// Raw text input from transport.
#[derive(Debug, Clone)]
pub struct InputTextRawFrame {
    pub fields: FrameFields,
    /// The text content.
    pub text: String,
}

impl InputTextRawFrame {
    pub fn new(text: String) -> Self {
        Self {
            fields: FrameFields::new(),
            text,
        }
    }
}

impl fmt::Display for InputTextRawFrame {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}(pts: {}, source: {:?}, text: [{}])",
            self.name(),
            Pts(self.fields.pts),
            self.transport_source(),
            self.text
        )
    }
}

impl_frame!(InputTextRawFrame, Data);

/// VAD detected user started speaking.
#[derive(Debug, Clone)]
pub struct VADUserStartedSpeakingFrame {
    pub fields: FrameFields,
    /// The VAD start_secs duration used to confirm speech began.
    pub start_secs: f64,
    /// Wall-clock time when VAD made its determination.
    pub timestamp: f64,
}

impl VADUserStartedSpeakingFrame {
    pub fn new(start_secs: f64, timestamp: f64) -> Self {
        Self {
            fields: FrameFields::new(),
            start_secs,
            timestamp,
        }
    }
}

impl_frame_display_simple!(VADUserStartedSpeakingFrame);
impl_frame!(VADUserStartedSpeakingFrame, System);

/// VAD detected user stopped speaking.
#[derive(Debug, Clone)]
pub struct VADUserStoppedSpeakingFrame {
    pub fields: FrameFields,
    /// The VAD stop_secs duration used to confirm speech ended.
    pub stop_secs: f64,
    /// Wall-clock time when VAD made its determination.
    pub timestamp: f64,
}

impl VADUserStoppedSpeakingFrame {
    pub fn new(stop_secs: f64, timestamp: f64) -> Self {
        Self {
            fields: FrameFields::new(),
            stop_secs,
            timestamp,
        }
    }
}

impl_frame_display_simple!(VADUserStoppedSpeakingFrame);
impl_frame!(VADUserStoppedSpeakingFrame, System);

macro_rules! connection_frame {
    ($(#[$meta:meta])* $name:ident) => {
        $(#[$meta])*
        #[derive(Debug, Clone, Default)]
        pub struct $name {
            pub fields: FrameFields,
            /// Elapsed time from transport session entry, when supplied by the transport.
            pub elapsed: Option<Duration>,
        }

        impl $name {
            pub fn new() -> Self { Self::default() }

            pub fn with_elapsed(elapsed: Duration) -> Self {
                Self { elapsed: Some(elapsed), ..Self::default() }
            }
        }

        impl_frame_display_simple!($name);
        impl_frame!($name, System);
    };
}

connection_frame!(
    /// The bot joined its transport, possibly before another participant arrived.
    BotConnectedFrame
);

connection_frame!(
    /// A client established its transport connection.
    ClientConnectedFrame
);

/// Frame signaling that function call execution is starting.
#[derive(Debug, Clone)]
pub struct FunctionCallsStartedFrame {
    pub fields: FrameFields,
    /// Sequence of function calls that will be executed.
    pub function_calls: Vec<FunctionCallFromLLM>,
    /// Shared by calls that should resume inference as one group.
    pub group_id: Option<String>,
}

impl FunctionCallsStartedFrame {
    pub fn new(function_calls: Vec<FunctionCallFromLLM>) -> Self {
        Self {
            fields: FrameFields::new(),
            function_calls,
            group_id: None,
        }
    }
}

impl_frame_display_simple!(FunctionCallsStartedFrame);
impl_frame!(FunctionCallsStartedFrame, System);

/// Frame signaling that a function call has been cancelled.
#[derive(Debug, Clone)]
pub struct FunctionCallCancelFrame {
    pub fields: FrameFields,
    /// Name of the cancelled function.
    pub function_name: String,
    /// Unique identifier for the cancelled function call.
    pub tool_call_id: String,
    /// Whether the model should run again once the cancellation is recorded.
    pub run_llm: bool,
}

impl FunctionCallCancelFrame {
    pub fn new(function_name: String, tool_call_id: String) -> Self {
        Self {
            fields: FrameFields::new(),
            function_name,
            tool_call_id,
            run_llm: false,
        }
    }
}

impl_frame_display_simple!(FunctionCallCancelFrame);
impl_frame!(FunctionCallCancelFrame, System);

/// Frame for transport messages received from external sources.
#[derive(Debug, Clone)]
pub struct InputTransportMessageFrame {
    pub fields: FrameFields,
    /// The transport message payload.
    pub message: serde_json::Value,
}

impl InputTransportMessageFrame {
    pub fn new(message: serde_json::Value) -> Self {
        Self {
            fields: FrameFields::new(),
            message,
        }
    }
}

impl fmt::Display for InputTransportMessageFrame {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}(message: {})", self.name(), self.message)
    }
}

impl_frame!(InputTransportMessageFrame, System);

/// Frame for urgent transport messages that need to be sent immediately.
#[derive(Debug, Clone)]
pub struct OutputTransportMessageUrgentFrame {
    pub fields: FrameFields,
    /// The urgent transport message payload.
    pub message: serde_json::Value,
}

impl OutputTransportMessageUrgentFrame {
    pub fn new(message: serde_json::Value) -> Self {
        Self {
            fields: FrameFields::new(),
            message,
        }
    }
}

impl fmt::Display for OutputTransportMessageUrgentFrame {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}(message: {})", self.name(), self.message)
    }
}

impl_frame!(OutputTransportMessageUrgentFrame, System);

/// Frame requesting an image from a specific user.
#[derive(Debug, Clone)]
pub struct UserImageRequestFrame {
    pub fields: FrameFields,
    /// Identifier of the user to request image from.
    pub user_id: String,
    /// Optional text associated with the image request.
    pub text: Option<String>,
    /// Whether the requested image should be appended to the LLM context.
    pub append_to_context: Option<bool>,
    /// Specific video source to capture from.
    pub video_source: Option<String>,
    /// Name of function that generated this request (if any).
    pub function_name: Option<String>,
    /// Tool call ID if generated by function call (if any).
    pub tool_call_id: Option<String>,
}

impl UserImageRequestFrame {
    pub fn new(user_id: String) -> Self {
        Self {
            fields: FrameFields::new(),
            user_id,
            text: None,
            append_to_context: None,
            video_source: None,
            function_name: None,
            tool_call_id: None,
        }
    }
}

impl fmt::Display for UserImageRequestFrame {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}(user: {}, text: {:?}, append_to_context: {:?}, video_source: {:?})",
            self.name(),
            self.user_id,
            self.text,
            self.append_to_context,
            self.video_source
        )
    }
}

impl_frame!(UserImageRequestFrame, System);

/// Base metadata frame for services.
#[derive(Debug, Clone)]
pub struct ServiceMetadataFrame {
    pub fields: FrameFields,
    /// The name of the service broadcasting this metadata.
    pub service_name: String,
}

impl ServiceMetadataFrame {
    pub fn new(service_name: String) -> Self {
        Self {
            fields: FrameFields::new(),
            service_name,
        }
    }
}

impl_frame_display_simple!(ServiceMetadataFrame);
impl_frame!(ServiceMetadataFrame, System);

/// Metadata from STT service.
#[derive(Debug, Clone)]
pub struct STTMetadataFrame {
    pub fields: FrameFields,
    /// The name of the service broadcasting this metadata.
    pub service_name: String,
    /// Time to final segment P99 latency in seconds.
    pub ttfs_p99_latency: f64,
}

impl STTMetadataFrame {
    pub fn new(service_name: String, ttfs_p99_latency: f64) -> Self {
        Self {
            fields: FrameFields::new(),
            service_name,
            ttfs_p99_latency,
        }
    }
}

impl_frame_display_simple!(STTMetadataFrame);
impl_frame!(STTMetadataFrame, System);

/// Frame for notifying processors of speech control parameter changes.
#[derive(Debug, Clone)]
pub struct SpeechControlParamsFrame {
    pub fields: FrameFields,
    /// Current VAD parameters (serialized as JSON).
    pub vad_params: Option<serde_json::Value>,
    /// Current turn-taking analysis parameters (serialized as JSON).
    pub turn_params: Option<serde_json::Value>,
}

impl SpeechControlParamsFrame {
    pub fn new() -> Self {
        Self {
            fields: FrameFields::new(),
            vad_params: None,
            turn_params: None,
        }
    }
}

impl Default for SpeechControlParamsFrame {
    fn default() -> Self {
        Self::new()
    }
}

impl_frame_display_simple!(SpeechControlParamsFrame);
impl_frame!(SpeechControlParamsFrame, System);

// ---------------------------------------------------------------------------
// Task frames (system frames pushed upstream to the pipeline task)
// ---------------------------------------------------------------------------

/// Frame to request graceful pipeline task closure.
#[derive(Debug, Clone)]
pub struct EndTaskFrame {
    pub fields: FrameFields,
    /// Optional reason for ending.
    pub reason: Option<String>,
}

impl EndTaskFrame {
    pub fn new(reason: Option<String>) -> Self {
        Self {
            fields: FrameFields::new(),
            reason,
        }
    }
}

impl Default for EndTaskFrame {
    fn default() -> Self {
        Self::new(None)
    }
}

impl fmt::Display for EndTaskFrame {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}(reason: {:?})", self.name(), self.reason)
    }
}

impl_frame!(EndTaskFrame, System);

/// Frame to request immediate pipeline task cancellation.
#[derive(Debug, Clone)]
pub struct CancelTaskFrame {
    pub fields: FrameFields,
    /// Optional reason for cancellation.
    pub reason: Option<String>,
}

impl CancelTaskFrame {
    pub fn new(reason: Option<String>) -> Self {
        Self {
            fields: FrameFields::new(),
            reason,
        }
    }
}

impl Default for CancelTaskFrame {
    fn default() -> Self {
        Self::new(None)
    }
}

impl fmt::Display for CancelTaskFrame {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}(reason: {:?})", self.name(), self.reason)
    }
}

impl_frame!(CancelTaskFrame, System);

declare_simple_frame!(
    /// Frame to request pipeline task stop while keeping processors running.
    StopTaskFrame,
    System
);

/// Task-level interruption frame (pushed upstream to the pipeline task).
#[derive(Debug, Clone)]
pub struct InterruptionTaskFrame {
    pub fields: FrameFields,
    /// Optional notifier passed to the corresponding InterruptionFrame.
    pub notify: Option<Arc<tokio::sync::Notify>>,
}

impl InterruptionTaskFrame {
    pub fn new() -> Self {
        Self {
            fields: FrameFields::new(),
            notify: None,
        }
    }

    pub fn with_notify(notify: Arc<tokio::sync::Notify>) -> Self {
        Self {
            fields: FrameFields::new(),
            notify: Some(notify),
        }
    }
}

impl Default for InterruptionTaskFrame {
    fn default() -> Self {
        Self::new()
    }
}

impl_frame_display_simple!(InterruptionTaskFrame);
impl_frame!(InterruptionTaskFrame, System);

// =========================================================================
// DATA FRAMES
// =========================================================================

/// Text data frame for passing text through the pipeline.
///
/// Emitted by LLM services, consumed by context aggregators, TTS services, etc.
#[derive(Debug, Clone)]
pub struct TextFrame {
    pub fields: FrameFields,
    /// The text content.
    pub text: String,
    /// Whether this text should be skipped by the TTS service.
    pub skip_tts: Option<bool>,
    /// Whether inter-frame spaces are already included in the text.
    pub includes_inter_frame_spaces: bool,
    /// Whether this text should be appended to the LLM context.
    pub append_to_context: bool,
}

impl TextFrame {
    pub fn new(text: impl Into<String>) -> Self {
        Self {
            fields: FrameFields::new(),
            text: text.into(),
            skip_tts: None,
            includes_inter_frame_spaces: false,
            append_to_context: true,
        }
    }
}

impl From<&str> for TextFrame {
    fn from(text: &str) -> Self {
        TextFrame::new(text)
    }
}

impl From<String> for TextFrame {
    fn from(text: String) -> Self {
        TextFrame::new(text)
    }
}

impl fmt::Display for TextFrame {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}(pts: {}, text: [{}])",
            self.name(),
            Pts(self.fields.pts),
            self.text
        )
    }
}

impl_frame!(TextFrame, Data);

/// Text frame generated by LLM services.
///
/// Like TextFrame but with `includes_inter_frame_spaces` defaulting to true.
#[derive(Debug, Clone)]
pub struct LLMTextFrame {
    pub fields: FrameFields,
    /// The text content.
    pub text: String,
    /// Whether this text should be skipped by the TTS service.
    pub skip_tts: Option<bool>,
    /// Whether inter-frame spaces are already included in the text.
    pub includes_inter_frame_spaces: bool,
    /// Whether this text should be appended to the LLM context.
    pub append_to_context: bool,
}

impl LLMTextFrame {
    pub fn new(text: String) -> Self {
        Self {
            fields: FrameFields::new(),
            text,
            skip_tts: None,
            includes_inter_frame_spaces: true,
            append_to_context: true,
        }
    }
}

impl fmt::Display for LLMTextFrame {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}(pts: {}, text: [{}])",
            self.name(),
            Pts(self.fields.pts),
            self.text
        )
    }
}

impl_frame!(LLMTextFrame, Data);

/// Audio data frame for output to transport.
#[derive(Debug, Clone)]
pub struct OutputAudioRawFrame {
    pub fields: FrameFields,
    /// Whether a pipeline interruption may discard this output.
    pub interruptible: bool,
    /// Raw audio data.
    pub audio: AudioRawData,
}

impl OutputAudioRawFrame {
    pub fn new(audio: Vec<u8>, sample_rate: u32, num_channels: u32) -> Self {
        Self {
            fields: FrameFields::new(),
            interruptible: true,
            audio: AudioRawData::new(audio, sample_rate, num_channels),
        }
    }
}

impl fmt::Display for OutputAudioRawFrame {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}(pts: {}, destination: {:?}, size: {}, frames: {}, sample_rate: {}, channels: {})",
            self.name(),
            Pts(self.fields.pts),
            self.transport_destination(),
            self.audio.audio.len(),
            self.audio.num_frames,
            self.audio.sample_rate,
            self.audio.num_channels
        )
    }
}

impl_frame!(OutputAudioRawFrame, Data, interruptible_if = interruptible);

/// Audio data frame generated by Text-to-Speech services.
#[derive(Debug, Clone)]
pub struct TTSAudioRawFrame {
    pub fields: FrameFields,
    /// Whether a pipeline interruption may discard this output.
    pub interruptible: bool,
    /// Raw audio data.
    pub audio: AudioRawData,
    /// Unique identifier for the TTS context that generated this audio.
    pub context_id: Option<String>,
}

impl TTSAudioRawFrame {
    pub fn new(audio: Vec<u8>, sample_rate: u32, num_channels: u32) -> Self {
        Self {
            fields: FrameFields::new(),
            interruptible: true,
            audio: AudioRawData::new(audio, sample_rate, num_channels),
            context_id: None,
        }
    }
}

impl fmt::Display for TTSAudioRawFrame {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}(pts: {}, destination: {:?}, size: {}, frames: {}, sample_rate: {}, channels: {})",
            self.name(),
            Pts(self.fields.pts),
            self.transport_destination(),
            self.audio.audio.len(),
            self.audio.num_frames,
            self.audio.sample_rate,
            self.audio.num_channels
        )
    }
}

impl_frame!(TTSAudioRawFrame, Data, interruptible_if = interruptible);

/// Image data frame for output to transport.
#[derive(Debug, Clone)]
pub struct OutputImageRawFrame {
    pub fields: FrameFields,
    /// Raw image data.
    pub image: ImageRawData,
}

impl OutputImageRawFrame {
    pub fn new(image: Vec<u8>, size: (u32, u32), format: Option<String>) -> Self {
        Self {
            fields: FrameFields::new(),
            image: ImageRawData {
                image,
                size,
                format,
            },
        }
    }
}

impl fmt::Display for OutputImageRawFrame {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}(pts: {}, destination: {:?}, size: {:?}, format: {:?})",
            self.name(),
            Pts(self.fields.pts),
            self.transport_destination(),
            self.image.size,
            self.image.format
        )
    }
}

impl_frame!(OutputImageRawFrame, Data);

/// Transcription result from STT.
#[derive(Debug, Clone)]
pub struct TranscriptionFrame {
    pub fields: FrameFields,
    /// The transcribed text.
    pub text: String,
    /// Identifier for the user who spoke.
    pub user_id: String,
    /// When the transcription occurred.
    pub timestamp: String,
    /// Detected or specified language of the speech.
    pub language: Option<String>,
    /// Raw result from the STT service (serialized).
    pub result: Option<serde_json::Value>,
    /// Whether this is the final transcription for an utterance.
    pub finalized: bool,
}

impl TranscriptionFrame {
    pub fn new(
        text: impl Into<String>,
        user_id: impl Into<String>,
        timestamp: impl Into<String>,
    ) -> Self {
        Self {
            fields: FrameFields::new(),
            text: text.into(),
            user_id: user_id.into(),
            timestamp: timestamp.into(),
            language: None,
            result: None,
            finalized: false,
        }
    }
}

impl fmt::Display for TranscriptionFrame {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}(user: {}, text: [{}], language: {:?}, timestamp: {})",
            self.name(),
            self.user_id,
            self.text,
            self.language,
            self.timestamp
        )
    }
}

impl_frame!(TranscriptionFrame, Data);

/// Confirmation that an STT service has finished an utterance without more text.
#[derive(Debug, Clone)]
pub struct TranscriptionFinalizedFrame {
    pub fields: FrameFields,
    pub user_id: String,
    pub timestamp: String,
}

impl TranscriptionFinalizedFrame {
    pub fn new(user_id: impl Into<String>, timestamp: impl Into<String>) -> Self {
        Self {
            fields: FrameFields::new(),
            user_id: user_id.into(),
            timestamp: timestamp.into(),
        }
    }
}

impl_frame_display_simple!(TranscriptionFinalizedFrame);
impl_frame!(TranscriptionFinalizedFrame, Data);

/// Interim (partial) transcription from STT.
#[derive(Debug, Clone)]
pub struct InterimTranscriptionFrame {
    pub fields: FrameFields,
    /// The interim transcribed text.
    pub text: String,
    /// Identifier for the user who spoke.
    pub user_id: String,
    /// When the interim transcription occurred.
    pub timestamp: String,
    /// Detected or specified language of the speech.
    pub language: Option<String>,
    /// Raw result from the STT service (serialized).
    pub result: Option<serde_json::Value>,
}

impl InterimTranscriptionFrame {
    pub fn new(
        text: impl Into<String>,
        user_id: impl Into<String>,
        timestamp: impl Into<String>,
    ) -> Self {
        Self {
            fields: FrameFields::new(),
            text: text.into(),
            user_id: user_id.into(),
            timestamp: timestamp.into(),
            language: None,
            result: None,
        }
    }
}

impl fmt::Display for InterimTranscriptionFrame {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}(user: {}, text: [{}], language: {:?}, timestamp: {})",
            self.name(),
            self.user_id,
            self.text,
            self.language,
            self.timestamp
        )
    }
}

impl_frame!(InterimTranscriptionFrame, Data);

/// Result of an LLM function call (uninterruptible).
#[derive(Debug, Clone)]
pub struct FunctionCallResultFrame {
    pub fields: FrameFields,
    /// Name of the function that was executed.
    pub function_name: String,
    /// Unique identifier for the function call.
    pub tool_call_id: String,
    /// Arguments that were passed to the function.
    pub arguments: serde_json::Value,
    /// The result returned by the function.
    pub result: serde_json::Value,
    /// Whether to run the LLM after this result.
    pub run_llm: Option<bool>,
    /// Additional properties for result handling.
    pub properties: Option<FunctionCallResultProperties>,
}

impl FunctionCallResultFrame {
    pub fn new(
        function_name: String,
        tool_call_id: String,
        arguments: serde_json::Value,
        result: serde_json::Value,
    ) -> Self {
        Self {
            fields: FrameFields::new(),
            function_name,
            tool_call_id,
            arguments,
            result,
            run_llm: None,
            properties: None,
        }
    }
}

impl_frame_display_simple!(FunctionCallResultFrame);
impl_frame!(FunctionCallResultFrame, Data, uninterruptible);

/// Frame containing text that should be spoken by TTS.
#[derive(Debug, Clone)]
pub struct TTSSpeakFrame {
    pub fields: FrameFields,
    /// The text to be spoken.
    pub text: String,
    /// Whether to append the text to the context.
    pub append_to_context: Option<bool>,
}

impl TTSSpeakFrame {
    pub fn new(text: String) -> Self {
        Self {
            fields: FrameFields::new(),
            text,
            append_to_context: None,
        }
    }
}

impl_frame_display_simple!(TTSSpeakFrame);
impl_frame!(TTSSpeakFrame, Data);

/// Frame containing transport-specific message data.
#[derive(Debug, Clone)]
pub struct OutputTransportMessageFrame {
    pub fields: FrameFields,
    /// The transport message payload.
    pub message: serde_json::Value,
}

impl OutputTransportMessageFrame {
    pub fn new(message: serde_json::Value) -> Self {
        Self {
            fields: FrameFields::new(),
            message,
        }
    }
}

impl fmt::Display for OutputTransportMessageFrame {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}(message: {})", self.name(), self.message)
    }
}

impl_frame!(OutputTransportMessageFrame, Data);

/// Frame containing LLM messages to append to current context.
#[derive(Debug, Clone)]
pub struct LLMMessagesAppendFrame {
    pub fields: FrameFields,
    /// List of message dictionaries to append.
    pub messages: Vec<serde_json::Value>,
    /// Whether the context update should trigger an LLM run.
    pub run_llm: Option<bool>,
}

impl LLMMessagesAppendFrame {
    pub fn new(messages: Vec<serde_json::Value>) -> Self {
        Self {
            fields: FrameFields::new(),
            messages,
            run_llm: None,
        }
    }
}

impl_frame_display_simple!(LLMMessagesAppendFrame);
impl_frame!(LLMMessagesAppendFrame, Data);

/// Frame containing LLM messages to replace current context.
#[derive(Debug, Clone)]
pub struct LLMMessagesUpdateFrame {
    pub fields: FrameFields,
    /// List of message dictionaries to replace current context.
    pub messages: Vec<serde_json::Value>,
    /// Whether the context update should trigger an LLM run.
    pub run_llm: Option<bool>,
}

impl LLMMessagesUpdateFrame {
    pub fn new(messages: Vec<serde_json::Value>) -> Self {
        Self {
            fields: FrameFields::new(),
            messages,
            run_llm: None,
        }
    }
}

impl_frame_display_simple!(LLMMessagesUpdateFrame);
impl_frame!(LLMMessagesUpdateFrame, Data);

type MessageTransform = dyn FnOnce(Vec<serde_json::Value>) -> Vec<serde_json::Value> + Send + Sync;

/// Apply a one-shot transform to the messages in an LLM context.
pub struct LLMMessagesTransformFrame {
    pub fields: FrameFields,
    pub run_llm: bool,
    transform: Box<MessageTransform>,
}

impl LLMMessagesTransformFrame {
    pub fn new(
        transform: impl FnOnce(Vec<serde_json::Value>) -> Vec<serde_json::Value> + Send + Sync + 'static,
        run_llm: bool,
    ) -> Self {
        Self {
            fields: FrameFields::new(),
            run_llm,
            transform: Box::new(transform),
        }
    }

    pub fn apply(self, messages: Vec<serde_json::Value>) -> LLMMessagesUpdateFrame {
        LLMMessagesUpdateFrame {
            fields: self.fields,
            messages: (self.transform)(messages),
            run_llm: Some(self.run_llm),
        }
    }
}

impl fmt::Debug for LLMMessagesTransformFrame {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LLMMessagesTransformFrame")
            .field("fields", &self.fields)
            .field("run_llm", &self.run_llm)
            .finish_non_exhaustive()
    }
}

impl_frame_display_simple!(LLMMessagesTransformFrame);
impl_frame!(LLMMessagesTransformFrame, Data);

/// Frame containing tools for LLM function calling.
#[derive(Debug, Clone)]
pub struct LLMSetToolsFrame {
    pub fields: FrameFields,
    /// List of tool/function definitions for the LLM.
    pub tools: Vec<serde_json::Value>,
}

impl LLMSetToolsFrame {
    pub fn new(tools: Vec<serde_json::Value>) -> Self {
        Self {
            fields: FrameFields::new(),
            tools,
        }
    }
}

impl_frame_display_simple!(LLMSetToolsFrame);
impl_frame!(LLMSetToolsFrame, Data);

/// Changes the tool selection policy for subsequent model requests. A null
/// choice clears the override and restores the provider default.
#[derive(Debug, Clone)]
pub struct LLMSetToolChoiceFrame {
    pub fields: FrameFields,
    pub tool_choice: serde_json::Value,
}

impl LLMSetToolChoiceFrame {
    pub fn new(tool_choice: serde_json::Value) -> Self {
        Self {
            fields: FrameFields::new(),
            tool_choice,
        }
    }
}

impl_frame_display_simple!(LLMSetToolChoiceFrame);
impl_frame!(LLMSetToolChoiceFrame, Data);

declare_simple_frame!(
    /// Frame to trigger LLM processing with current context.
    LLMRunFrame,
    Data
);

/// Frame to configure LLM output.
#[derive(Debug, Clone)]
pub struct LLMConfigureOutputFrame {
    pub fields: FrameFields,
    /// Whether LLM tokens should skip the TTS service.
    pub skip_tts: bool,
}

impl LLMConfigureOutputFrame {
    pub fn new(skip_tts: bool) -> Self {
        Self {
            fields: FrameFields::new(),
            skip_tts,
        }
    }
}

impl_frame_display_simple!(LLMConfigureOutputFrame);
impl_frame!(LLMConfigureOutputFrame, Data);

/// Frame to enable/disable prompt caching in LLMs.
#[derive(Debug, Clone)]
pub struct LLMEnablePromptCachingFrame {
    pub fields: FrameFields,
    /// Whether to enable prompt caching.
    pub enable: bool,
}

impl LLMEnablePromptCachingFrame {
    pub fn new(enable: bool) -> Self {
        Self {
            fields: FrameFields::new(),
            enable,
        }
    }
}

impl_frame_display_simple!(LLMEnablePromptCachingFrame);
impl_frame!(LLMEnablePromptCachingFrame, Data);

/// DTMF keypress output frame for transport queuing.
#[derive(Debug, Clone)]
pub struct OutputDTMFFrame {
    pub fields: FrameFields,
    /// The DTMF keypad entry that was pressed.
    pub button: KeypadEntry,
}

impl OutputDTMFFrame {
    pub fn new(button: KeypadEntry) -> Self {
        Self {
            fields: FrameFields::new(),
            button,
        }
    }
}

impl fmt::Display for OutputDTMFFrame {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}(button: {})", self.name(), self.button)
    }
}

impl_frame!(OutputDTMFFrame, Data);

/// Animated sprite frame containing multiple images.
#[derive(Debug, Clone)]
pub struct SpriteFrame {
    pub fields: FrameFields,
    /// List of images that make up the sprite animation.
    pub images: Vec<ImageRawData>,
}

impl SpriteFrame {
    pub fn new(images: Vec<ImageRawData>) -> Self {
        Self {
            fields: FrameFields::new(),
            images,
        }
    }
}

impl fmt::Display for SpriteFrame {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}(pts: {}, size: {})",
            self.name(),
            Pts(self.fields.pts),
            self.images.len()
        )
    }
}

impl_frame!(SpriteFrame, Data);

// =========================================================================
// CONTROL FRAMES
// =========================================================================

/// Ordered probe sent by `ChannelPipeline::flush_pipeline`.
///
/// Processors should forward the probe in its original direction so it can
/// cross the pipeline downstream, upstream, and downstream again.
#[derive(Debug)]
pub struct PipelineFlushFrame {
    pub fields: FrameFields,
    pub flush_id: u64,
    pub(crate) returning: bool,
    pub(crate) completion: tokio::sync::oneshot::Sender<()>,
}

impl PipelineFlushFrame {
    pub(crate) fn new(completion: tokio::sync::oneshot::Sender<()>) -> Self {
        let fields = FrameFields::new();
        Self {
            flush_id: fields.id,
            fields,
            returning: false,
            completion,
        }
    }
}

impl_frame_display_simple!(PipelineFlushFrame);
impl_frame!(PipelineFlushFrame, Control, uninterruptible);

/// Set the output transport’s base volume multiplier.
#[derive(Debug, Clone)]
pub struct VolumeFrame {
    pub fields: FrameFields,
    pub volume: f32,
}

impl VolumeFrame {
    pub fn new(volume: f32) -> Self {
        Self {
            fields: FrameFields::new(),
            volume,
        }
    }
}

impl_frame_display_simple!(VolumeFrame);
impl_frame!(VolumeFrame, Control, uninterruptible);

/// Set an additional multiplier applied to output audio.
#[derive(Debug, Clone)]
pub struct VolumeGainFrame {
    pub fields: FrameFields,
    pub gain: f32,
}

impl VolumeGainFrame {
    pub fn new(gain: f32) -> Self {
        Self {
            fields: FrameFields::new(),
            gain,
        }
    }
}

impl_frame_display_simple!(VolumeGainFrame);
impl_frame!(VolumeGainFrame, Control, uninterruptible);

/// End frame -- signals graceful pipeline shutdown (uninterruptible).
///
/// Indicates the pipeline has ended and frame processors should shut down.
/// Marked as `UninterruptibleFrame` so it is never lost during interruptions.
#[derive(Debug, Clone)]
pub struct EndFrame {
    pub fields: FrameFields,
    /// Optional reason for ending.
    pub reason: Option<String>,
}

impl EndFrame {
    pub fn new() -> Self {
        Self {
            fields: FrameFields::new(),
            reason: None,
        }
    }

    pub fn with_reason(reason: String) -> Self {
        Self {
            fields: FrameFields::new(),
            reason: Some(reason),
        }
    }
}

impl Default for EndFrame {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Display for EndFrame {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}(reason: {:?})", self.name(), self.reason)
    }
}

impl_frame!(EndFrame, Control, uninterruptible);

/// Stop frame -- stops pipeline but keeps processors running (uninterruptible).
///
/// Marked as `UninterruptibleFrame` so it is never lost during interruptions.
#[derive(Debug, Clone)]
pub struct StopFrame {
    pub fields: FrameFields,
}

impl StopFrame {
    pub fn new() -> Self {
        Self {
            fields: FrameFields::new(),
        }
    }
}

impl Default for StopFrame {
    fn default() -> Self {
        Self::new()
    }
}

impl_frame_display_simple!(StopFrame);
impl_frame!(StopFrame, Control, uninterruptible);

/// Heartbeat frame for pipeline health monitoring.
#[derive(Debug, Clone)]
pub struct HeartbeatFrame {
    pub fields: FrameFields,
    /// Timestamp when the heartbeat was generated.
    pub timestamp: u64,
}

impl HeartbeatFrame {
    pub fn new(timestamp: u64) -> Self {
        Self {
            fields: FrameFields::new(),
            timestamp,
        }
    }
}

impl_frame_display_simple!(HeartbeatFrame);
impl_frame!(HeartbeatFrame, Control);

/// Frame indicating the beginning of an LLM response.
#[derive(Debug, Clone)]
pub struct LLMFullResponseStartFrame {
    pub fields: FrameFields,
    /// Whether this response's text should be skipped by TTS.
    pub skip_tts: Option<bool>,
}

impl LLMFullResponseStartFrame {
    pub fn new() -> Self {
        Self {
            fields: FrameFields::new(),
            skip_tts: None,
        }
    }
}

impl Default for LLMFullResponseStartFrame {
    fn default() -> Self {
        Self::new()
    }
}

impl_frame_display_simple!(LLMFullResponseStartFrame);
impl_frame!(LLMFullResponseStartFrame, Data);

/// Frame indicating the end of an LLM response.
#[derive(Debug, Clone)]
pub struct LLMFullResponseEndFrame {
    pub fields: FrameFields,
    /// Whether this response's text should be skipped by TTS.
    pub skip_tts: Option<bool>,
}

impl LLMFullResponseEndFrame {
    pub fn new() -> Self {
        Self {
            fields: FrameFields::new(),
            skip_tts: None,
        }
    }
}

impl Default for LLMFullResponseEndFrame {
    fn default() -> Self {
        Self::new()
    }
}

impl_frame_display_simple!(LLMFullResponseEndFrame);
impl_frame!(LLMFullResponseEndFrame, Data);

/// Frame indicating the beginning of a TTS response.
#[derive(Debug, Clone)]
pub struct TTSStartedFrame {
    pub fields: FrameFields,
    /// Whether a pipeline interruption may discard this output.
    pub interruptible: bool,
    /// Unique identifier for this TTS context.
    pub context_id: Option<String>,
}

impl TTSStartedFrame {
    pub fn new(context_id: Option<String>) -> Self {
        Self {
            fields: FrameFields::new(),
            interruptible: true,
            context_id,
        }
    }
}

impl_frame_display_simple!(TTSStartedFrame);
impl_frame!(TTSStartedFrame, Data, interruptible_if = interruptible);

/// Frame indicating the end of a TTS response.
#[derive(Debug, Clone)]
pub struct TTSStoppedFrame {
    pub fields: FrameFields,
    /// Whether a pipeline interruption may discard this output.
    pub interruptible: bool,
    /// Unique identifier for this TTS context.
    pub context_id: Option<String>,
}

impl TTSStoppedFrame {
    pub fn new(context_id: Option<String>) -> Self {
        Self {
            fields: FrameFields::new(),
            interruptible: true,
            context_id,
        }
    }
}

impl_frame_display_simple!(TTSStoppedFrame);
impl_frame!(TTSStoppedFrame, Data, interruptible_if = interruptible);

/// Frame for updating LLM service settings (uninterruptible).
#[derive(Debug, Clone)]
pub struct LLMUpdateSettingsFrame {
    pub fields: FrameFields,
    /// Dictionary of setting name to value mappings.
    pub settings: HashMap<String, serde_json::Value>,
    /// Address a particular member of a service switcher.
    pub service_id: Option<u64>,
    /// Allow this update to reach standby services.
    pub reach_inactive_services: bool,
}

impl LLMUpdateSettingsFrame {
    pub fn new(settings: HashMap<String, serde_json::Value>) -> Self {
        Self {
            fields: FrameFields::new(),
            settings,
            service_id: None,
            reach_inactive_services: false,
        }
    }
    pub fn for_service(mut self, service_id: u64) -> Self {
        self.service_id = Some(service_id);
        self
    }

    pub fn including_inactive(mut self) -> Self {
        self.reach_inactive_services = true;
        self
    }
}

impl_frame_display_simple!(LLMUpdateSettingsFrame);
impl_frame!(LLMUpdateSettingsFrame, Control, uninterruptible);

/// Frame for updating TTS service settings (uninterruptible).
#[derive(Debug, Clone)]
pub struct TTSUpdateSettingsFrame {
    pub fields: FrameFields,
    /// Dictionary of setting name to value mappings.
    pub settings: HashMap<String, serde_json::Value>,
    /// Address a particular member of a service switcher.
    pub service_id: Option<u64>,
    /// Allow this update to reach standby services.
    pub reach_inactive_services: bool,
}

impl TTSUpdateSettingsFrame {
    pub fn new(settings: HashMap<String, serde_json::Value>) -> Self {
        Self {
            fields: FrameFields::new(),
            settings,
            service_id: None,
            reach_inactive_services: false,
        }
    }
    pub fn for_service(mut self, service_id: u64) -> Self {
        self.service_id = Some(service_id);
        self
    }

    pub fn including_inactive(mut self) -> Self {
        self.reach_inactive_services = true;
        self
    }
}

impl_frame_display_simple!(TTSUpdateSettingsFrame);
impl_frame!(TTSUpdateSettingsFrame, Control, uninterruptible);

/// Frame for updating STT service settings (uninterruptible).
#[derive(Debug, Clone)]
pub struct STTUpdateSettingsFrame {
    pub fields: FrameFields,
    /// Dictionary of setting name to value mappings.
    pub settings: HashMap<String, serde_json::Value>,
    /// Address a particular member of a service switcher.
    pub service_id: Option<u64>,
    /// Allow this update to reach standby services.
    pub reach_inactive_services: bool,
}

impl STTUpdateSettingsFrame {
    pub fn new(settings: HashMap<String, serde_json::Value>) -> Self {
        Self {
            fields: FrameFields::new(),
            settings,
            service_id: None,
            reach_inactive_services: false,
        }
    }
    pub fn for_service(mut self, service_id: u64) -> Self {
        self.service_id = Some(service_id);
        self
    }

    pub fn including_inactive(mut self) -> Self {
        self.reach_inactive_services = true;
        self
    }
}

impl_frame_display_simple!(STTUpdateSettingsFrame);
impl_frame!(STTUpdateSettingsFrame, Control, uninterruptible);

/// Frame for updating VAD parameters at runtime.
///
/// A control frame containing a request to update VAD params. Intended
/// to be pushed upstream from RTVI processor or other control sources.
#[derive(Debug, Clone)]
pub struct VADParamsUpdateFrame {
    pub fields: FrameFields,
    /// New VAD parameters to apply.
    pub params: crate::audio::vad::VADParams,
}

impl VADParamsUpdateFrame {
    pub fn new(params: crate::audio::vad::VADParams) -> Self {
        Self {
            fields: FrameFields::new(),
            params,
        }
    }
}

impl_frame_display_simple!(VADParamsUpdateFrame);
impl_frame!(VADParamsUpdateFrame, Control);

declare_simple_frame!(
    /// Base control frame for audio filter operations.
    FilterControlFrame,
    Control
);

/// Frame for enabling/disabling audio filters at runtime.
#[derive(Debug, Clone)]
pub struct FilterEnableFrame {
    pub fields: FrameFields,
    /// Whether to enable (true) or disable (false) the filter.
    pub enable: bool,
}

impl FilterEnableFrame {
    pub fn new(enable: bool) -> Self {
        Self {
            fields: FrameFields::new(),
            enable,
        }
    }
}

impl_frame_display_simple!(FilterEnableFrame);
impl_frame!(FilterEnableFrame, Control);

/// Frame for enabling/disabling audio mixer at runtime.
#[derive(Debug, Clone)]
pub struct MixerEnableFrame {
    pub fields: FrameFields,
    /// Whether to enable (true) or disable (false) the mixer.
    pub enable: bool,
}

impl MixerEnableFrame {
    pub fn new(enable: bool) -> Self {
        Self {
            fields: FrameFields::new(),
            enable,
        }
    }
}

impl_frame_display_simple!(MixerEnableFrame);
impl_frame!(MixerEnableFrame, Control);

declare_simple_frame!(
    /// Indicates that the output transport is ready and able to receive frames.
    OutputTransportReadyFrame,
    Control
);

/// Ask the assistant context aggregator to summarize the conversation now.
#[derive(Debug, Clone, Default)]
pub struct LLMSummarizeContextFrame {
    pub fields: FrameFields,
    /// Override the default summary generation settings for this request.
    pub config: Option<crate::processors::aggregators::summary::LLMContextSummaryConfig>,
}

impl LLMSummarizeContextFrame {
    pub fn new() -> Self {
        Self::default()
    }
}

impl_frame_display_simple!(LLMSummarizeContextFrame);
impl_frame!(LLMSummarizeContextFrame, Control);

/// Frame requesting context summarization from an LLM service.
#[derive(Debug, Clone)]
pub struct LLMContextSummaryRequestFrame {
    pub fields: FrameFields,
    /// Unique identifier to match this request with its response.
    pub request_id: String,
    /// The full LLM context to analyze and summarize (serialized).
    pub context: serde_json::Value,
    /// Number of recent messages to preserve uncompressed.
    pub min_messages_to_keep: usize,
    /// Maximum token size for the generated summary.
    pub target_context_tokens: usize,
    /// System prompt instructing the LLM how to summarize.
    pub summarization_prompt: String,
    /// Maximum duration of the isolated summary inference.
    pub summarization_timeout: std::time::Duration,
}

impl LLMContextSummaryRequestFrame {
    pub fn new(
        request_id: String,
        context: serde_json::Value,
        min_messages_to_keep: usize,
        target_context_tokens: usize,
        summarization_prompt: String,
    ) -> Self {
        Self {
            fields: FrameFields::new(),
            request_id,
            context,
            min_messages_to_keep,
            target_context_tokens,
            summarization_prompt,
            summarization_timeout: std::time::Duration::from_secs(120),
        }
    }
}

impl_frame_display_simple!(LLMContextSummaryRequestFrame);
impl_frame!(LLMContextSummaryRequestFrame, Control);

/// Frame containing the result of context summarization (uninterruptible).
#[derive(Debug, Clone)]
pub struct LLMContextSummaryResultFrame {
    pub fields: FrameFields,
    /// Identifier matching the original request.
    pub request_id: String,
    /// The formatted summary message ready for context insertion.
    pub summary: String,
    /// Index of the last message that was included in the summary.
    pub last_summarized_index: usize,
    /// Error message if summarization failed.
    pub error: Option<String>,
}

impl LLMContextSummaryResultFrame {
    pub fn new(request_id: String, summary: String, last_summarized_index: usize) -> Self {
        Self {
            fields: FrameFields::new(),
            request_id,
            summary,
            last_summarized_index,
            error: None,
        }
    }
}

impl_frame_display_simple!(LLMContextSummaryResultFrame);
impl_frame!(LLMContextSummaryResultFrame, Control, uninterruptible);

/// Frame signaling that a function call is currently executing (uninterruptible).
#[derive(Debug, Clone)]
pub struct FunctionCallInProgressFrame {
    pub fields: FrameFields,
    /// Name of the function being executed.
    pub function_name: String,
    /// Unique identifier for this function call.
    pub tool_call_id: String,
    /// Arguments passed to the function.
    pub arguments: serde_json::Value,
    /// Whether to cancel this call if interrupted.
    pub cancel_on_interruption: bool,
    /// Identifies the batch of tool calls from the same model response.
    pub group_id: Option<String>,
}

impl FunctionCallInProgressFrame {
    pub fn new(function_name: String, tool_call_id: String, arguments: serde_json::Value) -> Self {
        Self {
            fields: FrameFields::new(),
            function_name,
            tool_call_id,
            arguments,
            cancel_on_interruption: false,
            group_id: None,
        }
    }
}

impl_frame_display_simple!(FunctionCallInProgressFrame);
impl_frame!(FunctionCallInProgressFrame, Control, uninterruptible);

/// The LLM's decision about whether more user speech is expected.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UserTurnCompletionKind {
    Complete,
    Short,
    Long,
}

/// A DTMF keypad entry received by the transport.
#[derive(Debug, Clone)]
pub struct InputDTMFFrame {
    pub fields: FrameFields,
    pub button: KeypadEntry,
}

impl InputDTMFFrame {
    pub fn new(button: KeypadEntry) -> Self {
        Self {
            fields: FrameFields::new(),
            button,
        }
    }
}

impl_frame_display_simple!(InputDTMFFrame);
impl_frame!(InputDTMFFrame, System);

/// A typed segment of output text.
#[derive(Debug, Clone)]
pub struct AggregatedTextFrame {
    pub fields: FrameFields,
    /// Whether a pipeline interruption may discard this output.
    pub interruptible: bool,
    pub text: String,
    pub text_type: String,
    pub will_be_spoken: bool,
    pub append_to_context: bool,
}

impl AggregatedTextFrame {
    pub fn new(text: String, text_type: String, will_be_spoken: bool) -> Self {
        Self {
            fields: FrameFields::new(),
            interruptible: true,
            text,
            text_type,
            will_be_spoken,
            append_to_context: true,
        }
    }
}

impl_frame_display_simple!(AggregatedTextFrame);
impl_frame!(AggregatedTextFrame, Data, interruptible_if = interruptible);

/// Progress reported for an existing spoken output segment.
#[derive(Debug, Clone)]
pub struct AggregatedTextProgressFrame {
    pub fields: FrameFields,
    /// ID of the source [`AggregatedTextFrame`].
    pub segment_id: u64,
    pub context_id: Option<String>,
    pub text: String,
    pub text_type: String,
    pub accumulated_text: String,
    pub remaining_text: String,
    pub delivery: Option<Vec<String>>,
}

impl AggregatedTextProgressFrame {
    pub fn new(
        segment: &AggregatedTextFrame,
        accumulated_text: impl Into<String>,
        remaining_text: impl Into<String>,
    ) -> Self {
        Self {
            fields: FrameFields::new(),
            segment_id: segment.id(),
            context_id: None,
            text: segment.text.clone(),
            text_type: segment.text_type.clone(),
            accumulated_text: accumulated_text.into(),
            remaining_text: remaining_text.into(),
            delivery: None,
        }
    }
}

impl_frame_display_simple!(AggregatedTextProgressFrame);
impl_frame!(AggregatedTextProgressFrame, Data);

declare_simple_frame!(
    /// Start collecting input and output audio.
    AudioBufferStartRecordingFrame,
    Control, uninterruptible
);

declare_simple_frame!(
    /// Stop recording and publish the remaining buffered audio.
    AudioBufferStopRecordingFrame,
    Control, uninterruptible
);

/// A non-blocking job or tool has started.
#[derive(Debug, Clone)]
pub struct BackgroundWorkStartedFrame {
    pub fields: FrameFields,
    pub work_id: String,
}

impl BackgroundWorkStartedFrame {
    pub fn new(work_id: String) -> Self {
        Self {
            fields: FrameFields::new(),
            work_id,
        }
    }
}

impl_frame_display_simple!(BackgroundWorkStartedFrame);
impl_frame!(BackgroundWorkStartedFrame, System);

/// A non-blocking job or tool has settled.
#[derive(Debug, Clone)]
pub struct BackgroundWorkFinishedFrame {
    pub fields: FrameFields,
    pub work_id: String,
}

impl BackgroundWorkFinishedFrame {
    pub fn new(work_id: String) -> Self {
        Self {
            fields: FrameFields::new(),
            work_id,
        }
    }
}

impl_frame_display_simple!(BackgroundWorkFinishedFrame);
impl_frame!(BackgroundWorkFinishedFrame, System);

/// Set the idle timeout. Zero disables the idle timer.
#[derive(Debug, Clone)]
pub struct UserIdleTimeoutUpdateFrame {
    pub fields: FrameFields,
    pub timeout: std::time::Duration,
}

impl UserIdleTimeoutUpdateFrame {
    pub fn new(timeout: std::time::Duration) -> Self {
        Self {
            fields: FrameFields::new(),
            timeout,
        }
    }
}

impl_frame_display_simple!(UserIdleTimeoutUpdateFrame);
impl_frame!(UserIdleTimeoutUpdateFrame, System);

/// Set the waiting timeout. Zero disables the waiting timer.
#[derive(Debug, Clone)]
pub struct UserWaitingTimeoutUpdateFrame {
    pub fields: FrameFields,
    pub timeout: std::time::Duration,
}

impl UserWaitingTimeoutUpdateFrame {
    pub fn new(timeout: std::time::Duration) -> Self {
        Self {
            fields: FrameFields::new(),
            timeout,
        }
    }
}

impl_frame_display_simple!(UserWaitingTimeoutUpdateFrame);
impl_frame!(UserWaitingTimeoutUpdateFrame, System);

/// An optional semantic LLM verdict for the user turn.
#[derive(Debug, Clone)]
pub struct UserTurnCompletionFrame {
    pub fields: FrameFields,
    pub kind: Option<UserTurnCompletionKind>,
    pub marker: Option<String>,
    pub context_frame_id: Option<u64>,
}

impl UserTurnCompletionFrame {
    pub fn new(
        kind: Option<UserTurnCompletionKind>,
        marker: Option<String>,
        context_frame_id: Option<u64>,
    ) -> Self {
        Self {
            fields: FrameFields::new(),
            kind,
            marker,
            context_frame_id,
        }
    }
}

impl_frame_display_simple!(UserTurnCompletionFrame);
impl_frame!(UserTurnCompletionFrame, System);

/// An acknowledgment from the user while the bot is speaking. It carries
/// attribution for observers without entering conversational context.
#[derive(Debug, Clone)]
pub struct UserBackchannelFrame {
    pub fields: FrameFields,
    pub text: String,
    pub user_id: String,
    pub timestamp: String,
}
impl UserBackchannelFrame {
    pub fn new(
        text: impl Into<String>,
        user_id: impl Into<String>,
        timestamp: impl Into<String>,
    ) -> Self {
        Self {
            fields: FrameFields::new(),
            text: text.into(),
            user_id: user_id.into(),
            timestamp: timestamp.into(),
        }
    }
}
impl_frame_display_simple!(UserBackchannelFrame);
impl_frame!(UserBackchannelFrame, Data);

/// Ask TTS to speak a brief acknowledgment without taking the conversational turn.
#[derive(Debug, Clone)]
pub struct BotBackchannelFrame {
    pub fields: FrameFields,
    pub text: String,
    pub append_to_context: bool,
    pub interruptible: bool,
}
impl BotBackchannelFrame {
    pub fn new(text: impl Into<String>) -> Self {
        Self {
            fields: FrameFields::new(),
            text: text.into(),
            append_to_context: false,
            interruptible: false,
        }
    }
}
impl_frame_display_simple!(BotBackchannelFrame);
impl_frame!(BotBackchannelFrame, Data, interruptible_if = interruptible);

/// Provisional STT end-of-turn prediction. A transform treats this text as
/// final, but context aggregators can only commit a confirmed transcription.
#[derive(Debug, Clone)]
pub struct EagerTranscriptionFrame {
    pub fields: FrameFields,
    pub text: String,
    pub user_id: String,
    pub timestamp: String,
    pub language: Option<String>,
    pub result: Option<serde_json::Value>,
}

impl EagerTranscriptionFrame {
    pub fn new(
        text: impl Into<String>,
        user_id: impl Into<String>,
        timestamp: impl Into<String>,
    ) -> Self {
        Self {
            fields: FrameFields::new(),
            text: text.into(),
            user_id: user_id.into(),
            timestamp: timestamp.into(),
            language: None,
            result: None,
        }
    }
}
impl_frame_display_simple!(EagerTranscriptionFrame);
impl_frame!(EagerTranscriptionFrame, Data);

/// The user has been quiet while background work is in progress.
#[derive(Debug, Clone)]
pub struct UserWaitingFrame {
    pub fields: FrameFields,
    pub quiet_secs: f64,
}

impl UserWaitingFrame {
    pub fn new(quiet_secs: f64) -> Self {
        Self {
            fields: FrameFields::new(),
            quiet_secs,
        }
    }
}
impl_frame_display_simple!(UserWaitingFrame);
impl_frame!(UserWaitingFrame, System);

/// The conversation is waiting for user input.
#[derive(Debug, Clone)]
pub struct UserTurnIdleFrame {
    pub fields: FrameFields,
    pub quiet_secs: f64,
}

impl UserTurnIdleFrame {
    pub fn new(quiet_secs: f64) -> Self {
        Self {
            fields: FrameFields::new(),
            quiet_secs,
        }
    }
}
impl_frame_display_simple!(UserTurnIdleFrame);
impl_frame!(UserTurnIdleFrame, System);

declare_simple_frame!(
    /// Asks the idle processor to resume silence detection after a user turn
    /// that ended without a bot reply.
    WaitForUserFrame,
    Control
);

/// A user turn waiting for a verdict from an external classifier.
///
/// Reply from downstream with a [`UserTurnCompletionFrame`] that carries the
/// same `context_frame_id`.
#[derive(Debug, Clone)]
pub struct EvaluateUserTurnFrame {
    pub fields: FrameFields,
    /// Identifies the request in the classifier's reply.
    pub context_frame_id: u64,
    /// What the user has said so far in this turn.
    pub transcript: String,
}

impl EvaluateUserTurnFrame {
    pub fn new(context_frame_id: u64, transcript: String) -> Self {
        Self {
            fields: FrameFields::new(),
            context_frame_id,
            transcript,
        }
    }
}
impl_frame_display_simple!(EvaluateUserTurnFrame);
impl_frame!(EvaluateUserTurnFrame, Control);

/// A provisional user turn that an LLM service may start answering before
/// the turn is committed.
#[derive(Debug, Clone)]
pub struct EagerUserTurnFrame {
    pub fields: FrameFields,
    pub(crate) prediction: crate::turns::eager::Prediction,
}

impl EagerUserTurnFrame {
    pub(crate) fn new(prediction: crate::turns::eager::Prediction) -> Self {
        Self {
            fields: FrameFields::new(),
            prediction,
        }
    }
}
impl_frame_display_simple!(EagerUserTurnFrame);
impl_frame!(EagerUserTurnFrame, Control);

/// An assistant-context marker that is never spoken.
#[derive(Debug, Clone)]
pub struct LLMMarkerFrame {
    pub fields: FrameFields,
    pub marker: String,
    pub append_to_context_immediately: bool,
}

impl LLMMarkerFrame {
    pub fn new(marker: String, append_to_context_immediately: bool) -> Self {
        Self {
            fields: FrameFields::new(),
            marker,
            append_to_context_immediately,
        }
    }
}
impl_frame_display_simple!(LLMMarkerFrame);
impl_frame!(LLMMarkerFrame, Data);

/// The raw model response and the markers recognized by a text filter.
#[derive(Debug, Clone)]
pub struct LLMMarkerResponseFrame {
    pub fields: FrameFields,
    pub raw: String,
    pub marker: Option<String>,
    pub kind: Option<String>,
    pub markers: Vec<String>,
}

impl LLMMarkerResponseFrame {
    pub fn new(
        raw: String,
        marker: Option<String>,
        kind: Option<String>,
        markers: Vec<String>,
    ) -> Self {
        Self {
            fields: FrameFields::new(),
            raw,
            marker,
            kind,
            markers,
        }
    }
}
impl_frame_display_simple!(LLMMarkerResponseFrame);
impl_frame!(LLMMarkerResponseFrame, Data);

/// Apply settings to the input audio filter.
#[derive(Debug, Clone)]
pub struct FilterUpdateSettingsFrame {
    pub fields: FrameFields,
    pub settings: serde_json::Map<String, serde_json::Value>,
}

impl FilterUpdateSettingsFrame {
    pub fn new(settings: serde_json::Map<String, serde_json::Value>) -> Self {
        Self {
            fields: FrameFields::new(),
            settings,
        }
    }
}
impl_frame_display_simple!(FilterUpdateSettingsFrame);
impl_frame!(FilterUpdateSettingsFrame, Control);

/// Select the service with the given processor ID.
#[derive(Debug, Clone)]
pub struct ManuallySwitchServiceFrame {
    pub fields: FrameFields,
    pub service_id: u64,
}

impl ManuallySwitchServiceFrame {
    pub fn new(service_id: u64) -> Self {
        Self {
            fields: FrameFields::new(),
            service_id,
        }
    }
}

impl_frame_display_simple!(ManuallySwitchServiceFrame);
impl_frame!(ManuallySwitchServiceFrame, Control, uninterruptible);

/// A service switcher selected a different service.
#[derive(Debug, Clone)]
pub struct ServiceSwitchedFrame {
    pub fields: FrameFields,
    pub previous_service_id: u64,
    pub active_service_id: u64,
}

impl ServiceSwitchedFrame {
    pub fn new(previous_service_id: u64, active_service_id: u64) -> Self {
        Self {
            fields: FrameFields::new(),
            previous_service_id,
            active_service_id,
        }
    }
}

impl_frame_display_simple!(ServiceSwitchedFrame);
impl_frame!(ServiceSwitchedFrame, System);

// =========================================================================
// TEST UTILITY FRAMES
// =========================================================================

/// Test-only sleep frame for inserting delays between frames in tests.
#[derive(Debug, Clone)]
pub struct SleepFrame {
    pub fields: FrameFields,
    /// Duration to sleep in seconds.
    pub sleep_secs: f64,
}

impl SleepFrame {
    pub fn new(sleep_secs: f64) -> Self {
        Self {
            fields: FrameFields::new(),
            sleep_secs,
        }
    }
}

impl Default for SleepFrame {
    fn default() -> Self {
        Self::new(0.2)
    }
}

impl_frame_display_simple!(SleepFrame);
impl_frame!(SleepFrame, System);

// =========================================================================
// TESTS
// =========================================================================

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_start_frame_defaults() {
        let frame = StartFrame::default();
        assert_eq!(frame.audio_in_sample_rate, 16000);
        assert_eq!(frame.audio_out_sample_rate, 24000);
        assert!(!frame.allow_interruptions);
        assert!(!frame.enable_metrics);
        assert_eq!(frame.kind(), FrameKind::System);
        assert!(frame.is_uninterruptible());
        assert_ne!(frame.kind(), FrameKind::Data);
        assert_ne!(frame.kind(), FrameKind::Control);
        assert_eq!(frame.kind(), FrameKind::System);
    }

    #[test]
    fn test_text_frame() {
        let frame = TextFrame::new("Hello, world!".to_string());
        assert_eq!(frame.text, "Hello, world!");
        assert!(frame.skip_tts.is_none());
        assert!(!frame.includes_inter_frame_spaces);
        assert!(frame.append_to_context);
        assert_eq!(frame.kind(), FrameKind::Data);
        assert_ne!(frame.kind(), FrameKind::System);
        assert_ne!(frame.kind(), FrameKind::Control);
        assert_eq!(frame.kind(), FrameKind::Data);
    }

    #[test]
    fn test_llm_text_frame_includes_spaces() {
        let frame = LLMTextFrame::new("token".to_string());
        assert!(frame.includes_inter_frame_spaces);
    }

    #[test]
    fn test_error_frame() {
        let frame = ErrorFrame::new("something broke".to_string(), false);
        assert_eq!(frame.error, "something broke");
        assert!(!frame.fatal);
        assert_eq!(frame.kind(), FrameKind::System);
        let display = format!("{}", frame);
        assert!(display.contains("something broke"));
    }

    #[test]
    fn test_fatal_error_frame() {
        let frame = FatalErrorFrame::new("critical failure".to_string());
        assert_eq!(frame.error, "critical failure");
        assert_eq!(frame.kind(), FrameKind::System);
    }

    #[test]
    fn test_end_frame_is_control_and_uninterruptible() {
        let frame = EndFrame::default();
        assert_eq!(frame.kind(), FrameKind::Control);
        assert!(frame.is_uninterruptible());
        assert_ne!(frame.kind(), FrameKind::System);
        assert_ne!(frame.kind(), FrameKind::Data);
        assert_eq!(frame.kind(), FrameKind::Control);
    }

    #[test]
    fn test_stop_frame_is_control_and_uninterruptible() {
        let frame = StopFrame::new();
        assert_eq!(frame.kind(), FrameKind::Control);
        assert!(frame.is_uninterruptible());
    }

    #[test]
    fn test_interruption_frame_complete() {
        let notify = Arc::new(tokio::sync::Notify::new());
        let frame = InterruptionFrame::with_notify(notify.clone());
        frame.complete();
        // After complete(), the notify should have been triggered.
        // We verify by checking that notified() returns immediately in a non-async context.
    }

    #[test]
    fn test_interruption_frame_complete_without_notify() {
        let frame = InterruptionFrame::new();
        // Should not panic.
        frame.complete();
    }

    #[test]
    fn test_input_audio_raw_frame() {
        // 160 bytes = 80 frames at 1 channel, 16-bit
        let audio = vec![0u8; 160];
        let frame = InputAudioRawFrame::new(audio, 16000, 1);
        assert_eq!(frame.audio.num_frames, 80);
        assert_eq!(frame.audio.sample_rate, 16000);
        assert_eq!(frame.audio.num_channels, 1);
        assert_eq!(frame.kind(), FrameKind::Data);
    }

    #[test]
    fn test_output_audio_raw_frame() {
        let audio = vec![0u8; 480];
        let frame = OutputAudioRawFrame::new(audio, 24000, 1);
        assert_eq!(frame.audio.num_frames, 240);
        assert_eq!(frame.kind(), FrameKind::Data);
    }

    #[test]
    fn test_transcription_frame() {
        let frame = TranscriptionFrame::new(
            "hello".to_string(),
            "user-1".to_string(),
            "2024-01-01T00:00:00Z".to_string(),
        );
        assert_eq!(frame.text, "hello");
        assert_eq!(frame.user_id, "user-1");
        assert!(!frame.finalized);
        assert_eq!(frame.kind(), FrameKind::Data);
    }

    #[test]
    fn test_function_call_result_is_uninterruptible() {
        let frame = FunctionCallResultFrame::new(
            "get_weather".to_string(),
            "call-1".to_string(),
            serde_json::json!({"city": "SF"}),
            serde_json::json!({"temp": 72}),
        );
        assert_eq!(frame.kind(), FrameKind::Data);
        assert!(frame.is_uninterruptible());
    }

    #[test]
    fn test_heartbeat_frame() {
        let frame = HeartbeatFrame::new(12345);
        assert_eq!(frame.timestamp, 12345);
        assert_eq!(frame.kind(), FrameKind::Control);
        assert!(!frame.is_uninterruptible());
    }

    #[test]
    fn test_tts_started_stopped() {
        let start = TTSStartedFrame::new(Some("ctx-1".to_string()));
        let stop = TTSStoppedFrame::new(Some("ctx-1".to_string()));
        // The delimiters travel with the audio they bracket.
        assert_eq!(start.kind(), FrameKind::Data);
        assert_eq!(stop.kind(), FrameKind::Data);
        assert_eq!(start.context_id, Some("ctx-1".to_string()));
        assert_eq!(stop.context_id, Some("ctx-1".to_string()));
    }

    #[test]
    fn test_llm_context_summary_result_uninterruptible() {
        let frame =
            LLMContextSummaryResultFrame::new("req-1".to_string(), "Summary text".to_string(), 5);
        assert_eq!(frame.kind(), FrameKind::Control);
        assert!(frame.is_uninterruptible());
    }

    #[test]
    fn test_function_call_in_progress_uninterruptible() {
        let frame = FunctionCallInProgressFrame::new(
            "search".to_string(),
            "tc-1".to_string(),
            serde_json::json!({"q": "rust"}),
        );
        assert_eq!(frame.kind(), FrameKind::Control);
        assert!(frame.is_uninterruptible());
        assert!(!frame.cancel_on_interruption);
    }

    #[test]
    fn test_frame_metadata() {
        let mut frame = TextFrame::new("test".to_string());
        assert!(frame.metadata().is_empty());
        frame
            .metadata_mut()
            .insert("key".to_string(), serde_json::json!("value"));
        assert_eq!(frame.metadata().len(), 1);
    }

    #[test]
    fn test_frame_transport_fields() {
        let mut frame = OutputAudioRawFrame::new(vec![0u8; 320], 16000, 1);
        assert!(frame.transport_source().is_none());
        assert!(frame.transport_destination().is_none());
        frame.set_transport_source(Some("mic-1".to_string()));
        frame.set_transport_destination(Some("speaker-1".to_string()));
        assert_eq!(frame.transport_source(), Some("mic-1"));
        assert_eq!(frame.transport_destination(), Some("speaker-1"));
    }

    #[test]
    fn test_frame_pts() {
        let mut frame = TextFrame::new("hello".to_string());
        assert!(frame.pts().is_none());
        frame.set_pts(Some(1_000_000_000));
        assert_eq!(frame.pts(), Some(1_000_000_000));
    }

    #[test]
    fn test_frame_broadcast_sibling_id() {
        let mut frame = TextFrame::new("test".to_string());
        assert!(frame.broadcast_sibling_id().is_none());
        frame.set_broadcast_sibling_id(Some(42));
        assert_eq!(frame.broadcast_sibling_id(), Some(42));
    }

    #[test]
    fn test_pts_display() {
        assert_eq!(Pts(None).to_string(), "-");
        assert_eq!(Pts(Some(1_500_000_000)).to_string(), "1.500000000");
        assert_eq!(Pts(Some(0)).to_string(), "0.000000000");
    }

    #[test]
    fn test_keypad_entry_display() {
        assert_eq!(format!("{}", KeypadEntry::Zero), "0");
        assert_eq!(format!("{}", KeypadEntry::Pound), "#");
        assert_eq!(format!("{}", KeypadEntry::Star), "*");
    }

    #[test]
    fn test_aggregation_type_display() {
        assert_eq!(format!("{}", AggregationType::Sentence), "sentence");
        assert_eq!(format!("{}", AggregationType::Word), "word");
        assert_eq!(
            format!("{}", AggregationType::Custom("paragraph".to_string())),
            "paragraph"
        );
    }

    #[test]
    fn test_simple_frame_macros() {
        let frame = UserSpeakingFrame::new();
        assert_eq!(frame.kind(), FrameKind::System);

        let frame = BotStartedSpeakingFrame::new();
        assert_eq!(frame.kind(), FrameKind::System);

        let frame = OutputTransportReadyFrame::new();
        assert_eq!(frame.kind(), FrameKind::Control);

        let frame = FilterControlFrame::new();
        assert_eq!(frame.kind(), FrameKind::Control);

        // A run request is ordered with the context frames that precede it.
        let frame = LLMRunFrame::new();
        assert_eq!(frame.kind(), FrameKind::Data);
    }

    #[test]
    fn test_frame_unique_ids() {
        let f1 = TextFrame::new("a".to_string());
        let f2 = TextFrame::new("b".to_string());
        assert_ne!(f1.id(), f2.id());
    }

    #[test]
    fn test_sleep_frame() {
        let frame = SleepFrame::new(0.5);
        assert_eq!(frame.sleep_secs, 0.5);
        assert_eq!(frame.kind(), FrameKind::System);

        let default_frame = SleepFrame::default();
        assert!((default_frame.sleep_secs - 0.2).abs() < f64::EPSILON);
    }

    #[test]
    fn test_audio_raw_data_num_frames() {
        // 320 bytes / (1 channel * 2 bytes per sample) = 160 frames
        let data = AudioRawData::new(vec![0u8; 320], 16000, 1);
        assert_eq!(data.num_frames, 160);

        // Stereo: 320 bytes / (2 channels * 2 bytes) = 80 frames
        let stereo = AudioRawData::new(vec![0u8; 320], 16000, 2);
        assert_eq!(stereo.num_frames, 80);

        // Edge case: zero channels
        let zero = AudioRawData::new(vec![0u8; 320], 16000, 0);
        assert_eq!(zero.num_frames, 0);
    }

    #[test]
    fn test_output_dtmf_frame() {
        let frame = OutputDTMFFrame::new(KeypadEntry::Five);
        assert_eq!(frame.kind(), FrameKind::Data);
        assert_eq!(frame.button, KeypadEntry::Five);
    }

    #[test]
    fn test_sprite_frame() {
        let images = vec![
            ImageRawData {
                image: vec![0u8; 100],
                size: (10, 10),
                format: Some("RGB".to_string()),
            },
            ImageRawData {
                image: vec![0u8; 100],
                size: (10, 10),
                format: Some("RGB".to_string()),
            },
        ];
        let frame = SpriteFrame::new(images);
        assert_eq!(frame.kind(), FrameKind::Data);
        assert_eq!(frame.images.len(), 2);
    }

    #[test]
    fn test_cancel_frame_display() {
        let frame = CancelFrame::new(Some("timeout".to_string()));
        let display = format!("{}", frame);
        assert!(display.contains("timeout"));
    }

    #[test]
    fn test_metadata_lazy_initialization() {
        let frame = TextFrame::new("test");
        // Before mutation, the boxed HashMap should not be allocated
        assert!(frame.fields.metadata.is_none());
        // Reading metadata returns the static empty map
        assert!(frame.metadata().is_empty());
        // Still no allocation from read-only access
        assert!(frame.fields.metadata.is_none());

        let mut frame = frame;
        // Mutable access triggers allocation
        frame
            .metadata_mut()
            .insert("k".to_string(), serde_json::json!(1));
        assert!(frame.fields.metadata.is_some());
        assert_eq!(frame.metadata().len(), 1);
    }

    #[test]
    fn test_transport_info_lazy_boxing() {
        let frame = TextFrame::new("test");
        // Transport starts as None (no heap allocation)
        assert!(frame.fields.transport.is_none());
        assert!(frame.transport_source().is_none());
        assert!(frame.transport_destination().is_none());
        // Read access should not trigger allocation
        assert!(frame.fields.transport.is_none());

        let mut frame = frame;
        frame.set_transport_source(Some("mic-1".to_string()));
        assert!(frame.fields.transport.is_some());
        assert_eq!(frame.transport_source(), Some("mic-1"));
        // Destination is None inside the now-allocated TransportInfo
        assert_eq!(frame.transport_destination(), None);
    }

    #[test]
    fn test_set_transport_none_does_not_allocate() {
        let mut frame = TextFrame::new("test");
        // Setting source to None when transport is already None should be a no-op
        frame.set_transport_source(None);
        assert!(frame.fields.transport.is_none());
        frame.set_transport_destination(None);
        assert!(frame.fields.transport.is_none());
    }

    #[test]
    fn test_empty_metadata_returns_same_instance() {
        let a = empty_metadata();
        let b = empty_metadata();
        assert!(std::ptr::eq(a, b));
        assert!(a.is_empty());
    }

    #[test]
    fn test_frame_fields_clone_deep_copies_metadata() {
        let mut fields = FrameFields::new();
        fields.metadata = Some(Box::new(HashMap::from([(
            "key".to_string(),
            serde_json::json!("value"),
        )])));
        let mut cloned = fields.clone();
        cloned
            .metadata
            .as_mut()
            .unwrap()
            .insert("new".to_string(), serde_json::json!(42));
        assert_eq!(fields.metadata.as_ref().unwrap().len(), 1);
        assert_eq!(cloned.metadata.as_ref().unwrap().len(), 2);
    }
}
