// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! [`FrameEnum`]: the closed set of frame types that flow through a pipeline.
//!
//! Processors match on the enum exhaustively. The enum, its [`FrameType`]
//! discriminant and the `From` conversions are generated from one table, so
//! adding a frame is a single line here plus its struct definition.

use std::fmt;

use super::*;

// ---------------------------------------------------------------------------
// Extension frame for third-party extensibility
// ---------------------------------------------------------------------------

/// Extension frame for types not known at compile time.
///
/// Provides an escape hatch for downstream crates to define custom frames
/// without modifying the core enum.
pub struct ExtensionFrame {
    pub fields: FrameFields,
    /// The custom frame data.
    pub data: Box<dyn std::any::Any + Send + Sync>,
    /// A static name for the extension frame type.
    pub type_name: &'static str,
    /// The frame kind classification (default: `FrameKind::Control`).
    pub kind: FrameKind,
    /// Whether this frame survives interruptions (default: `false`).
    pub uninterruptible: bool,
}

impl ExtensionFrame {
    /// Create a new extension frame with the given data and type name.
    ///
    /// Defaults to `FrameKind::Control` and interruptible (`uninterruptible = false`).
    pub fn new(data: Box<dyn std::any::Any + Send + Sync>, type_name: &'static str) -> Self {
        Self {
            fields: FrameFields::new(),
            data,
            type_name,
            kind: FrameKind::Control,
            uninterruptible: false,
        }
    }

    /// Set the frame kind classification.
    pub fn with_kind(mut self, kind: FrameKind) -> Self {
        self.kind = kind;
        self
    }

    /// Set whether this frame should survive interruptions.
    pub fn with_uninterruptible(mut self, uninterruptible: bool) -> Self {
        self.uninterruptible = uninterruptible;
        self
    }
}

impl fmt::Debug for ExtensionFrame {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ExtensionFrame")
            .field("type_name", &self.type_name)
            .field("id", &self.fields.id)
            .field("kind", &self.kind)
            .field("uninterruptible", &self.uninterruptible)
            .finish_non_exhaustive()
    }
}

impl fmt::Display for ExtensionFrame {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "ExtensionFrame({})", self.type_name)
    }
}

impl Frame for ExtensionFrame {
    fn name(&self) -> &'static str {
        self.type_name
    }
    fn kind(&self) -> FrameKind {
        self.kind
    }
    fn is_uninterruptible(&self) -> bool {
        self.uninterruptible
    }
    fn fields(&self) -> &FrameFields {
        &self.fields
    }
    fn fields_mut(&mut self) -> &mut FrameFields {
        &mut self.fields
    }
}

// ---------------------------------------------------------------------------
// The frame enum
// ---------------------------------------------------------------------------

macro_rules! define_frames {
    ($( $(#[$meta:meta])* $variant:ident($ty:ident), )+) => {
        /// Every frame type that can flow through a pipeline.
        ///
        /// Each variant holds its frame struct by value, so processors can
        /// match exhaustively and move payloads without reference counting.
        #[derive(Debug)]
        pub enum FrameEnum {
            $( $(#[$meta])* $variant($ty), )+
        }

        /// The type of a frame without its payload.
        ///
        /// Observers and metrics use this to identify frames cheaply; it is
        /// `Copy`, hashable and has one value per [`FrameEnum`] variant.
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
        pub enum FrameType {
            $( $variant, )+
        }

        impl FrameType {
            /// The name of the frame struct this type stands for.
            pub const fn name(self) -> &'static str {
                match self {
                    $( Self::$variant => stringify!($ty), )+
                }
            }
        }

        impl fmt::Display for FrameType {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(self.name())
            }
        }

        impl FrameEnum {
            /// The type of this frame.
            pub fn frame_type(&self) -> FrameType {
                match self {
                    $( Self::$variant(_) => FrameType::$variant, )+
                }
            }

            /// Copy a frame for a second branch, preserving its identity.
            /// Work owned by a one-shot callback, flush probe or arbitrary
            /// extension cannot be duplicated.
            pub fn try_clone(&self) -> Option<Self> {
                match self {
                    $( Self::$variant(frame) => frame.duplicate(), )+
                }
            }

        }

        impl Frame for FrameEnum {
            fn name(&self) -> &'static str {
                match self {
                    $( Self::$variant(frame) => frame.name(), )+
                }
            }
            fn kind(&self) -> FrameKind {
                match self {
                    $( Self::$variant(frame) => frame.kind(), )+
                }
            }
            fn is_uninterruptible(&self) -> bool {
                match self {
                    $( Self::$variant(frame) => frame.is_uninterruptible(), )+
                }
            }
            fn fields(&self) -> &FrameFields {
                match self {
                    $( Self::$variant(frame) => &frame.fields, )+
                }
            }
            fn fields_mut(&mut self) -> &mut FrameFields {
                match self {
                    $( Self::$variant(frame) => &mut frame.fields, )+
                }
            }
        }

        impl fmt::Display for FrameEnum {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                match self {
                    $( Self::$variant(frame) => fmt::Display::fmt(frame, f), )+
                }
            }
        }

        $(
            impl From<$ty> for FrameEnum {
                fn from(frame: $ty) -> Self {
                    Self::$variant(frame)
                }
            }
        )+
    };
}

define_frames! {
    /// Initial frame to start pipeline processing.
    Start(StartFrame),
    BotConnected(BotConnectedFrame),
    ClientConnected(ClientConnectedFrame),
    /// Pipeline cancellation request.
    Cancel(CancelFrame),
    /// Error notification (may be fatal).
    Error(ErrorFrame),
    /// Fatal error causing bot shutdown.
    FatalError(FatalErrorFrame),
    /// Interruption signal (user started speaking over bot).
    Interruption(InterruptionFrame),
    UserTurnResponseCancel(UserTurnResponseCancelFrame),
    /// User turn started.
    UserStartedSpeaking(UserStartedSpeakingFrame),
    /// User turn ended.
    UserStoppedSpeaking(UserStoppedSpeakingFrame),
    /// User is currently speaking.
    UserSpeaking(UserSpeakingFrame),
    /// Bot started speaking.
    BotStartedSpeaking(BotStartedSpeakingFrame),
    /// Bot stopped speaking.
    BotStoppedSpeaking(BotStoppedSpeakingFrame),
    /// Bot is currently speaking.
    BotSpeaking(BotSpeakingFrame),
    /// User muted.
    UserMuteStarted(UserMuteStartedFrame),
    /// User unmuted.
    UserMuteStopped(UserMuteStoppedFrame),
    /// Performance metrics.
    Metrics(MetricsFrame),
    /// STT mute/unmute.
    STTMute(STTMuteFrame),
    /// Raw audio input from transport.
    InputAudioRaw(InputAudioRawFrame),
    /// Raw image input from transport.
    InputImageRaw(InputImageRawFrame),
    UserImageRaw(UserImageRawFrame),
    UserFileRaw(UserFileRawFrame),
    /// Raw text input from transport.
    InputTextRaw(InputTextRawFrame),
    /// VAD detected speech start.
    VADUserStartedSpeaking(VADUserStartedSpeakingFrame),
    /// VAD detected speech end.
    VADUserStoppedSpeaking(VADUserStoppedSpeakingFrame),
    /// Function calls starting execution.
    FunctionCallsStarted(FunctionCallsStartedFrame),
    /// Function call cancelled.
    FunctionCallCancel(FunctionCallCancelFrame),
    /// Transport message received.
    InputTransportMessage(InputTransportMessageFrame),
    RtviUiEvent(RtviUiEventFrame),
    RtviUiSnapshot(RtviUiSnapshotFrame),
    RtviUiCancelJobGroup(RtviUiCancelJobGroupFrame),
    RtviFlowNodeEntered(RtviFlowNodeEnteredFrame),
    /// Urgent transport message for immediate sending.
    OutputTransportMessageUrgent(OutputTransportMessageUrgentFrame),
    /// Request image from user.
    UserImageRequest(UserImageRequestFrame),
    /// Service metadata.
    ServiceMetadata(ServiceMetadataFrame),
    /// STT service metadata.
    STTMetadata(STTMetadataFrame),
    /// Speech control parameter changes.
    SpeechControlParams(SpeechControlParamsFrame),
    /// Graceful pipeline task closure request.
    EndTask(EndTaskFrame),
    /// Pipeline task cancellation request.
    CancelTask(CancelTaskFrame),
    /// Pipeline task stop (keep processors running).
    StopTask(StopTaskFrame),
    /// Task-level interruption.
    InterruptionTask(InterruptionTaskFrame),
    /// Text data.
    Text(TextFrame),
    /// LLM-generated text.
    LLMText(LLMTextFrame),
    /// Audio output for transport.
    OutputAudioRaw(OutputAudioRawFrame),
    /// TTS-generated audio.
    TTSAudioRaw(TTSAudioRawFrame),
    /// Image output for transport.
    OutputImageRaw(OutputImageRawFrame),
    /// Final STT transcription.
    Transcription(TranscriptionFrame),
    TranscriptionFinalized(TranscriptionFinalizedFrame),
    /// Interim (partial) STT transcription.
    InterimTranscription(InterimTranscriptionFrame),
    EagerTranscription(EagerTranscriptionFrame),
    /// Function call result (uninterruptible).
    FunctionCallResult(FunctionCallResultFrame),
    /// Text to be spoken by TTS.
    TTSSpeak(TTSSpeakFrame),
    /// Transport message for queued sending.
    OutputTransportMessage(OutputTransportMessageFrame),
    /// Messages to append to LLM context.
    LLMMessagesAppend(LLMMessagesAppendFrame),
    /// Messages to replace LLM context.
    LLMMessagesUpdate(LLMMessagesUpdateFrame),
    /// Transform conversation messages once.
    LLMMessagesTransform(LLMMessagesTransformFrame),
    /// Tools for LLM function calling.
    LLMSetTools(LLMSetToolsFrame),
    LLMSetToolChoice(LLMSetToolChoiceFrame),
    /// Trigger LLM processing.
    LLMRun(LLMRunFrame),
    /// Configure LLM output.
    LLMConfigureOutput(LLMConfigureOutputFrame),
    /// Enable/disable LLM prompt caching.
    LLMEnablePromptCaching(LLMEnablePromptCachingFrame),
    /// DTMF keypress output.
    OutputDTMF(OutputDTMFFrame),
    /// Animated sprite frames.
    Sprite(SpriteFrame),
    /// Graceful pipeline shutdown (uninterruptible).
    End(EndFrame),
    /// An ordered flush probe.
    PipelineFlush(PipelineFlushFrame),
    VolumeGain(VolumeGainFrame),
    Volume(VolumeFrame),
    /// Stop pipeline, keep processors running (uninterruptible).
    Stop(StopFrame),
    /// Pipeline health heartbeat.
    Heartbeat(HeartbeatFrame),
    /// LLM response started.
    LLMFullResponseStart(LLMFullResponseStartFrame),
    /// LLM response ended.
    LLMFullResponseEnd(LLMFullResponseEndFrame),
    /// TTS response started.
    TTSStarted(TTSStartedFrame),
    /// TTS response ended.
    TTSStopped(TTSStoppedFrame),
    /// Update LLM settings (uninterruptible).
    LLMUpdateSettings(LLMUpdateSettingsFrame),
    /// Update TTS settings (uninterruptible).
    TTSUpdateSettings(TTSUpdateSettingsFrame),
    /// Update STT settings (uninterruptible).
    STTUpdateSettings(STTUpdateSettingsFrame),
    /// Update VAD parameters.
    VADParamsUpdate(VADParamsUpdateFrame),
    /// Base audio filter control.
    FilterControl(FilterControlFrame),
    /// Enable/disable audio filter.
    FilterEnable(FilterEnableFrame),
    /// Enable/disable audio mixer.
    MixerEnable(MixerEnableFrame),
    /// Output transport is ready.
    OutputTransportReady(OutputTransportReadyFrame),
    /// Explicitly request context compression.
    LLMSummarizeContext(LLMSummarizeContextFrame),
    /// Request context summarization.
    LLMContextSummaryRequest(LLMContextSummaryRequestFrame),
    /// Context summarization result (uninterruptible).
    LLMContextSummaryResult(LLMContextSummaryResultFrame),
    /// Function call in progress (uninterruptible).
    FunctionCallInProgress(FunctionCallInProgressFrame),
    InputDTMF(InputDTMFFrame),
    AggregatedText(AggregatedTextFrame),
    AggregatedTextProgress(AggregatedTextProgressFrame),
    AudioBufferStartRecording(AudioBufferStartRecordingFrame),
    AudioBufferStopRecording(AudioBufferStopRecordingFrame),
    BackgroundWorkStarted(BackgroundWorkStartedFrame),
    BackgroundWorkFinished(BackgroundWorkFinishedFrame),
    UserIdleTimeoutUpdate(UserIdleTimeoutUpdateFrame),
    UserWaitingTimeoutUpdate(UserWaitingTimeoutUpdateFrame),
    UserTurnCompletion(UserTurnCompletionFrame),
    UserWaiting(UserWaitingFrame),
    UserTurnIdle(UserTurnIdleFrame),
    WaitForUser(WaitForUserFrame),
    EvaluateUserTurn(EvaluateUserTurnFrame),
    EagerUserTurn(EagerUserTurnFrame),
    BotBackchannel(BotBackchannelFrame),
    UserBackchannel(UserBackchannelFrame),
    LLMMarker(LLMMarkerFrame),
    LLMMarkerResponse(LLMMarkerResponseFrame),
    FilterUpdateSettings(FilterUpdateSettingsFrame),
    ManuallySwitchService(ManuallySwitchServiceFrame),
    ServiceSwitched(ServiceSwitchedFrame),
    /// Test-only: insert delay between frames.
    Sleep(SleepFrame),
    /// Third-party extension frame.
    Extension(ExtensionFrame),
}

trait DuplicatePayload {
    fn duplicate(&self) -> Option<FrameEnum>;
}

impl<T: Clone + Into<FrameEnum>> DuplicatePayload for T {
    fn duplicate(&self) -> Option<FrameEnum> {
        Some(self.clone().into())
    }
}

impl DuplicatePayload for LLMMessagesTransformFrame {
    fn duplicate(&self) -> Option<FrameEnum> {
        None
    }
}

impl DuplicatePayload for PipelineFlushFrame {
    fn duplicate(&self) -> Option<FrameEnum> {
        None
    }
}

impl DuplicatePayload for ExtensionFrame {
    fn duplicate(&self) -> Option<FrameEnum> {
        None
    }
}

// The accessors used on nearly every frame are inherent so callers do not need
// the `Frame` trait in scope.
impl FrameEnum {
    /// Identity, timing and routing fields common to all frames.
    pub fn fields(&self) -> &FrameFields {
        Frame::fields(self)
    }

    /// Mutable access to the common fields.
    pub fn fields_mut(&mut self) -> &mut FrameFields {
        Frame::fields_mut(self)
    }

    /// Unique frame ID.
    pub fn id(&self) -> u64 {
        Frame::fields(self).id
    }

    /// Type name of the contained frame (e.g. `"TextFrame"`).
    pub fn name(&self) -> &'static str {
        Frame::name(self)
    }

    /// Processing category of the contained frame.
    pub fn kind(&self) -> FrameKind {
        Frame::kind(self)
    }

    /// Returns `true` if an interruption must not discard this frame.
    pub fn is_uninterruptible(&self) -> bool {
        Frame::is_uninterruptible(self)
    }

    /// Returns `true` if this is a system frame.
    pub fn is_system_frame(&self) -> bool {
        self.kind() == FrameKind::System
    }

    /// Returns `true` if this is a data frame.
    pub fn is_data_frame(&self) -> bool {
        self.kind() == FrameKind::Data
    }

    /// Returns `true` if this is a control frame.
    pub fn is_control_frame(&self) -> bool {
        self.kind() == FrameKind::Control
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_frame_enum_from_text() {
        let frame = FrameEnum::from(TextFrame::new("hello"));
        assert_eq!(frame.name(), "TextFrame");
        assert!(frame.is_data_frame());
        assert!(!frame.is_system_frame());
        assert!(!frame.is_control_frame());
        assert_eq!(frame.kind(), FrameKind::Data);
    }

    #[test]
    fn test_frame_enum_from_start() {
        let frame: FrameEnum = StartFrame::default().into();
        assert_eq!(frame.name(), "StartFrame");
        assert!(frame.is_system_frame());
        assert!(frame.is_uninterruptible());
    }

    #[test]
    fn test_frame_enum_from_end() {
        let frame: FrameEnum = EndFrame::new().into();
        assert_eq!(frame.name(), "EndFrame");
        assert!(frame.is_control_frame());
        assert!(frame.is_uninterruptible());
    }

    #[test]
    fn test_frame_enum_fields_access() {
        let mut frame = FrameEnum::from(TextFrame::new("test"));
        let id = frame.id();
        assert!(id > 0);
        frame.fields_mut().pts = Some(42);
        assert_eq!(frame.fields().pts, Some(42));
    }

    #[test]
    fn test_frame_enum_display() {
        let frame = FrameEnum::from(ErrorFrame::new("oops", false));
        let display = format!("{}", frame);
        assert!(display.contains("oops"));
    }

    #[test]
    fn test_frame_enum_extension() {
        let ext = ExtensionFrame::new(Box::new(42u32), "MyCustomFrame");
        let frame = FrameEnum::from(ext);
        assert_eq!(frame.name(), "MyCustomFrame");
        assert!(frame.is_control_frame()); // extension defaults to control
        if let FrameEnum::Extension(ref e) = frame {
            let val = e.data.downcast_ref::<u32>().unwrap();
            assert_eq!(*val, 42);
        } else {
            panic!("Expected Extension variant");
        }
    }

    #[test]
    fn test_frame_enum_kind_system() {
        let frames: Vec<FrameEnum> = vec![
            StartFrame::default().into(),
            CancelFrame::default().into(),
            InterruptionFrame::new().into(),
            BotStartedSpeakingFrame::new().into(),
        ];
        for f in &frames {
            assert_eq!(f.kind(), FrameKind::System, "Failed for {}", f.name());
        }
    }

    #[test]
    fn test_frame_enum_kind_data() {
        let frames: Vec<FrameEnum> = vec![
            TextFrame::new("hi").into(),
            LLMTextFrame::new("tok".into()).into(),
            LLMFullResponseStartFrame::new().into(),
            LLMFullResponseEndFrame::new().into(),
            TTSStartedFrame::new(None).into(),
            TTSStoppedFrame::new(None).into(),
            // LLM context frames are Data to preserve FIFO ordering.
            LLMRunFrame::new().into(),
        ];
        for f in &frames {
            assert_eq!(f.kind(), FrameKind::Data, "Failed for {}", f.name());
        }
    }

    #[test]
    fn test_frame_enum_kind_control() {
        let frames: Vec<FrameEnum> = vec![
            EndFrame::new().into(),
            StopFrame::new().into(),
            HeartbeatFrame::new(0).into(),
        ];
        for f in &frames {
            assert_eq!(f.kind(), FrameKind::Control, "Failed for {}", f.name());
        }
    }

    #[test]
    fn test_frame_enum_uninterruptible() {
        assert!(FrameEnum::from(StartFrame::default()).is_uninterruptible());
        assert!(FrameEnum::from(EndFrame::new()).is_uninterruptible());
        assert!(FrameEnum::from(StopFrame::new()).is_uninterruptible());
        assert!(FrameEnum::from(ErrorFrame::new("err", false)).is_uninterruptible());
        assert!(!FrameEnum::from(TextFrame::new("hi")).is_uninterruptible());
        assert!(!FrameEnum::from(HeartbeatFrame::new(0)).is_uninterruptible());
    }

    #[test]
    fn test_frame_enum_debug() {
        let frame = FrameEnum::from(TextFrame::new("debug test"));
        let debug = format!("{:?}", frame);
        assert!(debug.contains("TextFrame"));
    }

    #[test]
    fn struct_and_enum_agree_on_category() {
        // A frame answers the same whether it is held as a struct or a variant.
        let delimiter = LLMFullResponseStartFrame::new();
        let as_struct = (
            Frame::kind(&delimiter),
            Frame::is_uninterruptible(&delimiter),
        );
        let as_enum = FrameEnum::from(delimiter);
        assert_eq!(as_struct, (as_enum.kind(), as_enum.is_uninterruptible()));
        assert_eq!(as_enum.kind(), FrameKind::Data);

        let error = ErrorFrame::new("boom", false);
        assert!(Frame::is_uninterruptible(&error));
        assert!(FrameEnum::from(error).is_uninterruptible());
    }

    #[test]
    fn frame_type_identifies_variants_without_payload() {
        let text = FrameEnum::from(TextFrame::new("hi"));
        let end = FrameEnum::from(EndFrame::new());
        assert_eq!(text.frame_type(), FrameType::Text);
        assert_eq!(end.frame_type(), FrameType::End);
        assert_ne!(text.frame_type(), end.frame_type());
    }

    #[test]
    fn test_frame_enum_metadata_via_trait() {
        let mut frame_enum = FrameEnum::from(TextFrame::new("meta"));
        // Use Frame trait methods to set metadata
        Frame::metadata_mut(&mut frame_enum).insert("key".to_string(), serde_json::json!("value"));
        assert_eq!(Frame::metadata(&frame_enum).len(), 1);
    }

    #[test]
    fn test_frame_enum_transport_via_trait() {
        let mut frame_enum = FrameEnum::from(OutputAudioRawFrame::new(vec![0u8; 320], 16000, 1));
        // Use Frame trait methods
        Frame::set_transport_destination(&mut frame_enum, Some("speaker-1".to_string()));
        assert_eq!(Frame::transport_destination(&frame_enum), Some("speaker-1"));
        assert_eq!(Frame::transport_source(&frame_enum), None);
    }

    #[test]
    fn test_frame_enum_pts_via_trait() {
        let mut frame_enum = FrameEnum::from(TextFrame::new("pts"));
        assert!(Frame::pts(&frame_enum).is_none());
        Frame::set_pts(&mut frame_enum, Some(123456));
        assert_eq!(Frame::pts(&frame_enum), Some(123456));
    }

    #[test]
    fn test_from_impls_representative_sample() {
        // System frames
        let _: FrameEnum = CancelFrame::default().into();
        let _: FrameEnum = ErrorFrame::new("err", false).into();
        let _: FrameEnum = InterruptionFrame::new().into();
        let _: FrameEnum = MetricsFrame::new(vec![]).into();
        let _: FrameEnum = STTMuteFrame::new(true).into();

        // Data frames
        let _: FrameEnum =
            TranscriptionFrame::new("hi".to_string(), "u".to_string(), "t".to_string()).into();
        let _: FrameEnum = TTSSpeakFrame::new("say this".into()).into();
        let _: FrameEnum = OutputDTMFFrame::new(KeypadEntry::Star).into();
        let _: FrameEnum = LLMMessagesAppendFrame::new(vec![]).into();

        // Control frames
        let _: FrameEnum = HeartbeatFrame::new(0).into();
        let _: FrameEnum = TTSStartedFrame::new(None).into();
        let _: FrameEnum = FilterEnableFrame::new(true).into();

        // Uninterruptible via From
        let fe: FrameEnum = FunctionCallResultFrame::new(
            "fn".into(),
            "tc".into(),
            serde_json::json!({}),
            serde_json::json!("ok"),
        )
        .into();
        assert!(fe.is_uninterruptible());
    }

    #[test]
    fn test_extension_frame_downcast_wrong_type() {
        let ext = ExtensionFrame::new(Box::new(42u32), "MyFrame");
        let frame = FrameEnum::from(ext);
        if let FrameEnum::Extension(ref e) = frame {
            assert!(e.data.downcast_ref::<String>().is_none());
            assert_eq!(*e.data.downcast_ref::<u32>().unwrap(), 42);
        } else {
            panic!("Expected Extension variant");
        }
    }

    #[test]
    fn test_extension_frame_display() {
        let ext = ExtensionFrame::new(Box::new("hello"), "CustomFrame");
        let frame = FrameEnum::from(ext);
        assert_eq!(format!("{}", frame), "ExtensionFrame(CustomFrame)");
        assert_eq!(frame.kind(), FrameKind::Control);
    }

    #[test]
    fn test_extension_frame_constructor_and_builders() {
        // Default constructor: Control kind, interruptible
        let ext = ExtensionFrame::new(Box::new(99u64), "DefaultExt");
        assert_eq!(ext.type_name, "DefaultExt");
        assert_eq!(ext.kind, FrameKind::Control);
        assert!(!ext.uninterruptible);
        assert_eq!(*ext.data.downcast_ref::<u64>().unwrap(), 99);

        // Builder: set kind to Data
        let ext_data =
            ExtensionFrame::new(Box::new("payload"), "DataExt").with_kind(FrameKind::Data);
        let frame = FrameEnum::from(ext_data);
        assert!(frame.is_data_frame());
        assert!(!frame.is_uninterruptible());

        // Builder: set kind to System
        let ext_sys = ExtensionFrame::new(Box::new(true), "SysExt").with_kind(FrameKind::System);
        let frame = FrameEnum::from(ext_sys);
        assert!(frame.is_system_frame());

        // Builder: set uninterruptible
        let ext_unint = ExtensionFrame::new(Box::new(0u8), "UnintExt").with_uninterruptible(true);
        let frame = FrameEnum::from(ext_unint);
        assert!(frame.is_uninterruptible());
        assert!(frame.is_control_frame()); // kind still defaults to Control

        // Builder: chain both
        let ext_both = ExtensionFrame::new(Box::new(vec![1, 2, 3]), "BothExt")
            .with_kind(FrameKind::Data)
            .with_uninterruptible(true);
        let frame = FrameEnum::from(ext_both);
        assert!(frame.is_data_frame());
        assert!(frame.is_uninterruptible());
    }

    #[test]
    fn test_extension_frame_debug_includes_new_fields() {
        let ext = ExtensionFrame::new(Box::new(42u32), "DebugTest")
            .with_kind(FrameKind::Data)
            .with_uninterruptible(true);
        let debug = format!("{:?}", ext);
        assert!(debug.contains("DebugTest"));
        assert!(debug.contains("Data"));
        assert!(debug.contains("uninterruptible"));
    }

    #[test]
    fn test_frame_enum_broadcast_sibling_via_trait() {
        let mut frame = FrameEnum::from(TextFrame::new("test"));
        assert!(Frame::broadcast_sibling_id(&frame).is_none());
        Frame::set_broadcast_sibling_id(&mut frame, Some(99));
        assert_eq!(Frame::broadcast_sibling_id(&frame), Some(99));
    }
}
