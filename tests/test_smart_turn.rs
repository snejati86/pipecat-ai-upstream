// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! Integration tests for Smart Turn.

#![cfg(feature = "smart-turn")]

/// Compare both ONNX sessions in one process with the models distributed in
/// pipecat-ai==1.18.0. The reference values come from that release's Python
/// Whisper feature extractor and ONNX Runtime CPU inference.
#[test]
#[ignore = "set PIPECAT_118_AUDIO_DIR to the installed pipecat/audio directory"]
fn test_pipecat_118_model_predictions() {
    use pipecat::audio::{smart_turn::SmartTurn, vad::silero::SileroVAD};
    use std::path::PathBuf;

    let root =
        PathBuf::from(std::env::var_os("PIPECAT_118_AUDIO_DIR").expect("PIPECAT_118_AUDIO_DIR"));
    let mut vad = SileroVAD::from_path(&root.join("vad/data/silero_vad.onnx")).unwrap();
    let mut turn =
        SmartTurn::from_path(&root.join("turn/smart_turn/data/smart-turn-v3.2-cpu.onnx")).unwrap();

    let speech = vad.process(&[0.0; 512]).unwrap();
    assert!((speech - 0.001_669_794_3).abs() < 1e-5, "{speech}");
    let silence = turn.predict(&[0.0; 1600]).unwrap();
    assert!((silence - 0.987_036_7).abs() < 0.002, "{silence}");
    let audio: Vec<f32> = (0..4000).map(|i| (i % 523 - 261) as f32 / 300.0).collect();
    let probability = turn.predict(&audio).unwrap();
    assert!((probability - 0.982_991_4).abs() < 0.002, "{probability}");
}

// ---------------------------------------------------------------------------
// Mel spectrogram tests
// ---------------------------------------------------------------------------

#[test]
fn test_mel_spectrogram_dimensions_silence() {
    use pipecat::audio::mel::MelSpectrogram;

    let mut mel = MelSpectrogram::new();
    let silence = vec![0.0f32; 16000]; // 1 second at 16kHz
    let result = mel.compute(&silence);

    assert_eq!(result.dim().0, 80, "Should have 80 mel bins");
    assert!(result.dim().1 > 0, "Should have at least one frame");
}

#[test]
fn test_mel_spectrogram_padded_shape() {
    use pipecat::audio::mel::{MelSpectrogram, MAX_FRAMES};

    let mut mel = MelSpectrogram::new();
    let audio = vec![0.0f32; 16000 * 8]; // 8 seconds
    let result = mel.compute_padded(&audio);

    assert_eq!(result.dim(), (80, MAX_FRAMES));
}

#[test]
fn test_mel_spectrogram_short_audio_padded() {
    use pipecat::audio::mel::{MelSpectrogram, MAX_FRAMES};

    let mut mel = MelSpectrogram::new();
    let audio = vec![0.0f32; 1600]; // 100ms
    let result = mel.compute_padded(&audio);

    assert_eq!(result.dim(), (80, MAX_FRAMES));
}

#[test]
fn test_mel_spectrogram_sine_wave() {
    use pipecat::audio::mel::MelSpectrogram;

    let mut mel = MelSpectrogram::new();
    let audio: Vec<f32> = (0..16000)
        .map(|i| (2.0 * std::f32::consts::PI * 440.0 * i as f32 / 16000.0).sin())
        .collect();
    let result = mel.compute(&audio);

    assert_eq!(result.dim().0, 80);
    assert!(result.dim().1 > 0);
    let max_val = result.iter().copied().fold(f32::NEG_INFINITY, f32::max);
    assert!(
        max_val > -1.0,
        "Sine wave should produce non-trivial mel values"
    );
}

#[test]
fn test_mel_spectrogram_empty_input() {
    use pipecat::audio::mel::MelSpectrogram;

    let mut mel = MelSpectrogram::new();
    let result = mel.compute(&[]);
    assert_eq!(result.dim(), (80, 0));
}

// ---------------------------------------------------------------------------
// SmartTurnProcessor tests (no model needed — graceful fallback)
// ---------------------------------------------------------------------------

mod processor_tests {
    use pipecat::frames::frame_enum::FrameEnum;
    use pipecat::frames::{
        InputAudioRawFrame, StartFrame, UserStartedSpeakingFrame, UserStoppedSpeakingFrame,
    };
    use pipecat::processors::audio::smart_turn_processor::SmartTurnProcessor;
    use pipecat::processors::processor::{Processor, ProcessorContext};
    use pipecat::processors::FrameDirection;
    use tokio::sync::mpsc;
    use tokio_util::sync::CancellationToken;

    fn make_ctx() -> (
        ProcessorContext,
        mpsc::UnboundedReceiver<FrameEnum>,
        mpsc::UnboundedReceiver<FrameEnum>,
    ) {
        let (dtx, drx) = mpsc::unbounded_channel();
        let (utx, urx) = mpsc::unbounded_channel();
        let ctx = ProcessorContext::new(dtx, utx, CancellationToken::new(), 1);
        (ctx, drx, urx)
    }

    /// A processor whose model file does not exist.
    fn without_model() -> SmartTurnProcessor {
        SmartTurnProcessor::new().with_model_path("/nonexistent/smart_turn.onnx")
    }

    #[tokio::test]
    async fn test_smart_turn_passthrough_without_model() {
        let mut proc = without_model();
        let (ctx, mut drx, mut urx) = make_ctx();

        let start = FrameEnum::Start(StartFrame::new(16000, 16000, false, false));
        proc.process(start, FrameDirection::Downstream, &ctx).await;
        let received = drx.recv().await.unwrap();
        assert!(matches!(received, FrameEnum::Start(_)));

        // UserStoppedSpeaking should pass through since no model
        let stop = FrameEnum::UserStoppedSpeaking(UserStoppedSpeakingFrame::new());
        proc.process(stop, FrameDirection::Downstream, &ctx).await;
        let received = drx.recv().await.unwrap();
        assert!(matches!(received, FrameEnum::UserStoppedSpeaking(_)));

        // The missing model is reported upstream exactly once.
        assert!(matches!(urx.try_recv().unwrap(), FrameEnum::Error(error) if !error.fatal));
        assert!(urx.try_recv().is_err());
    }

    #[tokio::test]
    async fn test_smart_turn_passthrough_audio() {
        let mut proc = without_model();
        let (ctx, mut drx, _urx) = make_ctx();

        let start = FrameEnum::Start(StartFrame::new(16000, 16000, false, false));
        proc.process(start, FrameDirection::Downstream, &ctx).await;
        let _ = drx.recv().await;

        let audio = FrameEnum::InputAudioRaw(InputAudioRawFrame::new(vec![0u8; 640], 16000, 1));
        proc.process(audio, FrameDirection::Downstream, &ctx).await;

        let received = drx.recv().await.unwrap();
        assert!(matches!(received, FrameEnum::InputAudioRaw(_)));
    }

    #[tokio::test]
    async fn test_smart_turn_passthrough_user_started_speaking() {
        let mut proc = without_model();
        let (ctx, mut drx, _urx) = make_ctx();

        let frame = FrameEnum::UserStartedSpeaking(UserStartedSpeakingFrame::new());
        proc.process(frame, FrameDirection::Downstream, &ctx).await;

        let received = drx.recv().await.unwrap();
        assert!(matches!(received, FrameEnum::UserStartedSpeaking(_)));
    }
}
