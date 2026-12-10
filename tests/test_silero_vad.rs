// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! Integration tests for Silero VAD.

#![cfg(feature = "silero-vad")]

use pipecat::audio::vad::silero::{SileroError, SileroVAD, SILERO_WINDOW};
use pipecat::audio::vad::state_machine::{AnalysisWindow, VADEvent, VADStateMachine};
use pipecat::audio::vad::{VADParams, VADState};

fn energy_vad(params: VADParams) -> VADStateMachine {
    VADStateMachine::new(params, AnalysisWindow::ten_ms(16000).unwrap())
}

// ---------------------------------------------------------------------------
// VAD State Machine integration tests
// ---------------------------------------------------------------------------

#[test]
fn test_state_machine_quiet_on_silence() {
    let params = VADParams {
        confidence: 0.5,
        start_secs: 0.2,
        stop_secs: 0.8,
        min_volume: 0.3,
    };
    let mut sm = energy_vad(params);

    // Feed silence PCM16 (zeros)
    let silence = vec![0u8; 3200]; // 100ms of silence at 16kHz mono PCM16
    let events = sm.process_audio(&silence);

    assert_eq!(sm.state(), VADState::Quiet);
    assert!(events.is_empty());
}

#[test]
fn test_state_machine_confidence_triggers_speech() {
    let params = VADParams {
        confidence: 0.3,
        start_secs: 0.01,
        stop_secs: 0.01,
        min_volume: 0.0,
    };
    let mut sm = energy_vad(params);

    let mut started = false;
    for _ in 0..50 {
        let event = sm.process_confidence(0.9);
        if event == Some(VADEvent::SpeechStarted) {
            started = true;
            break;
        }
    }
    assert!(
        started,
        "Expected SpeechStarted after high confidence values"
    );
    assert_eq!(sm.state(), VADState::Speaking);
}

#[test]
fn test_state_machine_speech_to_quiet() {
    let params = VADParams {
        confidence: 0.3,
        start_secs: 0.01,
        stop_secs: 0.01,
        min_volume: 0.0,
    };
    let mut sm = energy_vad(params);

    // Start speaking
    for _ in 0..50 {
        sm.process_confidence(0.9);
    }
    assert_eq!(sm.state(), VADState::Speaking);

    // Stop speaking
    let mut stopped = false;
    for _ in 0..100 {
        let event = sm.process_confidence(0.0);
        if event == Some(VADEvent::SpeechStopped) {
            stopped = true;
            break;
        }
    }
    assert!(
        stopped,
        "Expected SpeechStopped after low confidence values"
    );
    assert_eq!(sm.state(), VADState::Quiet);
}

#[test]
fn test_state_machine_reset() {
    let params = VADParams {
        confidence: 0.3,
        start_secs: 0.01,
        stop_secs: 0.01,
        min_volume: 0.0,
    };
    let mut sm = energy_vad(params);

    for _ in 0..50 {
        sm.process_confidence(0.9);
    }
    assert_eq!(sm.state(), VADState::Speaking);

    sm.reset();
    assert_eq!(sm.state(), VADState::Quiet);
}

#[test]
fn test_state_machine_low_confidence_stays_quiet() {
    let mut sm = energy_vad(VADParams::default());

    for _ in 0..100 {
        let event = sm.process_confidence(0.1);
        assert_eq!(event, None);
    }
    assert_eq!(sm.state(), VADState::Quiet);
}

#[test]
fn test_silero_window_timing_survives_params_update() {
    let mut sm = VADStateMachine::new(VADParams::default(), SILERO_WINDOW);
    sm.update_params(VADParams::default());

    // 0.2 s of speech is 6 windows of 32 ms; 0.8 s of silence is 25.
    let started = (1..100).find(|_| sm.process_confidence(0.9) == Some(VADEvent::SpeechStarted));
    let stopped = (1..100).find(|_| sm.process_confidence(0.0) == Some(VADEvent::SpeechStopped));
    assert_eq!((started, stopped), (Some(6), Some(25)));
}

// ---------------------------------------------------------------------------
// Silero model tests
// ---------------------------------------------------------------------------

/// Protobuf encoding of a hand-built ONNX model.
mod onnx {
    fn varint(mut value: u64, out: &mut Vec<u8>) {
        while value >= 0x80 {
            out.push(value as u8 | 0x80);
            value >>= 7;
        }
        out.push(value as u8);
    }

    fn int(field: u64, value: u64) -> Vec<u8> {
        let mut out = Vec::new();
        varint(field << 3, &mut out);
        varint(value, &mut out);
        out
    }

    fn bytes(field: u64, payload: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        varint(field << 3 | 2, &mut out);
        varint(payload.len() as u64, &mut out);
        out.extend_from_slice(payload);
        out
    }

    const FLOAT: u64 = 1;
    const INT64: u64 = 7;

    /// `ValueInfoProto` of a tensor.
    fn tensor(name: &str, element: u64, shape: &[u64]) -> Vec<u8> {
        let dims: Vec<u8> = shape
            .iter()
            .flat_map(|&dim| bytes(1, &int(1, dim)))
            .collect();
        let tensor_type = [int(1, element), bytes(2, &dims)].concat();
        [bytes(1, name.as_bytes()), bytes(2, &bytes(1, &tensor_type))].concat()
    }

    /// `NodeProto` copying `input` to `output`.
    fn identity(input: &str, output: &str) -> Vec<u8> {
        [
            bytes(1, input.as_bytes()),
            bytes(2, output.as_bytes()),
            bytes(4, b"Identity"),
        ]
        .concat()
    }

    /// A model with Silero's inputs that copies `input` to an output named
    /// `probability_output` and `state` to `stateN`.
    pub fn silero_shaped_model(probability_output: &str) -> Vec<u8> {
        let graph = [
            bytes(1, &identity("input", probability_output)),
            bytes(1, &identity("state", "stateN")),
            bytes(2, b"silero_shaped"),
            bytes(11, &tensor("input", FLOAT, &[1, 576])),
            bytes(11, &tensor("state", FLOAT, &[2, 1, 128])),
            bytes(11, &tensor("sr", INT64, &[1])),
            bytes(12, &tensor(probability_output, FLOAT, &[1, 576])),
            bytes(12, &tensor("stateN", FLOAT, &[2, 1, 128])),
        ]
        .concat();
        // ir_version 8, opset 17.
        [int(1, 8), bytes(7, &graph), bytes(8, &int(2, 17))].concat()
    }
}

fn load_model(bytes: &[u8]) -> SileroVAD {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("model.onnx");
    std::fs::write(&path, bytes).unwrap();
    SileroVAD::from_path(&path).unwrap()
}

#[test]
fn test_model_without_silero_outputs_is_an_error() {
    let mut vad = load_model(&onnx::silero_shaped_model("probability"));
    assert!(matches!(
        vad.process(&[0.5; 512]),
        Err(SileroError::MissingOutput("output"))
    ));
}

#[test]
fn test_context_is_the_tail_of_the_previous_chunk() {
    // This model returns its input, so the first value is the context.
    let mut vad = load_model(&onnx::silero_shaped_model("output"));
    assert_eq!(vad.process(&[0.5; 512]).unwrap(), 0.0);
    assert_eq!(vad.process(&[0.25; 512]).unwrap(), 0.5);
    vad.reset();
    assert_eq!(vad.process(&[0.25; 512]).unwrap(), 0.0);

    assert!(matches!(
        vad.process(&[0.0; 511]),
        Err(SileroError::ChunkLength(511))
    ));
}

/// The reference value comes from pipecat-ai==1.18.0's ONNX Runtime CPU
/// inference on the same model.
#[tokio::test]
#[ignore = "downloads the Silero VAD model on first use"]
async fn test_silero_matches_pipecat_118_on_silence() {
    let mut vad = SileroVAD::new().await.unwrap();
    let speech = vad.process(&[0.0; 512]).unwrap();
    assert!((speech - 0.001_669_794_3).abs() < 1e-5, "{speech}");

    // State and context carry over, and reset restores the first answer.
    let tone: Vec<f32> = (0..512).map(|i| (i as f32 * 0.2).sin() * 0.5).collect();
    for _ in 0..10 {
        let probability = vad.process(&tone).unwrap();
        assert!((0.0..=1.0).contains(&probability));
    }
    assert!((vad.process(&[0.0; 512]).unwrap() - speech).abs() > 1e-6);
    vad.reset();
    assert!((vad.process(&[0.0; 512]).unwrap() - speech).abs() < 1e-7);
}

// ---------------------------------------------------------------------------
// SileroVADProcessor tests
// ---------------------------------------------------------------------------

mod processor_tests {
    use pipecat::audio::vad::VADParams;
    use pipecat::frames::frame_enum::FrameEnum;
    use pipecat::frames::{InputAudioRawFrame, StartFrame};
    use pipecat::processors::audio::silero_vad::SileroVADProcessor;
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

    #[tokio::test]
    async fn test_silero_processor_passthrough_start_frame() {
        let mut proc = SileroVADProcessor::new(VADParams::default());
        let (ctx, mut drx, _urx) = make_ctx();

        let start = FrameEnum::Start(StartFrame::new(16000, 16000, false, false));
        proc.process(start, FrameDirection::Downstream, &ctx).await;

        let received = drx.recv().await.unwrap();
        assert!(matches!(received, FrameEnum::Start(_)));
    }

    #[tokio::test]
    async fn test_silero_processor_passthrough_audio() {
        let mut proc = SileroVADProcessor::new(VADParams::default());
        let (ctx, mut drx, _urx) = make_ctx();

        // Send start frame first to initialize
        let start = FrameEnum::Start(StartFrame::new(16000, 16000, false, false));
        proc.process(start, FrameDirection::Downstream, &ctx).await;
        let _ = drx.recv().await; // consume start

        // Send audio frame — silence (20ms at 16kHz PCM16 mono)
        let audio = FrameEnum::InputAudioRaw(InputAudioRawFrame::new(vec![0u8; 640], 16000, 1));
        proc.process(audio, FrameDirection::Downstream, &ctx).await;

        // Audio should always pass through
        let received = drx.recv().await.unwrap();
        assert!(matches!(received, FrameEnum::InputAudioRaw(_)));
    }

    /// An unloadable model is reported once, upstream, and never blocks audio.
    #[tokio::test]
    async fn test_silero_processor_reports_model_load_failure_once() {
        let mut proc = SileroVADProcessor::new(VADParams::default())
            .with_model_path("/nonexistent/silero_vad.onnx");
        let (ctx, mut drx, mut urx) = make_ctx();
        proc.setup().await;

        proc.process(
            FrameEnum::Start(StartFrame::new(16000, 16000, false, false)),
            FrameDirection::Downstream,
            &ctx,
        )
        .await;
        for sample_rate in [16000, 0, 8000] {
            let audio = InputAudioRawFrame::new(vec![0u8; 640], sample_rate, 1);
            proc.process(audio.into(), FrameDirection::Downstream, &ctx)
                .await;
        }

        assert!(matches!(drx.try_recv().unwrap(), FrameEnum::Start(_)));
        for _ in 0..3 {
            assert!(matches!(
                drx.try_recv().unwrap(),
                FrameEnum::InputAudioRaw(_)
            ));
        }
        assert!(matches!(urx.try_recv().unwrap(), FrameEnum::Error(error) if !error.fatal));
        assert!(urx.try_recv().is_err());
    }
}
