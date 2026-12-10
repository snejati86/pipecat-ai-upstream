// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! Silero VAD v5 neural-network inference.
//!
//! Wraps the Silero VAD v5 ONNX model for single-call speech probability inference.
//! Input: 512 f32 samples at 16kHz. Output: speech probability [0.0, 1.0].

use std::path::{Path, PathBuf};

use ort::session::{Session, SessionOutputs};
use ort::value::{DynValue, TensorRef};

use crate::audio::vad::state_machine::AnalysisWindow;

/// Number of audio samples per inference call (32ms at 16kHz).
pub const SILERO_CHUNK_SAMPLES: usize = 512;

/// Context samples prepended to each chunk.
const CONTEXT_SAMPLES: usize = 64;

/// Total input size: chunk + context.
const INPUT_SIZE: usize = SILERO_CHUNK_SAMPLES + CONTEXT_SAMPLES; // 576

/// Shape of the LSTM state carried between inference calls.
const STATE_SHAPE: [usize; 3] = [2, 1, 128];

/// Number of values in the LSTM state.
const STATE_LEN: usize = STATE_SHAPE[0] * STATE_SHAPE[1] * STATE_SHAPE[2];

/// Sample rate for Silero VAD.
pub const SILERO_SAMPLE_RATE: u32 = 16000;

/// The audio behind each probability [`SileroVAD::process`] returns.
pub const SILERO_WINDOW: AnalysisWindow =
    AnalysisWindow::new(SILERO_SAMPLE_RATE, SILERO_CHUNK_SAMPLES as u32)
        .expect("the Silero window is not empty");

/// Errors that can occur while loading or running Silero VAD.
#[derive(Debug, thiserror::Error)]
pub enum SileroError {
    #[error("ONNX Runtime error: {0}")]
    Ort(#[from] ort::Error),
    #[error("Model loading error: {0}")]
    Model(#[from] crate::audio::models::ModelError),
    #[error("Model loading task failed: {0}")]
    LoadTask(#[from] tokio::task::JoinError),
    #[error("Expected {SILERO_CHUNK_SAMPLES} samples, got {0}")]
    ChunkLength(usize),
    #[error("Model has no output named `{0}`")]
    MissingOutput(&'static str),
    #[error("Model returned an empty probability tensor")]
    EmptyProbability,
    #[error("Model returned {0} state values, expected {STATE_LEN}")]
    StateLength(usize),
}

/// Silero VAD v5 inference wrapper.
///
/// Maintains LSTM hidden state and a sliding context window across calls.
/// Each call to [`process`](SileroVAD::process) accepts exactly
/// [`SILERO_CHUNK_SAMPLES`] (512) f32 samples at 16 kHz and returns the
/// speech probability in the range `[0.0, 1.0]`.
pub struct SileroVAD {
    session: Session,
    /// Model input: the last 64 samples of the previous chunk, then the
    /// current chunk.
    input: [f32; INPUT_SIZE],
    /// LSTM state carried between inference calls, in [`STATE_SHAPE`].
    state: [f32; STATE_LEN],
    /// Sample rate passed to the model (always 16000).
    sample_rate: [i64; 1],
}

impl SileroVAD {
    /// Create a new SileroVAD instance, downloading the model if needed.
    ///
    /// The model is fetched via
    /// [`silero_vad_model`](crate::audio::models::silero_vad_model), which
    /// caches it under `~/.cache/pipecat/models/`.
    pub async fn new() -> Result<Self, SileroError> {
        let model_path = crate::audio::models::silero_vad_model().await?;
        Self::load(model_path).await
    }

    /// Create from a local ONNX model, loading it on the blocking thread
    /// pool.
    pub async fn load(model_path: impl Into<PathBuf>) -> Result<Self, SileroError> {
        let model_path = model_path.into();
        tokio::task::spawn_blocking(move || Self::from_path(&model_path)).await?
    }

    /// Create from a local ONNX model path. This reads and optimizes the
    /// model on the calling thread; async callers should use
    /// [`load`](Self::load).
    pub fn from_path(model_path: &Path) -> Result<Self, SileroError> {
        let session = crate::audio::models::load_onnx_session(model_path)?;

        Ok(Self {
            session,
            input: [0.0; INPUT_SIZE],
            state: [0.0; STATE_LEN],
            sample_rate: [i64::from(SILERO_SAMPLE_RATE)],
        })
    }

    /// Reset internal LSTM state and context window.
    ///
    /// Call this between separate audio streams or after a long silence to
    /// avoid stale hidden-state influencing new predictions.
    pub fn reset(&mut self) {
        self.input.fill(0.0);
        self.state.fill(0.0);
    }

    /// Run inference on a chunk of audio.
    ///
    /// # Arguments
    /// * `audio_chunk` — Exactly [`SILERO_CHUNK_SAMPLES`] (512) f32 samples at
    ///   16 kHz, normalized to `[-1.0, 1.0]`.
    ///
    /// # Returns
    /// Speech probability between 0.0 and 1.0.
    ///
    /// # Errors
    /// Returns [`SileroError::ChunkLength`] if the chunk length is not 512,
    /// [`SileroError::Ort`] on ONNX Runtime failures, and the remaining
    /// variants when the model does not have Silero's outputs. A failed call
    /// leaves the LSTM state and context as they were.
    pub fn process(&mut self, audio_chunk: &[f32]) -> Result<f32, SileroError> {
        if audio_chunk.len() != SILERO_CHUNK_SAMPLES {
            return Err(SileroError::ChunkLength(audio_chunk.len()));
        }
        self.input[CONTEXT_SAMPLES..].copy_from_slice(audio_chunk);

        let outputs = self.session.run(ort::inputs![
            "input" => TensorRef::from_array_view(([1, INPUT_SIZE], &self.input[..]))?,
            "state" => TensorRef::from_array_view((STATE_SHAPE, &self.state[..]))?,
            "sr" => TensorRef::from_array_view(([1usize], &self.sample_rate[..]))?,
        ])?;

        let (_, probability) = output(&outputs, "output")?.try_extract_tensor::<f32>()?;
        let probability = *probability.first().ok_or(SileroError::EmptyProbability)?;
        let (_, state) = output(&outputs, "stateN")?.try_extract_tensor::<f32>()?;
        if state.len() != STATE_LEN {
            return Err(SileroError::StateLength(state.len()));
        }
        self.state.copy_from_slice(state);

        // The tail of this chunk is the context of the next one.
        self.input.copy_within(SILERO_CHUNK_SAMPLES.., 0);
        Ok(probability)
    }
}

fn output<'a>(
    outputs: &'a SessionOutputs<'_>,
    name: &'static str,
) -> Result<&'a DynValue, SileroError> {
    outputs.get(name).ok_or(SileroError::MissingOutput(name))
}
