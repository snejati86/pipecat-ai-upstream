// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! Smart Turn v3 ONNX inference.
//!
//! Determines when a user has finished their conversational turn by analyzing
//! audio via a neural network. Prevents premature bot responses during natural pauses.

use std::path::{Path, PathBuf};

use ndarray::Array2;
use ort::session::Session;
use ort::value::Tensor;

use crate::audio::mel::MelSpectrogram;

/// Default model filename.
pub const SMART_TURN_FILENAME: &str = "smart_turn_v3.onnx";

#[derive(Debug, thiserror::Error)]
pub enum SmartTurnError {
    #[error("ONNX Runtime error: {0}")]
    Ort(#[from] ort::Error),
    #[error("Model file not found: {0}")]
    ModelNotFound(PathBuf),
    #[error("Model loading task failed: {0}")]
    LoadTask(#[from] tokio::task::JoinError),
    #[error("Feature shape error: {0}")]
    Shape(#[from] ndarray::ShapeError),
    #[error("Model has no outputs")]
    MissingOutput,
    #[error("Model returned an invalid probability: {0}")]
    InvalidProbability(f32),
}

/// Smart Turn v3 neural turn completion detector.
pub struct SmartTurn {
    session: Session,
    mel: MelSpectrogram,
}

impl SmartTurn {
    /// Load a model on the blocking thread pool: the file at `model_path`,
    /// or the one in the default cache directory when `None`.
    pub async fn load(model_path: Option<PathBuf>) -> Result<Self, SmartTurnError> {
        tokio::task::spawn_blocking(move || match model_path {
            Some(path) => Self::from_path(&path),
            None => Self::from_cache(),
        })
        .await?
    }

    /// Create a Smart Turn instance from a model file path.
    ///
    /// Expects a Smart Turn v3 model with a probability output, such as
    /// `smart-turn-v3.2-cpu.onnx` shipped with Python Pipecat 1.18. This
    /// reads and optimizes the model on the calling thread; async callers
    /// should use [`load`](Self::load).
    pub fn from_path(model_path: &Path) -> Result<Self, SmartTurnError> {
        if !model_path.exists() {
            return Err(SmartTurnError::ModelNotFound(model_path.to_path_buf()));
        }

        let session = crate::audio::models::load_onnx_session(model_path)?;

        Ok(Self {
            session,
            mel: MelSpectrogram::new(),
        })
    }

    /// Try to create from the default cache directory.
    /// Looks for the model at `~/.cache/pipecat/models/smart_turn_v3.onnx`.
    pub fn from_cache() -> Result<Self, SmartTurnError> {
        let home = std::env::var("HOME").unwrap_or_else(|_| ".".to_string());
        let path = PathBuf::from(home)
            .join(".cache")
            .join("pipecat")
            .join("models")
            .join(SMART_TURN_FILENAME);
        Self::from_path(&path)
    }

    /// Run turn completion inference on audio samples.
    ///
    /// # Arguments
    /// * `audio` - f32 audio samples at 16kHz, up to 8 seconds (128,000 samples).
    ///
    /// # Returns
    /// Turn completion probability [0.0, 1.0]. Values > 0.5 indicate the turn is likely complete.
    pub fn predict(&mut self, audio: &[f32]) -> Result<f32, SmartTurnError> {
        // Compute mel spectrogram [80, 800]
        let mel: Array2<f32> = self.mel.compute_padded(audio);
        let (n_mels, n_frames) = mel.dim();

        // Reshape to [1, 80, 800] for model input
        let input = mel.into_shape_with_order((1, n_mels, n_frames))?;
        let input_value = Tensor::from_array(input)?;

        // Run inference
        let outputs = self
            .session
            .run(ort::inputs!["input_features" => input_value])?;

        // The Smart Turn v3 graph already applies the sigmoid.
        let output = outputs
            .values()
            .next()
            .ok_or(SmartTurnError::MissingOutput)?;
        let probability = output.try_extract_scalar::<f32>()?;
        if !(0.0..=1.0).contains(&probability) {
            return Err(SmartTurnError::InvalidProbability(probability));
        }
        Ok(probability)
    }
}
