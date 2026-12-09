// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! ONNX model download and cache manager.
//!
//! Downloads models on first use to `~/.cache/pipecat/models/` and verifies SHA256 hashes.

use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// Load an audio model using the single environment shared by all ONNX sessions.
pub(crate) fn load_onnx_session(
    model_path: &std::path::Path,
) -> ort::Result<ort::session::Session> {
    use ort::environment::Environment;
    use std::sync::Mutex;

    static ENVIRONMENT: Mutex<Option<Environment>> = Mutex::new(None);
    let environment = {
        let mut shared = ENVIRONMENT.lock().unwrap_or_else(|err| err.into_inner());
        match shared.as_ref() {
            Some(environment) => environment.clone(),
            None => shared.insert(ort::init().build()?).clone(),
        }
    };
    ort::session::Session::builder(&environment)?
        .with_intra_threads(1)?
        .commit_from_file(model_path)
}

/// Errors that can occur during model download and cache management.
#[derive(Debug, thiserror::Error)]
pub enum ModelError {
    #[error("HTTP request failed: {0}")]
    Http(#[from] reqwest::Error),
    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),
    #[error("SHA256 mismatch: expected {expected}, got {actual}")]
    HashMismatch { expected: String, actual: String },
    #[error("Home directory not found")]
    NoHomeDir,
}

/// Silero VAD model distributed with Pipecat 1.18.0.
pub const SILERO_VAD_URL: &str =
    "https://raw.githubusercontent.com/pipecat-ai/pipecat/v1.18.0/src/pipecat/audio/vad/data/silero_vad.onnx";

/// SHA256 of the model in the official pipecat-ai 1.18.0 wheel.
pub const SILERO_VAD_SHA256: &str =
    "1a153a22f4509e292a94e67d6f9b85e8deb25b4988682b7e174c65279d8788e3";

/// Local filename for the cached Silero VAD model.
pub const SILERO_VAD_FILENAME: &str = "silero_vad_v5.onnx";

/// Manages downloading and caching of ONNX models.
///
/// Models are stored in `~/.cache/pipecat/models/` and reused across runs.
pub struct ModelManager;

impl ModelManager {
    /// Get a model from cache or download it.
    ///
    /// Returns the path to the local model stored under `filename` in the cache directory.
    ///
    /// When `expected_sha256` is provided and non-empty, the cached or downloaded file
    /// is verified against the expected hash. A mismatch on a cached file triggers a
    /// re-download. A mismatch after downloading returns an error.
    pub async fn get_model(
        filename: &str,
        url: &str,
        expected_sha256: Option<&str>,
    ) -> Result<PathBuf, ModelError> {
        let path = Self::cache_dir()?.join(filename);
        Self::ensure_model(&path, url, expected_sha256).await?;
        Ok(path)
    }

    async fn ensure_model(
        path: &Path,
        url: &str,
        expected_sha256: Option<&str>,
    ) -> Result<(), ModelError> {
        let digest = expected_sha256.filter(|hash| !hash.is_empty());
        if tokio::fs::try_exists(path).await? {
            match Self::verify(path, digest).await {
                Ok(()) => return Ok(()),
                Err(ModelError::HashMismatch { .. }) => {
                    tracing::warn!(
                        "Cached model {} failed verification, re-downloading",
                        path.display()
                    );
                }
                Err(err) => return Err(err),
            }
        }

        let mut response = reqwest::get(url).await?.error_for_status()?;
        // Stage each download in its own file on the destination filesystem.
        // A failure or cancellation drops the temporary file and leaves the cache intact.
        let (file, staged) =
            tempfile::NamedTempFile::new_in(path.parent().unwrap_or(Path::new(".")))?.into_parts();
        let mut file = tokio::fs::File::from_std(file);
        while let Some(chunk) = response.chunk().await? {
            file.write_all(&chunk).await?;
        }
        file.flush().await?;
        drop(file);

        Self::verify(&staged, digest).await?;
        staged.persist(path).map_err(|err| err.error)?;
        tracing::info!("Downloaded model to {}", path.display());
        Ok(())
    }

    /// Get the pinned Silero VAD model, verifying the cached or downloaded contents.
    pub async fn get_silero_vad() -> Result<PathBuf, ModelError> {
        Self::get_model(SILERO_VAD_FILENAME, SILERO_VAD_URL, Some(SILERO_VAD_SHA256)).await
    }

    /// Return the cache directory, creating it if necessary.
    fn cache_dir() -> Result<PathBuf, ModelError> {
        let home = Self::home_dir()?;
        let cache = home.join(".cache").join("pipecat").join("models");
        std::fs::create_dir_all(&cache)?;
        Ok(cache)
    }

    /// Resolve the user's home directory via the `HOME` environment variable.
    fn home_dir() -> Result<PathBuf, ModelError> {
        std::env::var("HOME")
            .map(PathBuf::from)
            .map_err(|_| ModelError::NoHomeDir)
    }

    async fn verify(path: &Path, digest: Option<&str>) -> Result<(), ModelError> {
        let Some(expected) = digest else {
            return Ok(());
        };

        let mut file = tokio::fs::File::open(path).await?;
        let mut hasher = Sha256::new();
        let mut buffer = vec![0; 64 * 1024];
        loop {
            let count = file.read(&mut buffer).await?;
            if count == 0 {
                break;
            }
            hasher.update(&buffer[..count]);
        }

        let actual = format!("{:x}", hasher.finalize());
        if !actual.eq_ignore_ascii_case(expected) {
            return Err(ModelError::HashMismatch {
                expected: expected.to_owned(),
                actual,
            });
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::TcpListener;

    // SHA-256("abc").
    const DIGEST: &str = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad";

    async fn model_server(body: &'static [u8]) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/model", listener.local_addr().unwrap());
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let mut request = [0; 1024];
                assert!(stream.read(&mut request).await.unwrap() > 0);
                let header = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                stream.write_all(header.as_bytes()).await.unwrap();
                stream.write_all(body).await.unwrap();
            }
        });
        url
    }

    #[tokio::test]
    async fn verified_cache_is_reused_and_corrupt_entries_are_repaired_concurrently() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("model");
        std::fs::write(&path, b"stale").unwrap();

        let url = model_server(b"abc").await;
        let (first, second) = tokio::join!(
            ModelManager::ensure_model(&path, &url, Some(DIGEST)),
            ModelManager::ensure_model(&path, &url, Some(DIGEST)),
        );
        first.unwrap();
        second.unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), b"abc");
        ModelManager::ensure_model(&path, "invalid-url", Some(DIGEST))
            .await
            .unwrap();
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);
    }

    #[tokio::test]
    async fn corrupt_download_is_never_published() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("model");
        let url = model_server(b"corrupt").await;
        assert!(matches!(
            ModelManager::ensure_model(&path, &url, Some(DIGEST)).await,
            Err(ModelError::HashMismatch { .. })
        ));
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);

        ModelManager::ensure_model(&path, &url, None).await.unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), b"corrupt");
        ModelManager::ensure_model(&path, "invalid-url", Some(""))
            .await
            .unwrap();
    }
}
