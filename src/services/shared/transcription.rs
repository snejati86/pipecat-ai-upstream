// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! Ordered async transforms applied by an STT service before publishing text.
//! Clone the registry to add or remove transforms while the service is running.
//!
//! ```
//! use pipecat::services::deepgram::DeepgramSTTService;
//! use pipecat::services::shared::transcription::TranscriptionType;
//!
//! let stt = DeepgramSTTService::new("provider-key");
//! let transforms = stt.transcription_transforms();
//! let id = transforms.add(Some(TranscriptionType::Final), |text, _| async move {
//!     text.trim().to_owned()
//! });
//! assert!(transforms.remove(id));
//! ```

use std::future::Future;
use std::sync::{Arc, RwLock};

use futures_util::future::BoxFuture;

use crate::frames::FrameEnum;
use crate::utils::base_object::obj_id;

/// The kind of transcript supplied to each transform. Final describes the STT
/// result, regardless of whether the provider has finalized the whole turn.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TranscriptionType {
    Final,
    Interim,
}

impl TranscriptionType {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Final => "transcription",
            Self::Interim => "interim_transcription",
        }
    }
}

/// Opaque handle returned when registering a transform.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TransformId(u64);

type Transform = dyn Fn(String, TranscriptionType) -> BoxFuture<'static, String> + Send + Sync;

#[derive(Clone)]
struct Registration {
    id: TransformId,
    kind: Option<TranscriptionType>,
    transform: Arc<Transform>,
}

#[derive(Clone, Default)]
pub struct TranscriptionTransforms {
    entries: Arc<RwLock<Vec<Registration>>>,
}

impl TranscriptionTransforms {
    /// Register a transform for one type, or None for both. Each invocation
    /// sees the previous transform's output. A running frame uses one snapshot.
    pub fn add<F, Fut>(&self, kind: Option<TranscriptionType>, transform: F) -> TransformId
    where
        F: Fn(String, TranscriptionType) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = String> + Send + 'static,
    {
        let id = TransformId(obj_id());
        self.entries.write().unwrap().push(Registration {
            id,
            kind,
            transform: Arc::new(move |text, ty| Box::pin(transform(text, ty))),
        });
        id
    }

    pub fn remove(&self, id: TransformId) -> bool {
        let mut entries = self.entries.write().unwrap();
        let size = entries.len();
        entries.retain(|entry| entry.id != id);
        entries.len() != size
    }

    /// Rewrite a transcript in place. An unchanged result keeps the provider
    /// payload; a changed result loses it so the original text cannot leak
    /// through word alternatives, confidence data or raw JSON.
    pub async fn apply(&self, frame: &mut FrameEnum) {
        let (kind, text, result) = match frame {
            FrameEnum::Transcription(t) => (TranscriptionType::Final, &mut t.text, &mut t.result),
            FrameEnum::EagerTranscription(t) => {
                (TranscriptionType::Final, &mut t.text, &mut t.result)
            }
            FrameEnum::InterimTranscription(t) => {
                (TranscriptionType::Interim, &mut t.text, &mut t.result)
            }
            _ => return,
        };
        let transforms: Vec<_> = self
            .entries
            .read()
            .unwrap()
            .iter()
            .filter(|e| e.kind.is_none_or(|k| k == kind))
            .map(|e| e.transform.clone())
            .collect();
        if transforms.is_empty() {
            return;
        }
        let mut rewritten = text.clone();
        for transform in transforms {
            rewritten = transform(rewritten, kind).await;
        }
        if rewritten != *text {
            *text = rewritten;
            *result = None;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::frames::{InterimTranscriptionFrame, TranscriptionFrame};
    use serde_json::json;

    #[tokio::test]
    async fn matching_order_removal_and_unchanged_payload() {
        let registry = TranscriptionTransforms::default();
        registry.add(None, |s, _| async move { format!("{s}!") });
        let second = registry.add(Some(TranscriptionType::Final), |s, kind| async move {
            assert_eq!(kind, TranscriptionType::Final);
            tokio::task::yield_now().await;
            s.strip_suffix('!').unwrap().to_string()
        });
        let mut final_result = TranscriptionFrame::new("hello", "u", "time");
        final_result.result = Some(json!({"original":"hello"}));
        let mut final_frame = final_result.into();
        registry.apply(&mut final_frame).await;
        assert!(
            matches!(&final_frame,FrameEnum::Transcription(f) if f.text == "hello" && f.result.is_some())
        );
        let mut eager_frame =
            crate::frames::EagerTranscriptionFrame::new("so far", "u", "time").into();
        registry.apply(&mut eager_frame).await;
        assert!(matches!(eager_frame,FrameEnum::EagerTranscription(t) if t.text=="so far"));
        assert!(registry.clone().remove(second));
        assert!(!registry.remove(second));
        registry.apply(&mut final_frame).await;
        assert!(
            matches!(&final_frame,FrameEnum::Transcription(f) if f.text == "hello!" && f.result.is_none())
        );
        let mut interim = InterimTranscriptionFrame::new("he", "u", "time").into();
        registry.apply(&mut interim).await;
        assert!(matches!(&interim,FrameEnum::InterimTranscription(f) if f.text == "he!"));
    }
}
