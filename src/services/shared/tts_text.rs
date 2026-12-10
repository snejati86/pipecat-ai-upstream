// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! Ordered text transforms for a text-to-speech request.
//!
//! Register email expansion before phone and acronym handling so addresses
//! with uppercase names or numeric domains still match in full.
//!
//! ```
//! use pipecat::services::shared::tts_text::{
//!     email_to_speech, expand_phone_numbers, normalize_acronyms, strip_markdown, TtsTextTransforms,
//! };
//!
//! let speech = TtsTextTransforms::default();
//! speech.add("*", strip_markdown(true));
//! speech.add("*", email_to_speech);
//! speech.add("*", expand_phone_numbers);
//! speech.add("*", normalize_acronyms);
//! ```

use std::borrow::Cow;
use std::future::Future;
use std::sync::{Arc, RwLock};

use futures_util::future::BoxFuture;

use crate::frames::ErrorFrame;
use crate::processors::ProcessorContext;
use crate::utils::{errors::ErrorCategory, id::obj_id};

mod alignment;
mod currency;
mod dates;
mod english;
mod formatter;
mod markdown;
mod numbers;
mod percentages;
mod pronunciations;
mod replacements;
mod speech;
mod units;
pub(crate) use alignment::SpeechProgressMap;
pub use currency::expand_currency;
pub use dates::normalize_dates;
pub use formatter::{voice_formatter, VoiceFormatterOptions};
pub use markdown::strip_markdown;
pub use numbers::expand_numbers;
pub use percentages::expand_percentages;
pub use pronunciations::PronunciationProvider;
pub use replacements::replace_text;
pub use speech::{email_to_speech, expand_phone_numbers, normalize_acronyms};
pub use units::expand_units;

/// A registered TTS transform, removable without restarting its service.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TtsTextTransformId(u64);

/// Why a TTS text transform could not produce speech text.
#[derive(Debug, thiserror::Error)]
pub enum TextTransformError {
    /// A pattern failed to compile or exceeded its backtracking limit.
    #[error(transparent)]
    Pattern(#[from] fancy_regex::Error),
    /// A quantity in the text is not a readable number.
    #[error(transparent)]
    Number(#[from] std::num::ParseFloatError),
    /// A quantity is too large to read out.
    #[error("{0}")]
    OutOfRange(&'static str),
    /// A replacement template, unit or protected span is malformed.
    #[error("{0}")]
    Invalid(String),
    /// A pronunciation dictionary was added to a registry without a provider.
    #[error("an IPA dictionary needs a provider-specific registry")]
    NoPronunciationProvider,
    /// An application transform failed.
    #[error(transparent)]
    Custom(Box<dyn std::error::Error + Send + Sync>),
}

impl TextTransformError {
    fn invalid(detail: impl Into<String>) -> Self {
        Self::Invalid(detail.into())
    }

    /// Wrap the failure of an application transform.
    pub fn custom(error: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> Self {
        Self::Custom(error.into())
    }
}

type Transform =
    dyn Fn(String, String) -> BoxFuture<'static, Result<String, TextTransformError>> + Send + Sync;

struct Registration {
    id: TtsTextTransformId,
    text_type: String,
    transform: Arc<Transform>,
    pronunciation: bool,
}

/// A shareable ordered registry. An in-flight request uses a single snapshot.
#[derive(Clone, Default)]
pub struct TtsTextTransforms {
    entries: Arc<RwLock<Vec<Registration>>>,
    provider: Option<pronunciations::Provider>,
}

impl TtsTextTransforms {
    /// Register a transform for a text type, or `"*"` for all types. Each
    /// transform receives the preceding transform's output and the text type.
    pub fn add<F, Fut>(&self, text_type: impl Into<String>, transform: F) -> TtsTextTransformId
    where
        F: Fn(String, String) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<String, TextTransformError>> + Send + 'static,
    {
        self.register(
            text_type.into(),
            Arc::new(move |text, kind| Box::pin(transform(text, kind))),
            false,
        )
    }

    fn register(
        &self,
        text_type: String,
        transform: Arc<Transform>,
        pronunciation: bool,
    ) -> TtsTextTransformId {
        let id = TtsTextTransformId(obj_id());
        self.entries.write().unwrap().push(Registration {
            id,
            text_type,
            transform,
            pronunciation,
        });
        id
    }

    pub fn remove(&self, id: TtsTextTransformId) -> bool {
        let mut entries = self.entries.write().unwrap();
        let size = entries.len();
        entries.retain(|entry| entry.id != id);
        entries.len() != size
    }

    /// Prepare provider input while keeping the source text available to the
    /// caller. Whitespace-only transform output suppresses synthesis.
    pub async fn prepare<'a>(
        &self,
        source: &'a str,
        text_type: &str,
    ) -> Result<Option<Cow<'a, str>>, ErrorFrame> {
        let transforms = self.snapshot(text_type);
        if transforms.is_empty() {
            return Ok(Some(Cow::Borrowed(source)));
        }
        let speech = apply(&transforms, source.to_owned(), text_type)
            .await
            .map_err(|detail| {
                ErrorFrame::new(format!("TTS text transform failed: {detail}"), false)
                    .with_category(ErrorCategory::Application)
            })?;
        Ok((!speech.trim().is_empty()).then_some(Cow::Owned(speech)))
    }

    fn snapshot(&self, text_type: &str) -> Vec<Arc<Transform>> {
        let pronunciations = self.supports_pronunciations();
        self.entries
            .read()
            .unwrap()
            .iter()
            .filter(|entry| {
                (!entry.pronunciation || pronunciations)
                    && (entry.text_type == "*" || entry.text_type == text_type)
            })
            .map(|entry| entry.transform.clone())
            .collect()
    }

    pub(crate) async fn prepare_pipeline<'a>(
        &self,
        source: &'a str,
        text_type: &str,
        ctx: &ProcessorContext,
    ) -> Option<Cow<'a, str>> {
        let result = tokio::select! {
            biased;
            _ = ctx.cancel_token().cancelled() => return None,
            _ = ctx.interruption_token().cancelled() => return None,
            result = self.prepare(source, text_type) => result,
        };
        match result {
            Ok(text) => text,
            Err(error) => {
                ctx.send_upstream(error.into());
                None
            }
        }
    }
}

async fn apply(
    transforms: &[Arc<Transform>],
    mut text: String,
    text_type: &str,
) -> Result<String, TextTransformError> {
    for transform in transforms {
        text = transform(text, text_type.to_owned()).await?;
    }
    Ok(text)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn built_in_voice_formats_match_pipecat_118() {
        let mut cases: Vec<(String, String, String)> = serde_json::from_str(include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/pipecat_118_speech_text.json"
        )))
        .unwrap();
        cases.extend(
            serde_json::from_str::<Vec<(String, String, String)>>(include_str!(
                "../../../tests/fixtures/pipecat_118_currency_dates.json"
            ))
            .unwrap(),
        );
        for (kind, source, expected) in cases {
            let text_type = "sentence".to_owned();
            let spoken = match kind.as_str() {
                "markdown-urls" | "markdown-keep" => {
                    strip_markdown(kind == "markdown-urls")(source.clone(), text_type).await
                }
                "email" => email_to_speech(source.clone(), text_type).await,
                "acronym" => normalize_acronyms(source.clone(), text_type).await,
                "phone" => expand_phone_numbers(source.clone(), text_type).await,
                "dates" => normalize_dates(source.clone(), text_type).await,
                "currency" => expand_currency(source.clone(), text_type).await,
                _ => panic!("unknown fixture transform {kind}"),
            }
            .unwrap();
            assert_eq!(spoken, expected, "{kind} on {source:?}");
        }
    }

    #[tokio::test]
    async fn registered_voice_transforms_keep_speech_progress_on_the_source_text() {
        let transforms = TtsTextTransforms::default();
        transforms.add("*", strip_markdown(true));
        transforms.add("*", email_to_speech);
        transforms.add("*", expand_phone_numbers);
        transforms.add("*", normalize_acronyms);
        transforms.add("*", expand_percentages(false));
        let source = "Read [FAQ](https://example.org) then call 800-555-1234 or email me@example.org for 5%.";
        let speech = transforms
            .prepare(source, "sentence")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(speech, "Read F A Q then call 8 0 0 5 5 5 1 2 3 4 or email me at example dot org for five percent.");
        let map = SpeechProgressMap::new(source, &speech);
        assert_eq!(map.source_offset("Read F A".len()), "Read".len());
        assert_eq!(
            map.source_offset("Read F A Q".len()),
            "Read [FAQ](https://example.org)".len()
        );
        assert_eq!(map.source_offset(speech.len()), source.len());
    }

    #[tokio::test]
    async fn protected_markdown_keeps_private_use_characters_and_escapes() {
        let text = "glyph \u{e000} \u{e001}9\u{e002}, `__a__`, 2**3, \\*ok\\*";
        let spoken = strip_markdown(true)(text.into(), "*".into()).await.unwrap();
        assert_eq!(
            spoken,
            "glyph \u{e000} \u{e001}9\u{e002}, __a__, 2**3, *ok*"
        );
    }

    #[tokio::test]
    async fn applies_matching_transforms_in_order_and_classifies_errors() {
        let transforms = TtsTextTransforms::default();
        let source = "42";
        assert!(matches!(
            transforms.prepare(source, "sentence").await.unwrap(),
            Some(Cow::Borrowed("42"))
        ));
        transforms.add("*", |text, _| async move { Ok(format!("Value: {text}")) });
        let sentence = transforms.add("sentence", |text, kind| async move {
            assert_eq!(kind, "sentence");
            tokio::task::yield_now().await;
            Ok(text.replace("42", "forty-two"))
        });
        transforms.add("backchannel", |_, _| async { Ok("  \n".into()) });
        assert_eq!(
            transforms
                .prepare(source, "sentence")
                .await
                .unwrap()
                .as_deref(),
            Some("Value: forty-two")
        );
        assert!(transforms
            .prepare(source, "backchannel")
            .await
            .unwrap()
            .is_none());
        assert!(transforms.clone().remove(sentence));
        assert_eq!(
            transforms
                .prepare(source, "sentence")
                .await
                .unwrap()
                .as_deref(),
            Some("Value: 42")
        );
        transforms.add("sentence", |_, _| async {
            Err(TextTransformError::custom("unavailable"))
        });
        let error = transforms.prepare(source, "sentence").await.unwrap_err();
        assert_eq!(error.category, ErrorCategory::Application);
        assert!(!error.fatal);
    }
}
