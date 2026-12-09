// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use std::collections::HashMap;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};

use fancy_regex::Regex;

mod phonemes;
use phonemes::format_ipa;

/// Provider markup used by an IPA pronunciation registry.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PronunciationProvider {
    Cartesia,
    ElevenLabs,
    Plivo,
}

#[derive(Clone)]
pub(super) struct Provider {
    kind: PronunciationProvider,
    enabled: Arc<AtomicBool>,
}

impl Provider {
    pub(super) fn new(kind: PronunciationProvider, enabled: bool) -> Self {
        Self {
            kind,
            enabled: Arc::new(AtomicBool::new(enabled)),
        }
    }

    pub(super) fn enabled(&self) -> bool {
        self.enabled.load(Ordering::Relaxed)
    }

    pub(super) fn set_enabled(&self, enabled: bool) {
        self.enabled.store(enabled, Ordering::Relaxed);
    }
}

struct Pronunciations {
    provider: PronunciationProvider,
    pattern: Option<Regex>,
    ipa: Vec<String>,
}

impl Pronunciations {
    fn new<W: AsRef<str>, P: AsRef<str>>(
        provider: PronunciationProvider,
        entries: impl IntoIterator<Item = (W, P)>,
    ) -> Result<Self, String> {
        let mut words = HashMap::new();
        let mut omitted = 0;
        for (order, (word, ipa)) in entries.into_iter().enumerate() {
            let word = word.as_ref().trim_matches(python_whitespace);
            if word.is_empty() {
                continue;
            }
            let ipa = ipa.as_ref();
            if format_ipa(provider, word, ipa).is_none() {
                omitted += 1;
                continue;
            }
            // Preserve the first insertion order when a later entry supplies
            // a replacement for the same case-insensitive key.
            words
                .entry(word.to_lowercase())
                .or_insert((order, String::new()))
                .1 = ipa.to_owned();
        }
        if omitted != 0 {
            tracing::warn!(
                ?provider,
                omitted,
                "Invalid IPA entries will be spoken as written"
            );
        }
        let mut words: Vec<_> = words.into_iter().collect();
        words.sort_by_key(|(word, (order, _))| (std::cmp::Reverse(word.chars().count()), *order));
        let mut ipa = Vec::with_capacity(words.len());
        let mut alternatives = Vec::with_capacity(words.len());
        for (word, (_, value)) in words {
            let mut pattern = String::from("(");
            for ch in word.chars() {
                match ch {
                    // Python also folds the dotted/dotless forms of i into
                    // the same regex class as the ASCII letter.
                    'i' | 'ı' => pattern.push_str("[iİı]"),
                    _ => pattern.push_str(&fancy_regex::escape(ch.encode_utf8(&mut [0; 4]))),
                }
            }
            pattern.push(')');
            alternatives.push(pattern);
            ipa.push(value);
        }
        let pattern = if alternatives.is_empty() {
            None
        } else {
            let alternatives = alternatives.join("|");
            Some(
                Regex::new(&format!(
                    r"(?i)(?<![\p{{L}}\p{{N}}_\-])(?:{alternatives})(?![\p{{L}}\p{{N}}_\-])"
                ))
                .map_err(|e| e.to_string())?,
            )
        };
        Ok(Self {
            provider,
            pattern,
            ipa,
        })
    }

    fn apply(&self, text: String) -> Result<String, String> {
        let Some(pattern) = &self.pattern else {
            return Ok(text);
        };
        let mut out = String::with_capacity(text.len());
        let mut end = 0;
        for result in pattern.captures_iter(&text) {
            let captures = result.map_err(|e| e.to_string())?;
            let m = captures.get(0).unwrap();
            let entry = (1..captures.len())
                .find(|i| captures.get(*i).is_some())
                .unwrap();
            out.push_str(&text[end..m.start()]);
            match format_ipa(self.provider, m.as_str(), &self.ipa[entry - 1]) {
                Some(markup) => out.push_str(&markup),
                None => out.push_str(m.as_str()),
            }
            end = m.end();
        }
        out.push_str(&text[end..]);
        Ok(out)
    }
}

fn python_whitespace(ch: char) -> bool {
    ch.is_whitespace() || ('\u{1c}'..='\u{1f}').contains(&ch)
}

impl super::TtsTextTransforms {
    /// Create a stand-alone registry for a specific provider. A service's
    /// `text_transforms()` returns one configured for that service and model.
    pub fn for_provider(kind: PronunciationProvider, pronunciation_enabled: bool) -> Self {
        Self {
            provider: Some(Provider::new(kind, pronunciation_enabled)),
            ..Self::default()
        }
    }

    /// Whether this registry's provider and current settings accept IPA markup.
    pub fn supports_pronunciations(&self) -> bool {
        self.provider.as_ref().is_some_and(Provider::enabled)
    }

    pub(crate) fn set_pronunciation_enabled(&self, enabled: bool) {
        if let Some(provider) = &self.provider {
            provider.set_enabled(enabled);
        }
    }

    /// Register a whole-word/phrase IPA dictionary for this provider. Add it
    /// after other speech formatters so those transforms cannot alter markup.
    /// The entry keeps its registration order and can be removed by its ID.
    pub fn add_pronunciations<W: AsRef<str>, P: AsRef<str>>(
        &self,
        text_type: impl Into<String>,
        entries: impl IntoIterator<Item = (W, P)>,
    ) -> Result<super::TtsTextTransformId, String> {
        let provider = self
            .provider
            .as_ref()
            .ok_or("an IPA dictionary needs a provider-specific registry")?;
        let pronunciations = Pronunciations::new(provider.kind, entries)?;
        Ok(self.register(
            text_type.into(),
            Arc::new(move |text, _| Box::pin(std::future::ready(pronunciations.apply(text)))),
            true,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::services::shared::tts_text::{strip_markdown, TtsTextTransforms};

    #[tokio::test]
    async fn matches_provider_ipa_decoration_from_pipecat_118() {
        type Case = (String, Vec<(String, String)>, String, String);
        let cases: Vec<Case> = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/pipecat_118_pronunciations.json"
        ))
        .unwrap();
        for (name, dictionary, source, expected) in cases {
            let provider = match name.as_str() {
                "cartesia" => PronunciationProvider::Cartesia,
                "elevenlabs" => PronunciationProvider::ElevenLabs,
                "plivo" => PronunciationProvider::Plivo,
                _ => panic!("unknown provider {name}"),
            };
            let registry = TtsTextTransforms::for_provider(provider, true);
            registry.add_pronunciations("sentence", dictionary).unwrap();
            assert_eq!(
                registry
                    .prepare(&source, "sentence")
                    .await
                    .unwrap()
                    .as_deref(),
                Some(expected.as_str()),
                "{name}: {source}"
            );
        }
    }

    #[tokio::test]
    async fn pronunciation_respects_registration_order_type_and_removal() {
        let registry = TtsTextTransforms::for_provider(PronunciationProvider::Plivo, true);
        registry.add("*", strip_markdown(true));
        let id = registry
            .add_pronunciations("sentence", [("Heart", "hɑrt")])
            .unwrap();
        registry.add("*", |t, _| async move { Ok(format!("({t})")) });
        let source = "**Heart**";
        assert_eq!(
            registry
                .prepare(source, "sentence")
                .await
                .unwrap()
                .as_deref(),
            Some("({hɑrt})")
        );
        assert_eq!(
            registry
                .prepare(source, "backchannel")
                .await
                .unwrap()
                .as_deref(),
            Some("(Heart)")
        );
        registry.set_pronunciation_enabled(false);
        assert_eq!(
            registry
                .prepare(source, "sentence")
                .await
                .unwrap()
                .as_deref(),
            Some("(Heart)")
        );
        registry.set_pronunciation_enabled(true);
        assert!(registry.remove(id));
        assert_eq!(
            registry
                .prepare(source, "sentence")
                .await
                .unwrap()
                .as_deref(),
            Some("(Heart)")
        );
    }
}
