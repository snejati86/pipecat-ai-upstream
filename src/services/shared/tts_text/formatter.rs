// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use super::TextTransformError;
use super::*;

/// Options for the ordered English Pipecat 1.18 voice formatter.
#[derive(Clone, Debug)]
pub struct VoiceFormatterOptions {
    pub strip_markdown: bool,
    pub strip_urls: bool,
    pub expand_phone_numbers: bool,
    pub normalize_acronyms: bool,
    pub expand_currency: bool,
    pub expand_numbers: bool,
    pub number_digit_cutoff: Option<u128>,
    pub expand_percentages: bool,
    pub percentage_trailing_zeros: bool,
    pub expand_units: bool,
    pub email_to_speech: bool,
    pub normalize_dates: bool,
    pub custom_replacements: Vec<(String, String)>,
}

impl Default for VoiceFormatterOptions {
    fn default() -> Self {
        Self {
            strip_markdown: true,
            strip_urls: true,
            expand_phone_numbers: true,
            normalize_acronyms: true,
            expand_currency: true,
            expand_numbers: false,
            number_digit_cutoff: None,
            expand_percentages: true,
            percentage_trailing_zeros: false,
            expand_units: true,
            email_to_speech: true,
            normalize_dates: true,
            custom_replacements: Vec::new(),
        }
    }
}

/// Build one transform for `service.text_transforms().add("*", formatter)`.
/// The default formatter runs Markdown, email, phone, date, currency,
/// percentage, unit and acronym transforms, in that order. Optional numbers
/// and custom substitutions run last.
pub fn voice_formatter(
    options: VoiceFormatterOptions,
) -> Result<
    impl Fn(String, String) -> BoxFuture<'static, Result<String, TextTransformError>>,
    TextTransformError,
> {
    let chain = TtsTextTransforms::default();
    if options.strip_markdown {
        chain.add("*", strip_markdown(options.strip_urls));
    }
    if options.email_to_speech {
        chain.add("*", email_to_speech);
    }
    if options.expand_phone_numbers {
        chain.add("*", expand_phone_numbers);
    }
    if options.normalize_dates {
        chain.add("*", normalize_dates);
    }
    if options.expand_currency {
        chain.add("*", expand_currency);
    }
    if options.expand_percentages {
        chain.add("*", expand_percentages(options.percentage_trailing_zeros));
    }
    if options.expand_units {
        chain.add("*", expand_units);
    }
    if options.normalize_acronyms {
        chain.add("*", normalize_acronyms);
    }
    if options.expand_numbers {
        chain.add("*", expand_numbers(options.number_digit_cutoff));
    }
    if !options.custom_replacements.is_empty() {
        chain.add("*", replace_text(options.custom_replacements)?);
    }
    let transforms: Arc<[Arc<Transform>]> = chain.snapshot("*").into();
    Ok(
        move |text: String,
              kind: String|
              -> BoxFuture<'static, Result<String, TextTransformError>> {
            let transforms = transforms.clone();
            Box::pin(async move { apply(&transforms, text, &kind).await })
        },
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn formatter_matches_official_order_and_options() {
        let rows: Vec<(String, String, String)> = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/pipecat_118_voice_formatter.json"
        ))
        .unwrap();
        for (name, source, expected) in rows {
            let options = match name.as_str() {
                "default" => VoiceFormatterOptions::default(),
                "numbers" => VoiceFormatterOptions {
                    expand_numbers: true,
                    number_digit_cutoff: Some(42),
                    percentage_trailing_zeros: true,
                    custom_replacements: vec![
                        (r"\bDr\.".into(), "Doctor".into()),
                        ("(forty)-(two)".into(), r"\1 plus \2".into()),
                    ],
                    ..Default::default()
                },
                "limited" => VoiceFormatterOptions {
                    strip_urls: false,
                    email_to_speech: false,
                    normalize_acronyms: false,
                    normalize_dates: false,
                    expand_currency: false,
                    expand_units: false,
                    expand_phone_numbers: false,
                    expand_percentages: false,
                    ..Default::default()
                },
                other => panic!("unexpected fixture {other}"),
            };
            let formatter = voice_formatter(options).unwrap();
            assert_eq!(
                formatter(source.clone(), "sentence".into()).await.unwrap(),
                expected,
                "{name}: {source}"
            );
        }
    }

    #[tokio::test]
    async fn formatter_registers_as_one_removable_transform() {
        let registry = TtsTextTransforms::default();
        let id = registry.add("sentence", voice_formatter(Default::default()).unwrap());
        let source = "**API** cost $1.";
        assert_eq!(
            registry
                .prepare(source, "sentence")
                .await
                .unwrap()
                .as_deref(),
            Some("A P I cost one dollar.")
        );
        assert_eq!(
            registry.prepare(source, "other").await.unwrap().as_deref(),
            Some(source)
        );
        assert!(registry.remove(id));
        assert_eq!(
            registry
                .prepare(source, "sentence")
                .await
                .unwrap()
                .as_deref(),
            Some(source)
        );
    }
}
