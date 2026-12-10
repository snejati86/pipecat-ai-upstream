// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use std::borrow::Cow;
use std::sync::LazyLock;

use fancy_regex::{Captures, Regex, Replacer};

use super::TextTransformError;

// Python's word boundaries count Unicode letters, numbers and underscore. An
// explicit boundary keeps the result identical next to combining marks, too.
static ACRONYM: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?<![\p{L}\p{N}_])[A-Z]{2,}(?![\p{L}\p{N}_])").unwrap());
static EMAIL: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"[a-zA-Z0-9._%+\-]+@[a-zA-Z0-9.\-]+\.[a-zA-Z]{2,}").unwrap());
static PHONE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(concat!(
        r"(?<!\d)(?<!\d\.)(?<![$€£¥₹])",
        r"(?:\+?1[\s\x1c-\x1f.\-]?)?\(?\d{3}\)?[\s\x1c-\x1f.\-]?\d{3}[\s\x1c-\x1f.\-]?\d{4}(?!\d)"
    ))
    .unwrap()
});

pub(super) fn replace(
    text: &mut String,
    pattern: &Regex,
    replacement: impl Replacer,
) -> Result<(), TextTransformError> {
    if let Cow::Owned(result) = pattern.try_replacen(text, 0, replacement)? {
        *text = result;
    }
    Ok(())
}

fn spaced(chars: impl Iterator<Item = char>) -> String {
    let mut result = String::new();
    for ch in chars {
        if !result.is_empty() {
            result.push(' ');
        }
        result.push(ch);
    }
    result
}

/// Spell standalone runs of two or more ASCII capital letters individually.
/// Register directly with `TtsTextTransforms::add("*", normalize_acronyms)`.
pub async fn normalize_acronyms(
    mut text: String,
    _text_type: String,
) -> Result<String, TextTransformError> {
    replace(&mut text, &ACRONYM, |m: &Captures<'_, str>| {
        spaced(m.get(0).unwrap().as_str().chars())
    })?;
    Ok(text)
}

/// Speak an address's local-part punctuation, "at", and domain separators.
/// The 1.18 pattern accepts ASCII addresses with an alphabetic suffix of at least two letters.
pub async fn email_to_speech(
    mut text: String,
    _text_type: String,
) -> Result<String, TextTransformError> {
    replace(&mut text, &EMAIL, |m: &Captures<'_, str>| {
        let mut result = String::new();
        for ch in m.get(0).unwrap().as_str().chars() {
            match ch {
                '.' => result.push_str(" dot "),
                '_' => result.push_str(" underscore "),
                '-' => result.push_str(" dash "),
                '+' => result.push_str(" plus "),
                '@' => result.push_str(" at "),
                _ => result.push(ch),
            }
        }
        result
    })?;
    Ok(text)
}

/// Space the digits of a ten-digit North American phone number, including its
/// optional leading 1. Retains the written digits in their original script.
pub async fn expand_phone_numbers(
    mut text: String,
    _text_type: String,
) -> Result<String, TextTransformError> {
    replace(&mut text, &PHONE, |m: &Captures<'_, str>| {
        spaced(
            m.get(0)
                .unwrap()
                .as_str()
                .chars()
                .filter(|c| c.is_numeric()),
        )
    })?;
    Ok(text)
}
