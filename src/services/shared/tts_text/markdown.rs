// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use std::collections::HashSet;
use std::future::{ready, Ready};
use std::sync::LazyLock;

use fancy_regex::{Captures, Regex};

use super::speech::replace;
use super::TextTransformError;

static FENCES: LazyLock<[Regex; 2]> = LazyLock::new(|| {
    [
        Regex::new(r"(?s)```.*?```").unwrap(),
        Regex::new(r"(?s)~~~.*?~~~").unwrap(),
    ]
});
static INLINE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?s)(?<!`)(`{1,2})(?!`)(.+?)(?<!`)\1(?!`)").unwrap());
static ESCAPE: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"(\\)([!-/:-@\[-`{-~])").unwrap());
static QUOTE: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"(?m)^(?:>[ \t]?)+").unwrap());
static HEADING: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?m)^#{1,6}(?:[ \t]+(.*?))??(?:[ \t]+#+)?[ \t]*(?=\r?$)").unwrap()
});
static LINK: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"!?\[((?:[^\[\]]|\[[^\[\]]*\])*)\](?:\((?:[^()]|\([^()]*\))*\)|\([^)]*\))").unwrap()
});
static STRIKE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"[ \t]?~~(?=[^\s\x1c-\x1f]).+?(?<=[^\s\x1c-\x1f])~~").unwrap());
static RULE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?m)^[ \t]*([-*_])(?:[ \t]*\1){2,}[ \t]*$\n?").unwrap());
static BULLET: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?m)^([ \t]*)[-+*][ \t]+(?=[^\s\x1c-\x1f])").unwrap());
static INNER_STARS: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"(?<=\d)\*+(?=\d)").unwrap());
static EMPHASIS: LazyLock<[Regex; 6]> = LazyLock::new(|| {
    [
        r"\*{3}(.+?)\*{3}",
        r"_{3}(.+?)_{3}",
        r"\*{2}(.+?)\*{2}",
        r"_{2}(.+?)_{2}",
        r"\*(?=[^\s\x1c-\x1f])(.+?)(?<=[^\s\x1c-\x1f])\*",
        r"(?<![\p{L}\p{N}_])_(.+?)_(?![\p{L}\p{N}_])",
    ]
    .map(|pattern| Regex::new(pattern).unwrap())
});

/// Remove the Markdown syntax handled by Pipecat 1.18 before synthesis.
/// Code fences and struck-through text are omitted. Inline code and escaped
/// punctuation remain literal. Set `strip_urls` to keep only a link or image label.
/// Register with `TtsTextTransforms::add("*", strip_markdown(true))`.
pub fn strip_markdown(
    strip_urls: bool,
) -> impl Fn(String, String) -> Ready<Result<String, TextTransformError>> {
    move |text, _| ready(render(text, strip_urls))
}

fn render(mut text: String, strip_urls: bool) -> Result<String, TextTransformError> {
    for fence in FENCES.iter() {
        replace(&mut text, fence, "")?;
    }

    // Choose an absent delimiter so private-use characters already present in
    // the input cannot be interpreted as an index into the protected spans.
    let mut delimiter = '\u{e000}';
    if text.contains(delimiter) {
        let used: HashSet<_> = text.chars().collect();
        delimiter = (0xe001..=0xf8ff)
            .chain(0xf0000..=0xffffd)
            .chain(0x100000..=0x10fffd)
            .filter_map(char::from_u32)
            .find(|ch| !used.contains(ch))
            .ok_or_else(|| {
                TextTransformError::invalid("no available delimiter for protected Markdown spans")
            })?;
    }
    let mut spans = Vec::new();
    let mut hold = |s: &str| {
        let placeholder = format!("{delimiter}{}{delimiter}", spans.len());
        spans.push(s.to_owned());
        placeholder
    };
    for pattern in [&*INLINE, &*ESCAPE] {
        replace(&mut text, pattern, |m: &Captures<'_, str>| {
            hold(m.get(2).unwrap().as_str())
        })?;
    }
    replace(&mut text, &QUOTE, "")?;
    replace(&mut text, &HEADING, "${1}")?;
    if strip_urls {
        replace(&mut text, &LINK, "${1}")?;
    }
    replace(&mut text, &STRIKE, "")?;
    replace(&mut text, &RULE, "")?;
    replace(&mut text, &BULLET, "${1}")?;
    replace(&mut text, &INNER_STARS, |m: &Captures<'_, str>| {
        hold(m.get(0).unwrap().as_str())
    })?;
    for pattern in EMPHASIS.iter() {
        replace(&mut text, pattern, "${1}")?;
    }

    if spans.is_empty() {
        return Ok(text);
    }
    let mut restored = String::with_capacity(text.len());
    let mut parts = text.split(delimiter);
    while let Some(literal) = parts.next() {
        restored.push_str(literal);
        if let Some(index) = parts.next() {
            let span = index
                .parse::<usize>()
                .ok()
                .and_then(|i| spans.get(i))
                .ok_or_else(|| TextTransformError::invalid("invalid protected Markdown span"))?;
            restored.push_str(span);
        }
    }
    Ok(restored)
}
