// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use std::{
    future::{ready, Ready},
    sync::LazyLock,
};

use fancy_regex::Regex;

use super::english::{cardinal, digits, SMALL};
use super::TextTransformError;

// Python's Unicode word characters are letters, numbers and underscore. A
// decimal matches only at word boundaries, even next to a combining mark.
static MISSING_ZERO: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?<![\p{L}\p{N}_.])(?=\.\d+(?![\p{L}\p{N}_])(?![.:]\d))").unwrap()
});
static NEGATIVE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?<![\p{L}\p{N}_.,])[-−](?=\d)").unwrap());
static NUMBER: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?<!\d[.:])(?<![\p{L}\p{N}_])(\d{1,2}(?:,\d{2})+,\d{3}|\d{1,3}(?:,\d{3})*|\d+)(?:\.(\d+))?(?![\p{L}\p{N}_])(?![.:]\d)").unwrap()
});

/// Speak numeric quantities and decimal fractions in English. `Some(2025)` is
/// the Pipecat 1.18 default. Ungrouped whole parts above the cutoff are spelled
/// using their written digits, including leading zeros. Quantities must fit a
/// `u128`; the digit-by-digit path also accepts larger identifiers.
pub fn expand_numbers(
    digit_cutoff: Option<u128>,
) -> impl Fn(String, String) -> Ready<Result<String, TextTransformError>> {
    move |text, _| ready(expand(&text, digit_cutoff))
}

fn expand(text: &str, cutoff: Option<u128>) -> Result<String, TextTransformError> {
    let zeroed = MISSING_ZERO.try_replacen(text, 0, "0")?;
    let signed = NEGATIVE.try_replacen(&zeroed, 0, "minus ")?;
    let mut out = String::with_capacity(signed.len());
    let mut start = 0;
    for result in NUMBER.captures_iter(signed.as_ref()) {
        let captures = result?;
        let matched = captures.get(0).unwrap();
        out.push_str(&signed[start..matched.start()]);
        let raw = captures.get(1).unwrap().as_str();
        let fraction = captures.get(2).map(|m| m.as_str());
        let whole = digits(raw)?.parse::<u128>().ok();
        let spell_digits =
            cutoff.is_some_and(|limit| whole.is_none_or(|n| n > limit)) && !raw.contains(',');
        if spell_digits {
            spaced_digits(&mut out, raw);
            if let Some(fraction) = fraction {
                out.push_str(" point ");
                spaced_digits(&mut out, fraction);
            }
        } else {
            out.push_str(&cardinal(whole.ok_or(TextTransformError::OutOfRange(
                "numeric quantity exceeds u128",
            ))?));
            if let Some(fraction) = fraction {
                out.push_str(" point");
                for digit in digits(fraction)?.bytes() {
                    out.push(' ');
                    out.push_str(SMALL[(digit - b'0') as usize]);
                }
            }
        }
        start = matched.end();
    }
    out.push_str(&signed[start..]);
    Ok(out)
}

fn spaced_digits(out: &mut String, raw: &str) {
    for (index, digit) in raw.chars().enumerate() {
        if index > 0 {
            out.push(' ');
        }
        out.push(digit);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn agrees_with_pipecat_118_number_transform() {
        let cases: Vec<(Option<u128>, String, String)> = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/pipecat_118_numbers.json"
        ))
        .unwrap();
        for (cutoff, text, expected) in cases {
            assert_eq!(
                expand(&text, cutoff).unwrap(),
                expected,
                "cutoff {cutoff:?}, text {text:?}"
            );
        }
        let oversized = "340282366920938463463374607431768211456";
        assert!(expand(oversized, None).is_err());
    }
}
