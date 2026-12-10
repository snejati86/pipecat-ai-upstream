// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use std::future::{ready, Ready};
use std::sync::LazyLock;

use fancy_regex::{Captures, Regex};

use super::english::{cardinal, digits, SCALE, SMALL};
use super::TextTransformError;

static MISSING_ZERO: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?<![\p{L}\p{N}_.])(?=\.\d+\s*%)").unwrap());
static RANGE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?<![\p{L}\p{N}_.,\-–])(\d[\d,]*(?:\.\d+)?\s*%?)(?:[-–]|\s[-–]\s)(?=\d[\d,]*(?:\.\d+)?\s*%)").unwrap()
});
static NEGATIVE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?<![\p{L}\p{N}_.,%/+])[-−](?=\d[\d,]*(?:\.\d+)?\s*%)").unwrap());
static PERCENT: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(\d{1,3}(?:,\d{3})*|\d+)(?:\.(\d+))?\s*%").unwrap());

/// Build an English percentage transform for `TtsTextTransforms::add("*", ...)`.
/// Set `read_trailing_zeros` to speak each written fractional digit.
/// Supported whole parts fit a u128. The default quantity reading uses a binary64
/// conversion like the Python transform. The text-type argument is accepted for registration.
pub fn expand_percentages(
    read_trailing_zeros: bool,
) -> impl Fn(String, String) -> Ready<Result<String, TextTransformError>> {
    move |text, _| ready(spoken(text, read_trailing_zeros))
}

fn spoken(text: String, read_zeros: bool) -> Result<String, TextTransformError> {
    if !text.contains('%') {
        return Ok(text);
    }
    let zeroed = MISSING_ZERO.try_replacen(&text, 0, "0")?;
    let ranges = RANGE.try_replacen(&zeroed, 0, |m: &Captures<'_, str>| {
        format!("{} to ", m.get(1).unwrap().as_str().trim_end())
    })?;
    let signed = NEGATIVE.try_replacen(&ranges, 0, "minus ")?;
    let mut result = String::with_capacity(signed.len());
    let mut start = 0;
    for match_result in PERCENT.captures_iter(signed.as_ref()) {
        let m = match_result?;
        let amount = m.get(0).unwrap();
        result.push_str(&signed[start..amount.start()]);
        let whole = digits(m.get(1).unwrap().as_str())?;
        let fraction = m
            .get(2)
            .map(|fraction| digits(fraction.as_str()))
            .transpose()?;
        let number = if read_zeros && fraction.is_some() {
            let integer = whole.parse::<u128>().map_err(|_| {
                TextTransformError::OutOfRange("percentage whole part exceeds u128")
            })?;
            (integer, fraction.unwrap_or_default())
        } else {
            quantity(&whole, fraction.as_deref())?
        };
        result.push_str(&cardinal(number.0));
        if !number.1.is_empty() {
            result.push_str(" point");
            for digit in number.1.bytes() {
                result.push(' ');
                result.push_str(SMALL[(digit - b'0') as usize]);
            }
        }
        result.push_str(" percent");
        start = amount.end();
    }
    result.push_str(&signed[start..]);
    Ok(result)
}

fn quantity(whole: &str, fraction: Option<&str>) -> Result<(u128, String), TextTransformError> {
    let value = match fraction {
        None => whole.parse::<f64>(),
        Some(frac) => format!("{whole}.{frac}").parse::<f64>(),
    }?;
    let mut integer = format!("{:.0}", value.trunc())
        .parse::<u128>()
        .map_err(|_| TextTransformError::OutOfRange("percentage whole part exceeds u128"))?;
    if integer >= 10u128.pow(24) {
        // Python divides a float by each named scale. From 10^24 onward the
        // scale itself rounds to binary64, which changes the lower spoken groups.
        let mut remainder = value.trunc();
        integer = 0;
        for power in (1..SCALE.len() as u32).rev() {
            let scale = 1000u128.pow(power);
            if (remainder as u128) < scale {
                continue;
            }
            let tail = remainder % scale as f64;
            let group = ((remainder - tail) / scale as f64).round() as u128;
            integer = group
                .checked_mul(scale)
                .and_then(|n| integer.checked_add(n))
                .ok_or(TextTransformError::OutOfRange(
                    "percentage whole part exceeds u128",
                ))?;
            remainder = tail;
        }
        integer = integer
            .checked_add(remainder as u128)
            .ok_or(TextTransformError::OutOfRange(
                "percentage whole part exceeds u128",
            ))?;
    }
    if value.fract() == 0.0 {
        return Ok((integer, String::new()));
    }
    // num2words obtains the precision from the shortest decimal form of the
    // float. Its fractional digits are rounded only within 0.01 of an integer.
    let decimal = value.to_string();
    let frac = decimal.split_once('.').map_or("", |(_, digits)| digits);
    let precision = frac.len();
    let scale: f64 = format!("1e{precision}").parse::<f64>()?;
    if !scale.is_finite() {
        return Err(TextTransformError::OutOfRange(
            "percentage precision exceeds binary64 scaling range",
        ));
    }
    let post = value.fract() * scale;
    let round = post.round_ties_even();
    let post = if (round - post).abs() < 0.01 {
        round
    } else {
        post.floor()
    };
    let mut digits = format!("{post:0width$.0}", width = precision);
    digits.truncate(precision);
    Ok((integer, digits))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn published_python_118_percentages() {
        let cases: Vec<(bool, String, String)> = serde_json::from_str(include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/pipecat_118_percentages.json"
        )))
        .unwrap();
        for (read, input, expected) in cases {
            assert_eq!(
                spoken(input.clone(), read).unwrap(),
                expected,
                "read_trailing_zeros={read}, input={input:?}"
            );
        }
    }
}
