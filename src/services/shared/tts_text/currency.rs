// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use std::sync::LazyLock;

use fancy_regex::{Captures, Regex};

use super::TextTransformError;
use super::{
    english::{cardinal, digits, SMALL},
    speech::replace,
};

static LETTER: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"^\p{L}$").unwrap());

struct Patterns {
    amount: Regex,
    repeated_symbol: Regex,
    shared_symbol: Regex,
    negative: Regex,
}

static PATTERNS: LazyLock<Patterns> = LazyLock::new(|| {
    let word = r"[\p{L}\p{N}_]";
    let space = r"[\s\x1c-\x1f]";
    let symbol = format!(r"(?:[€£¥₹$]|(?<!{word})(?-i:Rs)\.?)");
    let whole = r"\d{1,2}(?:,\d{2})+,\d{3}|\d{1,3}(?:,\d{3})*|\d+";
    let scale =
        r"(?:thousand|m[iİı]ll[iİı]on|b[iİı]ll[iİı]on|tr[iİı]ll[iİı]on|lakhs?|lacs?|crores?)";
    let abbreviations = "k|mn|m|bn|b|tn|t|cr";
    let scale_words = format!(r"{scale}(?:{space}+{scale})*(?!{word})");
    let amount = format!(
        r"({symbol}){space}*({whole}|(?=\.\d))(?!\d)(?:\.(\d+))?(?<=\d)(?!\.\d)(?:{space}+({scale_words})|({abbreviations})(?!{word}))?(?!{word})"
    );
    let compile = |pattern: &str| Regex::new(&format!("(?i){pattern}")).unwrap();
    Patterns {
        amount: compile(&amount),
        repeated_symbol: compile(&format!(
            r"({amount})(?:[-–]|{space}[-–]{space})(?={symbol}{space}*\d)"
        )),
        shared_symbol: compile(&format!(
            r"({amount})[-–](\d[\d,]*(?:\.\d+)?)({space}+{scale_words}|(?:{abbreviations})(?!{word}))?+(?![\p{{L}}\p{{N}}_%]|[.,/:]\d|[-–]{word}|{space}*%)"
        )),
        negative: Regex::new(&format!(
            r"(?<![\p{{L}}\p{{N}}_.,])[-−](?={symbol}{space}*\.?\d)"
        ))
        .unwrap(),
    }
});

fn scale_name(scale: &str) -> &str {
    match scale {
        "k" => "thousand",
        "m" | "mn" => "million",
        "b" | "bn" => "billion",
        "t" | "tn" => "trillion",
        "lakhs" | "lac" | "lacs" => "lakh",
        "crores" | "cr" => "crore",
        other => other,
    }
}

fn number_and_unit(n: u128, unit: (&str, &str)) -> String {
    format!("{} {}", cardinal(n), if n == 1 { unit.0 } else { unit.1 })
}

fn decimal(whole: u128, fraction: &str) -> Result<String, TextTransformError> {
    let mut spoken = cardinal(whole);
    let fraction = fraction.trim_end_matches('0');
    if !fraction.is_empty() {
        spoken.push_str(" point");
        for digit in digits(fraction)?.bytes() {
            spoken.push(' ');
            spoken.push_str(SMALL[(digit - b'0') as usize]);
        }
    }
    Ok(spoken)
}

fn amount(capture: &Captures<'_, str>) -> Result<String, TextTransformError> {
    let (unit, subunit) = match &capture[1] {
        "$" => (("dollar", "dollars"), Some(("cent", "cents"))),
        "€" => (("euro", "euros"), Some(("cent", "cents"))),
        "£" => (("pound", "pounds"), Some(("penny", "pence"))),
        "¥" => (("yen", "yen"), None),
        _ => (("rupee", "rupees"), Some(("paisa", "paise"))),
    };
    let whole = digits(&capture[2])?;
    let whole = if whole.is_empty() {
        0
    } else {
        whole
            .parse()
            .map_err(|_| TextTransformError::OutOfRange("currency whole part exceeds u128"))?
    };
    let fraction = capture.get(3).map_or("", |m| m.as_str());
    if let Some(scale) = capture.get(4).or_else(|| capture.get(5)) {
        let lower = scale.as_str().to_lowercase();
        let words: Vec<_> = lower
            .split(|c: char| c.is_whitespace() || ('\u{1c}'..='\u{1f}').contains(&c))
            .filter(|word| !word.is_empty())
            .map(scale_name)
            .collect();
        return Ok(format!(
            "{} {} {}",
            decimal(whole, fraction)?,
            words.join(" "),
            unit.1
        ));
    }
    let mut spoken = number_and_unit(whole, unit);
    if let Some(subunit) = subunit.filter(|_| !fraction.is_empty()) {
        let normalized = digits(fraction)?;
        let mut digits = normalized.bytes().map(|b| u128::from(b - b'0'));
        let cents = digits.next().unwrap() * 10 + digits.next().unwrap_or(0);
        if cents != 0 {
            spoken.push_str(" and ");
            spoken.push_str(&number_and_unit(cents, subunit));
        } else if !fraction.trim_matches('0').is_empty() {
            return Ok(format!("{} {}", decimal(whole, fraction)?, unit.1));
        }
    }
    Ok(spoken)
}

fn range_value(raw: &str) -> Result<f64, TextTransformError> {
    let (whole, fraction) = raw.split_once('.').unwrap_or((raw, ""));
    Ok(format!("{}.{}", digits(whole)?, digits(fraction)?).parse()?)
}

fn shared_range(capture: &Captures<'_, str>) -> Result<String, TextTransformError> {
    let mut first = capture[1].to_owned();
    let second = &capture[7];
    let scale = capture.get(8).map_or("", |m| m.as_str());
    if capture.get(5).or_else(|| capture.get(6)).is_none() {
        let whole = &capture[3];
        let fraction = capture.get(4).map_or("0", |m| m.as_str());
        if range_value(second)? <= range_value(&format!("{whole}.{fraction}"))? {
            return Ok(capture[0].to_owned());
        }
        first.push_str(scale);
    } else if scale.is_empty() {
        return Ok(capture[0].to_owned());
    }
    Ok(format!("{first} to {}{second}{scale}", &capture[2]))
}

fn rewrite(
    text: &str,
    regex: &Regex,
    f: impl Fn(&Captures<'_, str>) -> Result<String, TextTransformError>,
) -> Result<String, TextTransformError> {
    let mut start = 0;
    let mut out = String::with_capacity(text.len());
    for c in regex.captures_iter(text) {
        let c = c?;
        let m = c.get(0).unwrap();
        out.push_str(&text[start..m.start()]);
        out.push_str(&f(&c)?);
        start = m.end();
    }
    out.push_str(&text[start..]);
    Ok(out)
}

/// Speak English dollar, euro, pound, yen and rupee amounts, including signed
/// prices, subunits, scales and ranges. Whole amounts must fit a `u128`.
pub async fn expand_currency(text: String, _: String) -> Result<String, TextTransformError> {
    if !text.contains(['$', '€', '£', '¥', '₹']) && !text.contains("Rs") {
        return Ok(text);
    }
    let mut text = rewrite(&text, &PATTERNS.shared_symbol, shared_range)?;
    replace(
        &mut text,
        &PATTERNS.repeated_symbol,
        |c: &Captures<'_, str>| format!("{} to ", &c[1]),
    )?;
    replace(&mut text, &PATTERNS.negative, "minus ")?;
    rewrite(&text, &PATTERNS.amount, |c| {
        let spoken = amount(c)?;
        let prefix = &text[..c.get(0).unwrap().start()];
        let previous = prefix
            .char_indices()
            .next_back()
            .map_or("", |(i, _)| &prefix[i..]);
        if LETTER.is_match(previous)? {
            Ok(format!(" {spoken}"))
        } else {
            Ok(spoken)
        }
    })
}
