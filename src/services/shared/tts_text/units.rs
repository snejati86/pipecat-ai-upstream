// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use std::sync::LazyLock;

use fancy_regex::{Captures, Regex};

use super::speech::replace;
use super::TextTransformError;

// Group aliases with the same singular and plural forms.
const UNITS: &[(&str, &str, &str)] = &[
    ("km kms", "kilometer", "kilometers"),
    ("m", "meter", "meters"),
    ("cm", "centimeter", "centimeters"),
    ("mm", "millimeter", "millimeters"),
    ("mi", "mile", "miles"),
    ("ft", "foot", "feet"),
    ("in", "inch", "inches"),
    ("yd", "yard", "yards"),
    ("kg kgs", "kilogram", "kilograms"),
    ("g", "gram", "grams"),
    ("mg", "milligram", "milligrams"),
    ("lb lbs", "pound", "pounds"),
    ("oz", "ounce", "ounces"),
    ("l", "liter", "liters"),
    ("ml", "milliliter", "milliliters"),
    ("mph", "mile per hour", "miles per hour"),
    ("kph kmh", "kilometer per hour", "kilometers per hour"),
    ("gb", "gigabyte", "gigabytes"),
    ("mb", "megabyte", "megabytes"),
    ("kb", "kilobyte", "kilobytes"),
    ("tb", "terabyte", "terabytes"),
    ("hz", "hertz", "hertz"),
    ("khz", "kilohertz", "kilohertz"),
    ("mhz", "megahertz", "megahertz"),
    ("ghz", "gigahertz", "gigahertz"),
    ("hr hrs", "hour", "hours"),
    ("min mins", "minute", "minutes"),
    ("sec secs", "second", "seconds"),
];

const PERIODS: &[(&str, &str)] = &[
    ("h hr hour", "hour"),
    ("s sec second", "second"),
    ("min minute", "minute"),
];

struct Patterns {
    zero: Regex,
    range: Regex,
    negative: Regex,
    degree: Regex,
    rate: Regex,
    unit: Regex,
    tight: Regex,
}

fn alternatives<'a>(words: impl Iterator<Item = &'a str>) -> String {
    let mut words: Vec<_> = words.collect();
    words.sort_by_key(|s| std::cmp::Reverse(s.len()));
    words.join("|")
}

static PATTERNS: LazyLock<Patterns> = LazyLock::new(|| {
    let names = UNITS
        .iter()
        .flat_map(|(names, _, _)| names.split_ascii_whitespace());
    let simple = alternatives(
        names
            .clone()
            .filter(|u| !matches!(*u, "in" | "m" | "g" | "l")),
    );
    let all = alternatives(names);
    let period = alternatives(
        PERIODS
            .iter()
            .flat_map(|(names, _)| names.split_ascii_whitespace()),
    );
    let tight = "in|m|g|l|L";
    // Python word boundaries count letters, numbers and underscore. Its whitespace
    // class also includes the ASCII information separators.
    let end = r"(?![\p{L}\p{N}_])";
    let compile = |pattern: String| Regex::new(&pattern.replace(r"\s", r"[\s\x1c-\x1f]")).unwrap();
    let degree = |scale: &str| format!(r"°(?:\s*{scale}(?![a-zA-Z])|(?![a-zA-Z\d]))");
    let attached = format!(
        r"(?:\s*{}|\s*(?:{all})\s*/\s*(?:{period}){end}|\s*(?:{simple}){end}|(?:{tight}){end})",
        degree("[CFcf]")
    );
    let amount = r"\d[\d,]*(?:\.\d+)?";
    let quantity = format!("{amount}{attached}");
    let number = r"(\d+(?:\.\d+)?)";
    // Python's Unicode IGNORECASE additionally associates dotted and dotless I.
    let folded = |words: &str| format!("(?i:{})", words.replace('i', "[iİı]"));
    Patterns {
        zero: compile(format!(r"(?<![\p{{L}}\p{{N}}_.])(?=\.\d+{attached})")),
        range: compile(format!(
            r"(?<![\p{{L}}\p{{N}}_.,\-–−])(?:([-−])\s*)?({amount}{attached}?)(?:[-–]|\s[-–]\s)(?:([-−])\s*)?(?={quantity})"
        )),
        negative: compile(format!(r"(?<![\p{{L}}\p{{N}}_.,/+])[-−](?={quantity})")),
        degree: compile(format!(r"{number}\s*{}", degree("([CFcf])"))),
        rate: compile(format!(
            r"{number}\s*({})\s*/\s*({}){end}",
            folded(&all),
            folded(&period)
        )),
        unit: compile(format!(r"{number}\s*({}){end}", folded(&simple))),
        tight: compile(format!(r"{number}({tight}){end}")),
    }
});

fn spoken_unit(m: &Captures<'_, str>) -> Result<String, TextTransformError> {
    let abbreviation = m[2].to_lowercase();
    let (_, singular, plural) = UNITS
        .iter()
        .find(|(names, _, _)| {
            names
                .split_ascii_whitespace()
                .any(|name| name == abbreviation)
        })
        .ok_or_else(|| {
            TextTransformError::invalid(format!("unknown unit abbreviation: {abbreviation}"))
        })?;
    let number = &m[1];
    let unit = if number == "1" { singular } else { plural };
    let mut phrase = format!("{number} {unit}");
    if let Some(captured) = m.get(3) {
        let period = captured.as_str().to_lowercase();
        let (_, spoken) = PERIODS
            .iter()
            .find(|(names, _)| names.split_ascii_whitespace().any(|name| name == period))
            .ok_or_else(|| TextTransformError::invalid(format!("unknown rate period: {period}")))?;
        phrase.push_str(" per ");
        phrase.push_str(spoken);
    }
    Ok(phrase)
}

/// Expand written quantities, rates and degrees while retaining the written number.
/// A bare `1` takes the singular. Ambiguous units such as `m` and `in` must
/// touch the number unless they introduce a rate.
pub async fn expand_units(mut text: String, _: String) -> Result<String, TextTransformError> {
    let p = &*PATTERNS;
    replace(&mut text, &p.zero, "0")?;
    replace(&mut text, &p.range, |m: &Captures<'_, str>| {
        let sign = |i| if m.get(i).is_some() { "minus " } else { "" };
        let first = m[2]
            .trim_end_matches(|ch: char| ch.is_whitespace() || ('\u{1c}'..='\u{1f}').contains(&ch));
        format!("{}{first} to {}", sign(1), sign(3))
    })?;
    replace(&mut text, &p.negative, "minus ")?;
    replace(&mut text, &p.degree, |m: &Captures<'_, str>| {
        let number = &m[1];
        let unit = if number == "1" { "degree" } else { "degrees" };
        let scale = match m.get(2).map(|s| s.as_str()) {
            Some("C" | "c") => " Celsius",
            Some("F" | "f") => " Fahrenheit",
            _ => "",
        };
        format!("{number} {unit}{scale}")
    })?;
    for pattern in [&p.rate, &p.unit, &p.tight] {
        let mut error = None;
        replace(&mut text, pattern, |m: &Captures<'_, str>| {
            spoken_unit(m).unwrap_or_else(|e| {
                error = Some(e);
                String::new()
            })
        })?;
        if let Some(error) = error {
            return Err(error);
        }
    }
    Ok(text)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn matches_pipecat_118_unit_transform() {
        let cases: Vec<(String, Option<String>)> = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/pipecat_118_units.json"
        ))
        .unwrap();
        for (input, expected) in cases {
            assert_eq!(
                expand_units(input.clone(), "*".into()).await.ok(),
                expected,
                "{input:?}"
            );
        }
    }
}
