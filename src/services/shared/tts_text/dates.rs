// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use std::sync::LazyLock;

use fancy_regex::{Captures, Regex};
use time::{Date, Month};

use super::TextTransformError;
use super::{
    english::{cardinal, digits},
    speech::replace,
};

static ISO: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?<![\p{L}\p{N}_])(\d{4})-(\d{2})-(\d{2})(?![\p{L}\p{N}_])").unwrap()
});
static US: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?<![\p{L}\p{N}_])(\d{1,2})[/-](\d{1,2})[/-](\d{4})(?![\p{L}\p{N}_])").unwrap()
});

fn year_words(year: u16) -> String {
    let (high, low) = (year / 100, year % 100);
    if high == 0 || (high.is_multiple_of(10) && low < 10) {
        return cardinal(year.into());
    }
    let low = match low {
        0 => "hundred".into(),
        1..=9 => format!("oh-{}", cardinal(low.into())),
        _ => cardinal(low.into()),
    };
    format!("{} {low}", cardinal(high.into()))
}

fn date(captures: &Captures<'_, str>, positions: [usize; 3]) -> Option<String> {
    let [year, month, day] =
        positions.map(|i| digits(captures.get(i)?.as_str()).ok()?.parse::<u16>().ok());
    let year = year.filter(|y| *y != 0)?;
    let month = Month::try_from(u8::try_from(month?).ok()?).ok()?;
    let day = u8::try_from(day?).ok()?;
    Date::from_calendar_date(year.into(), month, day).ok()?;
    let suffix = match (day % 100, day % 10) {
        (11..=13, _) => "th",
        (_, 1) => "st",
        (_, 2) => "nd",
        (_, 3) => "rd",
        _ => "th",
    };
    Some(format!("{month} {day}{suffix}, {}", year_words(year)))
}

/// Speak valid ISO and US calendar dates with English month names, ordinal
/// suffixes and spoken years. Unrecognized and invalid dates pass through.
pub async fn normalize_dates(mut text: String, _: String) -> Result<String, TextTransformError> {
    for (pattern, positions) in [(&*ISO, [1, 2, 3]), (&*US, [3, 1, 2])] {
        replace(&mut text, pattern, |captures: &Captures<'_, str>| {
            date(captures, positions).unwrap_or_else(|| captures[0].to_owned())
        })?;
    }
    Ok(text)
}
