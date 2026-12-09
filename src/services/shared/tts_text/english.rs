// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use std::sync::LazyLock;

use fancy_regex::Regex;

static DECIMAL: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"^\d$").unwrap());

pub(super) fn digits(input: &str) -> Result<String, String> {
    let mut out = String::with_capacity(input.len());
    for ch in input.chars().filter(|ch| *ch != ',') {
        if ch.is_ascii_digit() {
            out.push(ch);
        } else {
            // Unicode decimal sets consist of contiguous groups of ten code points.
            let mut start = ch as u32;
            let mut buf = [0; 4];
            while let Some(prev) = char::from_u32(start - 1) {
                if !DECIMAL
                    .is_match(&*prev.encode_utf8(&mut buf))
                    .map_err(|e| e.to_string())?
                {
                    break;
                }
                start -= 1;
            }
            out.push((b'0' + ((ch as u32 - start) % 10) as u8) as char);
        }
    }
    Ok(out)
}

pub(super) const SMALL: [&str; 20] = [
    "zero",
    "one",
    "two",
    "three",
    "four",
    "five",
    "six",
    "seven",
    "eight",
    "nine",
    "ten",
    "eleven",
    "twelve",
    "thirteen",
    "fourteen",
    "fifteen",
    "sixteen",
    "seventeen",
    "eighteen",
    "nineteen",
];
const TENS: [&str; 10] = [
    "", "", "twenty", "thirty", "forty", "fifty", "sixty", "seventy", "eighty", "ninety",
];
pub(super) const SCALE: [&str; 13] = [
    "",
    "thousand",
    "million",
    "billion",
    "trillion",
    "quadrillion",
    "quintillion",
    "sextillion",
    "septillion",
    "octillion",
    "nonillion",
    "decillion",
    "undecillion",
];

fn group(n: usize) -> String {
    match n {
        0..20 => SMALL[n].into(),
        20..100 if n.is_multiple_of(10) => TENS[n / 10].into(),
        20..100 => format!("{}-{}", TENS[n / 10], SMALL[n % 10]),
        _ if n.is_multiple_of(100) => format!("{} hundred", SMALL[n / 100]),
        _ => format!("{} hundred and {}", SMALL[n / 100], group(n % 100)),
    }
}

pub(super) fn cardinal(mut n: u128) -> String {
    if n == 0 {
        return "zero".into();
    }
    let mut groups = Vec::new();
    while n > 0 {
        groups.push((n % 1000) as usize);
        n /= 1000;
    }
    let mut result = String::new();
    for (scale, &value) in groups.iter().enumerate().rev().filter(|(_, v)| **v > 0) {
        if !result.is_empty() {
            result.push_str(if scale == 0 && value < 100 {
                " and "
            } else {
                ", "
            });
        }
        result.push_str(&group(value));
        if scale != 0 {
            result.push(' ');
            result.push_str(SCALE[scale]);
        }
    }
    result
}
