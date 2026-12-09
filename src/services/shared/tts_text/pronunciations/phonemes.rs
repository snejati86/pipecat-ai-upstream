// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use std::sync::LazyLock;

use fancy_regex::Regex;
use unicode_normalization::UnicodeNormalization;

use super::{python_whitespace as whitespace, PronunciationProvider};

const VOWELS: &str = "aeiouyæɑɒɔəɚɛɜɝɪʊʌɐᵻɨʉɯɤøœɶɵɘɞ";
const TIE: char = '\u{0361}';
static NONSPACING_MARK: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"^\p{Mn}$").unwrap());

fn normalize(ipa: &str) -> String {
    let composed: String = ipa.trim_matches(whitespace).nfc().collect();
    let mut result = composed.as_str();
    for (left, right) in [('/', '/'), ('[', ']')] {
        if let Some(inner) = result
            .strip_prefix(left)
            .and_then(|s| s.strip_suffix(right))
        {
            result = inner;
            break;
        }
    }
    let mut result = result.to_owned();
    for (from, to) in [
        ("\u{035c}", "͡"),
        ("ʧ", "tʃ"),
        ("ʤ", "dʒ"),
        ("t͡ʃ", "tʃ"),
        ("d͡ʒ", "dʒ"),
        ("ʦ", "t͡s"),
        ("ʣ", "d͡z"),
        ("g", "ɡ"),
        ("'", "ˈ"),
        (":", "ː"),
        (".", ""),
    ] {
        result = result.replace(from, to);
    }
    result
        .split(whitespace)
        .filter(|w| !w.is_empty())
        .collect::<Vec<_>>()
        .join(" ")
}

fn modifier(ch: char) -> bool {
    matches!(ch, 'ː' | 'ˑ')
        || (!ch.is_ascii()
            && NONSPACING_MARK
                .is_match(&*ch.encode_utf8(&mut [0; 4]))
                .expect("Unicode character category"))
}

fn stress(phone: &str) -> bool {
    matches!(phone, "ˈ" | "ˌ")
}

fn phones(word: &str) -> Vec<String> {
    let normalized = normalize(word);
    let mut chars = normalized.chars().filter(|&ch| ch != ' ').peekable();
    let mut phones: Vec<String> = Vec::new();
    while let Some(first) = chars.next() {
        let mut phone = first.to_string();
        if stress(&phone) {
            phones.push(phone);
            continue;
        }
        let mut ahead = chars.clone();
        if ahead.next() == Some(TIE) && ahead.peek().is_some() {
            chars.next();
            phone.push(chars.next().unwrap());
        } else if let Some(&next) = chars.peek() {
            if matches!(
                (first, next),
                ('t', 'ʃ') | ('d', 'ʒ') | ('a', 'ɪ' | 'ʊ') | ('ɔ', 'ɪ') | ('o', 'ʊ') | ('e', 'ɪ')
            ) {
                phone.push(chars.next().unwrap());
            }
        }
        while let Some(ch) = chars.next_if(|&ch| modifier(ch)) {
            phone.push(ch);
        }
        if phone.chars().all(modifier) {
            if let Some(previous) = phones.last_mut().filter(|p| !stress(p)) {
                previous.push_str(&phone);
                continue;
            }
        }
        phones.push(phone);
    }
    phones
}

fn cartesia_block(word: &str) -> String {
    let mut reordered = Vec::new();
    let mut pending = None;
    for phone in phones(word) {
        if stress(&phone) {
            pending = Some(phone);
        } else {
            if phone.nfd().next().is_some_and(|ch| VOWELS.contains(ch)) {
                reordered.extend(pending.take());
            }
            reordered.push(phone);
        }
    }
    format!("<<{}>>", reordered.join("|"))
}

fn escape(text: &str, attribute: bool) -> String {
    let escaped = text
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;");
    if attribute {
        escaped.replace('"', "&quot;").replace('\'', "&#x27;")
    } else {
        escaped
    }
}

/// Format a written word or phrase and its IPA for the selected speech provider.
pub(super) fn format_ipa(provider: PronunciationProvider, word: &str, ipa: &str) -> Option<String> {
    let normalized = normalize(ipa);
    if normalized.is_empty() {
        return None;
    }
    let spoken = normalized.split(' ');
    let blocks: Vec<String> = match provider {
        PronunciationProvider::Cartesia => spoken.map(cartesia_block).collect(),
        PronunciationProvider::Plivo => spoken.map(|part| format!("{{{part}}}")).collect(),
        PronunciationProvider::ElevenLabs => {
            let mut words = word.split(whitespace).filter(|w| !w.is_empty());
            let mut blocks = Vec::new();
            for part in spoken {
                blocks.push(format!(
                    "<phoneme alphabet=\"ipa\" ph=\"{}\">{}</phoneme>",
                    escape(part, true),
                    escape(words.next()?, false)
                ));
            }
            if words.next().is_some() {
                return None;
            }
            blocks
        }
    };
    Some(blocks.join(" "))
}
