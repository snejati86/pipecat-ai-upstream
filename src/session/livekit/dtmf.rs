// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use ::livekit::prelude::SipDTMF;

use crate::frames::KeypadEntry;

// LiveKit and Pipecat use RFC 4733 codes 0 through 11 for these keypad digits.
const DIGITS: [(KeypadEntry, &str); 12] = [
    (KeypadEntry::Zero, "0"),
    (KeypadEntry::One, "1"),
    (KeypadEntry::Two, "2"),
    (KeypadEntry::Three, "3"),
    (KeypadEntry::Four, "4"),
    (KeypadEntry::Five, "5"),
    (KeypadEntry::Six, "6"),
    (KeypadEntry::Seven, "7"),
    (KeypadEntry::Eight, "8"),
    (KeypadEntry::Nine, "9"),
    (KeypadEntry::Star, "*"),
    (KeypadEntry::Pound, "#"),
];

pub(super) fn parse(digit: &str) -> Option<KeypadEntry> {
    DIGITS
        .iter()
        .find_map(|&(button, value)| (value == digit).then_some(button))
}

pub(super) fn event(button: KeypadEntry) -> Option<SipDTMF> {
    let code = DIGITS.iter().position(|(key, _)| *key == button)?;
    Some(SipDTMF {
        code: code as u32,
        digit: DIGITS[code].1.into(),
        ..Default::default()
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn inbound_digits_and_outbound_rfc_codes_match_livekit() {
        for (code, digit) in "0123456789*#".chars().enumerate() {
            let text = digit.to_string();
            let pkt = event(parse(&text).unwrap()).unwrap();
            assert_eq!(pkt.code, code as u32);
            assert_eq!(pkt.digit, text);
            assert!(pkt.destination_identities.is_empty());
        }
        for invalid in ["", "A", "12", " ", "＋"] {
            assert_eq!(parse(invalid), None);
        }
    }
}
