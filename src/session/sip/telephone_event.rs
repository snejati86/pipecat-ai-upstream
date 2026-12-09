// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use sdp::description::media::MediaDescription;
use tokio::sync::mpsc;

use crate::frames::KeypadEntry;

const KEYS: [KeypadEntry; 12] = [
    KeypadEntry::Zero,
    KeypadEntry::One,
    KeypadEntry::Two,
    KeypadEntry::Three,
    KeypadEntry::Four,
    KeypadEntry::Five,
    KeypadEntry::Six,
    KeypadEntry::Seven,
    KeypadEntry::Eight,
    KeypadEntry::Nine,
    KeypadEntry::Star,
    KeypadEntry::Pound,
];

#[derive(Clone, Copy)]
pub(super) struct TelephoneEvents {
    pub payload_type: u8,
    keys: u16,
}

impl TelephoneEvents {
    pub(super) fn offer() -> Self {
        Self {
            payload_type: 101,
            keys: (1 << KEYS.len()) - 1,
        }
    }

    pub fn negotiate(audio: &MediaDescription) -> Option<Self> {
        audio.media_name.formats.iter().find_map(|format| {
            let payload_type: u8 = format.parse().ok()?;
            if !(96..=127).contains(&payload_type) {
                return None;
            }
            let attribute = |key| {
                audio
                    .attributes
                    .iter()
                    .filter(|attribute| attribute.key == key)
                    .filter_map(|attribute| attribute.value.as_deref())
                    .find_map(|value| {
                        let mut fields = value.trim().splitn(2, char::is_whitespace);
                        (fields.next() == Some(format.as_str()))
                            .then(|| fields.next().unwrap_or_default().trim())
                    })
            };
            let encoding = attribute("rtpmap")?;
            if !encoding.eq_ignore_ascii_case("telephone-event/8000")
                && !encoding.eq_ignore_ascii_case("telephone-event/8000/1")
            {
                return None;
            }
            // RFC 4733 defines 0–15 as the default event set without fmtp.
            let mut keys = 0u16;
            for range in attribute("fmtp").unwrap_or("0-15").split(',') {
                let range = range.trim();
                let (first, last) = range.split_once('-').unwrap_or((range, range));
                let (first, last) = (first.parse::<u8>().ok()?, last.parse::<u8>().ok()?);
                if first > last {
                    return None;
                }
                for key in first..=last.min(11) {
                    keys |= 1 << key;
                }
            }
            (keys != 0).then_some(Self { payload_type, keys })
        })
    }

    pub fn attributes(self) -> String {
        let pt = self.payload_type;
        let events = (0..12)
            .filter(|key| self.keys & (1 << key) != 0)
            .map(|key| key.to_string())
            .collect::<Vec<_>>()
            .join(",");
        format!("a=rtpmap:{pt} telephone-event/8000\r\na=fmtp:{pt} {events}\r\n")
    }

    pub fn event_for(self, button: KeypadEntry) -> Option<u8> {
        let event = KEYS.iter().position(|key| *key == button)? as u8;
        (self.keys & (1 << event) != 0).then_some(event)
    }

    pub fn keypad(self, event: u8) -> Option<KeypadEntry> {
        let key = KEYS.get(usize::from(event))?;
        (self.keys & (1 << event) != 0).then_some(*key)
    }
}

/// RFC 4733 reports advance on the same 20 ms clock as PCMU. The event's RTP
/// timestamp stays at its start, including the two retransmissions of its end.
pub(super) struct EventPacer {
    pub payload_type: u8,
    queue: mpsc::Receiver<u8>,
    active: Option<Press>,
    gap: bool,
}

struct Press {
    digit: u8,
    timestamp: u32,
    reports: u8,
}

pub(super) struct EventReport {
    pub timestamp: u32,
    pub marker: bool,
    pub payload: [u8; 4],
}

impl EventPacer {
    pub fn new(payload_type: u8, queue: mpsc::Receiver<u8>) -> Self {
        Self {
            payload_type,
            queue,
            active: None,
            gap: false,
        }
    }

    pub fn drained(&self) -> bool {
        self.queue.is_closed() && self.queue.is_empty() && self.active.is_none()
    }

    pub fn next(&mut self, timestamp: u32, samples: u16) -> Option<EventReport> {
        if std::mem::take(&mut self.gap) {
            return None;
        }
        if self.active.is_none() {
            self.active = Some(Press {
                digit: self.queue.try_recv().ok()?,
                timestamp,
                reports: 0,
            });
        }
        let press = self.active.as_mut()?;
        press.reports += 1;
        // Hold each digit for 100 ms. Repeating its end on two more ticks,
        // then leaving one audio-only tick, provides a 60 ms interdigit gap.
        let ending = press.reports >= 5;
        let duration = u16::from(press.reports.min(5)) * samples;
        let [high, low] = duration.to_be_bytes();
        let report = EventReport {
            timestamp: press.timestamp,
            marker: press.reports == 1,
            payload: [press.digit, if ending { 0x8a } else { 0x0a }, high, low],
        };
        if press.reports == 7 {
            self.active = None;
            self.gap = true;
        }
        Some(report)
    }
}
