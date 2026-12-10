// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use sdp::description::{common::Attribute, media::MediaDescription};

use crate::audio::codec::{alaw_to_pcm, pcm_to_alaw, pcm_to_ulaw, ulaw_to_pcm};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum AudioFormat {
    Pcmu(u8),
    Pcma(u8),
}

impl Default for AudioFormat {
    fn default() -> Self {
        Self::Pcmu(0)
    }
}

impl AudioFormat {
    /// Use the first offered G.711 format. Static RTP types 0 and 8 have a
    /// defined mapping without rtpmap. Dynamic payloads require a mapping.
    pub(super) fn negotiate(audio: &MediaDescription, session: &[Attribute]) -> Option<Self> {
        audio.media_name.formats.iter().find_map(|format| {
            let payload = format.parse().ok()?;
            let mut selected = match payload {
                0 => Some(Self::Pcmu(0)),
                8 => Some(Self::Pcma(8)),
                96..=127 => None,
                _ => return None,
            };
            for attribute in session
                .iter()
                .chain(&audio.attributes)
                .filter(|attr| attr.key == "rtpmap")
            {
                let mut fields = attribute
                    .value
                    .as_deref()
                    .unwrap_or_default()
                    .split_ascii_whitespace();
                if fields.next() != Some(format.as_str()) {
                    continue;
                }
                let encoding = fields.next()?;
                let mapped = if encoding.eq_ignore_ascii_case("PCMU/8000")
                    || encoding.eq_ignore_ascii_case("PCMU/8000/1")
                {
                    Self::Pcmu(payload)
                } else if encoding.eq_ignore_ascii_case("PCMA/8000")
                    || encoding.eq_ignore_ascii_case("PCMA/8000/1")
                {
                    Self::Pcma(payload)
                } else {
                    return None;
                };
                if fields.next().is_some() || selected.is_some_and(|previous| previous != mapped) {
                    return None;
                }
                selected = Some(mapped);
            }
            selected
        })
    }

    pub(super) fn payload_type(self) -> u8 {
        match self {
            Self::Pcmu(pt) | Self::Pcma(pt) => pt,
        }
    }

    pub(super) fn name(self) -> &'static str {
        match self {
            Self::Pcmu(_) => "PCMU",
            Self::Pcma(_) => "PCMA",
        }
    }

    pub(super) fn silence(self) -> u8 {
        match self {
            Self::Pcmu(_) => 0xff,
            Self::Pcma(_) => 0xd5,
        }
    }

    pub(super) fn encode(self, pcm: &[u8]) -> Option<Vec<u8>> {
        match self {
            Self::Pcmu(_) => pcm_to_ulaw(pcm),
            Self::Pcma(_) => pcm_to_alaw(pcm),
        }
    }

    pub(super) fn decode(self, payload: &[u8]) -> Vec<u8> {
        match self {
            Self::Pcmu(_) => ulaw_to_pcm(payload),
            Self::Pcma(_) => alaw_to_pcm(payload),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sdp::description::session::SessionDescription;
    use std::io::Cursor;

    fn choose(formats: &str, attributes: &str) -> Option<AudioFormat> {
        let text = format!("v=0\r\no=test 1 1 IN IP4 127.0.0.1\r\ns=test\r\nt=0 0\r\nm=audio 1234 RTP/AVP {formats}\r\n{attributes}");
        let offer = SessionDescription::unmarshal(&mut Cursor::new(text)).unwrap();
        AudioFormat::negotiate(&offer.media_descriptions[0], &offer.attributes)
    }

    #[test]
    fn selects_first_supported_static_or_explicit_dynamic_g711_format() {
        assert_eq!(choose("8 0", ""), Some(AudioFormat::Pcma(8)));
        assert_eq!(choose("0 8", ""), Some(AudioFormat::Pcmu(0)));
        assert_eq!(
            choose(
                "111 99 0",
                "a=rtpmap:111 opus/48000/2\r\na=rtpmap:99 pcma/8000/1\r\n"
            ),
            Some(AudioFormat::Pcma(99))
        );
        assert_eq!(
            choose("99 0", "a=rtpmap:99 pcmu/8000\r\n"),
            Some(AudioFormat::Pcmu(99))
        );
    }

    #[test]
    fn skips_unmapped_conflicting_or_unsupported_payloads() {
        assert_eq!(choose("99 8", ""), Some(AudioFormat::Pcma(8)));
        assert_eq!(
            choose("8 0", "a=rtpmap:8 PCMU/8000\r\n"),
            Some(AudioFormat::Pcmu(0))
        );
        assert_eq!(choose("8", "a=rtpmap:8 PCMA/8000/2\r\n"), None);
        assert_eq!(
            choose(
                "99",
                "a=rtpmap:99 PCMA/8000\r\na=rtpmap:99 telephone-event/8000\r\n"
            ),
            None
        );
    }
}
