// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use hang::catalog::{AudioCodec, AudioConfig};
use moq_audio::decode::{Config, Decoder};
use webrtc::api::media_engine::{MIME_TYPE_OPUS, MIME_TYPE_PCMU};
use webrtc::peer_connection::sdp::session_description::RTCSessionDescription;
use webrtc::rtp_transceiver::rtp_codec::{RTCRtpCodecCapability, RTCRtpCodecParameters};
use webrtc::sdp::description::{common::Attribute, media::MediaDescription};
use webrtc::Error;

use crate::audio::codec::ulaw_to_pcm;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Codec {
    Opus,
    Pcmu,
}

impl Codec {
    pub(super) fn rate(self) -> u32 {
        match self {
            Self::Opus => 48_000,
            Self::Pcmu => 8000,
        }
    }

    pub(super) fn from_offer(
        offer: &RTCSessionDescription,
    ) -> Result<(Self, RTCRtpCodecParameters), Error> {
        Self::select(offer, None)?.ok_or_else(|| {
            Error::new("SDP offer has no active audio with Opus/48000/2 or static PCMU".into())
        })
    }

    pub(super) fn offered_with(
        self,
        offer: &RTCSessionDescription,
        payload_type: u8,
    ) -> Result<bool, Error> {
        Ok(Self::select(offer, Some((self, payload_type)))?.is_some())
    }

    fn select(
        offer: &RTCSessionDescription,
        required: Option<(Self, u8)>,
    ) -> Result<Option<(Self, RTCRtpCodecParameters)>, Error> {
        let parsed = offer.unmarshal()?;
        let session_direction = direction(&parsed.attributes).unwrap_or("sendrecv");
        let mut one_way = None;
        for media in &parsed.media_descriptions {
            let direction = direction(&media.attributes).unwrap_or(session_direction);
            if media.media_name.media != "audio"
                || (media.media_name.port.value == 0 && media.attribute("bundle-only").is_none())
                || direction == "inactive"
            {
                continue;
            }
            for format in &media.media_name.formats {
                let Ok(payload_type) = format.parse::<u8>() else {
                    continue;
                };
                let encoding = rtpmap(media, format);
                let codec = match payload_type {
                    0 if encoding.is_none_or(|value| {
                        value.eq_ignore_ascii_case("PCMU/8000")
                            || value.eq_ignore_ascii_case("PCMU/8000/1")
                    }) =>
                    {
                        Self::Pcmu
                    }
                    96..=127
                        if encoding
                            .is_some_and(|value| value.eq_ignore_ascii_case("opus/48000/2")) =>
                    {
                        Self::Opus
                    }
                    _ => continue,
                };
                if required.is_some_and(|pair| pair != (codec, payload_type)) {
                    continue;
                }
                let (mime, channels) = match codec {
                    Self::Opus => (MIME_TYPE_OPUS, 2),
                    Self::Pcmu => (MIME_TYPE_PCMU, 0),
                };
                let capability = RTCRtpCodecCapability {
                    mime_type: mime.into(),
                    clock_rate: codec.rate(),
                    channels,
                    ..Default::default()
                };
                let choice = (
                    codec,
                    RTCRtpCodecParameters {
                        capability,
                        payload_type,
                        ..Default::default()
                    },
                );
                if direction == "sendrecv" {
                    return Ok(Some(choice));
                }
                one_way.get_or_insert(choice);
                break;
            }
        }
        Ok(one_way)
    }
}

fn direction(attributes: &[Attribute]) -> Option<&str> {
    attributes
        .iter()
        .map(|attribute| attribute.key.as_str())
        .find(|key| matches!(*key, "sendrecv" | "recvonly" | "sendonly" | "inactive"))
}

fn rtpmap<'a>(media: &'a MediaDescription, format: &str) -> Option<&'a str> {
    media
        .attributes
        .iter()
        .filter(|attr| attr.key == "rtpmap")
        .filter_map(|attr| attr.value.as_deref())
        .find_map(|value| {
            let mut fields = value.split_whitespace();
            (fields.next() == Some(format)).then(|| fields.next().unwrap_or(""))
        })
}

/// webrtc-rs skips static PT 0 if its optional rtpmap is absent. Supply the
/// implicit RFC 3551 mapping before passing the description to the peer.
pub(super) fn parse_offer(sdp: String) -> Result<RTCSessionDescription, Error> {
    let offer = RTCSessionDescription::offer(sdp)?;
    let mut parsed = offer.unmarshal()?;
    let mut changed = false;
    for media in &mut parsed.media_descriptions {
        if media.media_name.media == "audio"
            && media.media_name.formats.iter().any(|format| format == "0")
            && rtpmap(media, "0").is_none()
        {
            media
                .attributes
                .push(Attribute::new("rtpmap".into(), Some("0 PCMU/8000".into())));
            changed = true;
        }
    }
    if changed {
        RTCSessionDescription::offer(parsed.marshal())
    } else {
        Ok(offer)
    }
}

pub(super) enum InputDecoder {
    Opus(Decoder),
    Pcmu,
}

impl InputDecoder {
    pub(super) fn new(codec: Codec) -> Result<Self, Error> {
        match codec {
            Codec::Pcmu => Ok(Self::Pcmu),
            Codec::Opus => {
                // RTP signals two channels for Opus even when the stream is mono.
                // libopus decodes either stream to the pipeline's mono layout.
                let config = AudioConfig::new(AudioCodec::Opus, codec.rate(), 1);
                let decoder = Decoder::new(&config, &Config::default())
                    .map_err(|err| Error::new(format!("open Opus decoder: {err}")))?;
                Ok(Self::Opus(decoder))
            }
        }
    }

    pub(super) fn decode(&mut self, packet: &[u8]) -> Result<Vec<u8>, Error> {
        match self {
            Self::Pcmu => Ok(ulaw_to_pcm(packet)),
            Self::Opus(decoder) => {
                let decoded = decoder
                    .decode(packet)
                    .map_err(|err| Error::new(format!("decode Opus: {err}")))?;
                Ok(decoded
                    .samples
                    .iter()
                    .flat_map(|sample| ((sample * 32768.0).round() as i16).to_le_bytes())
                    .collect())
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn offer(sections: &str) -> RTCSessionDescription {
        parse_offer(format!(
            "v=0\r\no=- 1 1 IN IP4 127.0.0.1\r\ns=-\r\nt=0 0\r\n{sections}"
        ))
        .unwrap()
    }

    #[test]
    fn respects_offered_payload_order_and_dynamic_opus_type() {
        for (formats, expected, pt) in [("120 0", Codec::Opus, 120), ("0 120", Codec::Pcmu, 0)] {
            let offer = offer(&format!(
                "m=audio 9 UDP/TLS/RTP/SAVPF {formats}\r\na=rtpmap:120 OpUs/48000/2\r\n"
            ));
            assert!(offer.sdp.contains("a=rtpmap:0 PCMU/8000\r\n"));
            let (codec, parameters) = Codec::from_offer(&offer).unwrap();
            assert_eq!((codec, parameters.payload_type), (expected, pt));
        }
    }

    #[test]
    fn reoffer_accepts_reordered_codecs_and_requires_the_active_payload() {
        let offer = offer("m=audio 9 UDP/TLS/RTP/SAVPF 0 120\r\na=rtpmap:120 opus/48000/2\r\n");
        assert!(Codec::Opus.offered_with(&offer, 120).unwrap());
        assert!(!Codec::Opus.offered_with(&offer, 111).unwrap());
        assert!(Codec::Pcmu.offered_with(&offer, 0).unwrap());
    }

    #[test]
    fn uses_direction_inheritance_and_only_current_media_mappings() {
        let offer = offer(
            "a=recvonly\r\n\
             m=audio 9 UDP/TLS/RTP/SAVPF 0\r\n\
             m=audio 0 UDP/TLS/RTP/SAVPF 0\r\na=sendrecv\r\n\
             m=video 9 UDP/TLS/RTP/SAVPF 122\r\na=rtpmap:122 opus/48000/2\r\n\
             m=audio 9 UDP/TLS/RTP/SAVPF 122 0 101\r\na=sendrecv\r\n\
             a=rtpmap:0 PCMA/8000\r\na=rtpmap:101 opus/48000/2\r\n",
        );
        let (codec, parameters) = Codec::from_offer(&offer).unwrap();
        assert_eq!((codec, parameters.payload_type), (Codec::Opus, 101));
        assert!(!offer
            .sdp
            .contains("a=rtpmap:0 PCMA/8000\r\na=rtpmap:0 PCMU/8000"));
    }

    #[test]
    fn uses_active_one_way_audio_when_no_two_way_codec_is_supported() {
        for direction in ["sendonly", "recvonly"] {
            let offer = offer(&format!(
                "a={direction}\r\n\
                 m=audio 9 UDP/TLS/RTP/SAVPF 8\r\na=sendrecv\r\na=rtpmap:8 PCMA/8000\r\n\
                 m=audio 9 UDP/TLS/RTP/SAVPF 0\r\n"
            ));
            let (codec, parameters) = Codec::from_offer(&offer).unwrap();
            assert_eq!((codec, parameters.payload_type), (Codec::Pcmu, 0));
        }
    }

    #[test]
    fn refuses_inactive_and_disabled_one_way_audio() {
        let offer = offer(
            "m=audio 9 UDP/TLS/RTP/SAVPF 0\r\na=inactive\r\n\
             m=audio 0 UDP/TLS/RTP/SAVPF 0\r\na=sendonly\r\n",
        );
        assert!(Codec::from_offer(&offer).is_err());
    }

    #[test]
    fn rejects_unusable_clock_rate_or_channels() {
        let offer = offer(
            "m=audio 9 UDP/TLS/RTP/SAVPF 100 101 0\r\na=rtpmap:100 opus/16000/2\r\n\
             a=rtpmap:101 opus/48000/1\r\na=rtpmap:0 PCMU/8000/2\r\n",
        );
        assert!(Codec::from_offer(&offer).is_err());
    }

    #[test]
    fn decodes_twenty_milliseconds_of_opus_silence_to_mono_pcm16() {
        let mut decoder = InputDecoder::new(Codec::Opus).unwrap();
        let pcm = decoder.decode(&[0xf8, 0xff, 0xfe]).unwrap();
        assert_eq!(pcm.len(), 960 * 2);
        assert!(pcm
            .as_chunks::<2>()
            .0
            .iter()
            .all(|bytes| i16::from_le_bytes(*bytes).unsigned_abs() < 16));
    }

    #[test]
    fn decodes_pcmu_as_little_endian_pcm16() {
        let mut decoder = InputDecoder::new(Codec::Pcmu).unwrap();
        let pcm = decoder.decode(&[0xff, 0x80, 0x00]).unwrap();
        assert_eq!(pcm, [0i16, 32124, -32124].map(i16::to_le_bytes).concat());
    }
}
