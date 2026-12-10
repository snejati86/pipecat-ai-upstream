// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! Media-level RFC 4568 SDES for a TLS-signaled RTP/SAVP call.

use std::collections::HashMap;

use base64::{engine::general_purpose::STANDARD, Engine};
use rand::{rngs::OsRng, TryRngCore};
use sdp::description::media::MediaDescription;
use webrtc_srtp::{
    context::Context, option::srtp_replay_protection, protection_profile::ProtectionProfile,
};

use super::SipError;

const SUITE: &str = "AES_CM_128_HMAC_SHA1_80";
const PROFILE: ProtectionProfile = ProtectionProfile::Aes128CmHmacSha1_80;
const KEY_LEN: usize = 16;
const MATERIAL_LEN: usize = KEY_LEN + 14;
const TAG_LEN: usize = 10;
type KeyAndSalt = [u8; MATERIAL_LEN];

// Avoid derived Debug on secrets and crypto contexts.
pub(super) struct SdesOffer {
    tag: String,
    peer_key: KeyAndSalt,
}

impl SdesOffer {
    pub(super) fn negotiate(media: &MediaDescription) -> Option<Self> {
        if media.media_name.protos != ["RTP", "SAVP"] {
            return None;
        }
        let offers = || {
            media
                .attributes
                .iter()
                .filter(|a| a.key == "crypto")
                .filter_map(|a| a.value.as_deref())
        };
        for value in offers() {
            let mut parts = value.split_ascii_whitespace();
            let (Some(tag), Some(SUITE), Some(key), None) =
                (parts.next(), parts.next(), parts.next(), parts.next())
            else {
                continue;
            };
            if tag.len() > 9 || tag.starts_with('0') || !tag.bytes().all(|b| b.is_ascii_digit()) {
                continue;
            }
            if offers()
                .filter(|v| v.split_ascii_whitespace().next() == Some(tag))
                .count()
                != 1
            {
                continue;
            }
            let Some(encoded) = key.strip_prefix("inline:") else {
                continue;
            };
            // Exactly one master key with no unimplemented lifetime/MKI or
            // optional parameters weakening encryption/authentication.
            if encoded.len() != 40 {
                continue;
            }
            let mut peer_key = [0; MATERIAL_LEN];
            if STANDARD.decode_slice(encoded, &mut peer_key).ok() == Some(MATERIAL_LEN) {
                return Some(Self {
                    tag: tag.into(),
                    peer_key,
                });
            }
        }
        None
    }

    /// Return the complete answer attribute and the two one-way media contexts.
    pub(super) fn answer(self) -> Result<(String, SrtpMedia), SipError> {
        let mut local_key = [0; MATERIAL_LEN];
        OsRng
            .try_fill_bytes(&mut local_key)
            .map_err(|_| SipError::Srtp("unable to generate local SRTP key"))?;
        let local_context = context(&local_key)?;
        Ok((
            format!(
                "a=crypto:{} {SUITE} inline:{}\r\n",
                self.tag,
                STANDARD.encode(local_key)
            ),
            SrtpMedia {
                inbound: SrtpReceiver {
                    key: self.peer_key,
                    sources: HashMap::new(),
                },
                outbound: SrtpSender(local_context),
            },
        ))
    }
}

pub(super) struct SrtpMedia {
    inbound: SrtpReceiver,
    outbound: SrtpSender,
}

impl SrtpMedia {
    pub(super) fn split(self) -> (SrtpReceiver, SrtpSender) {
        (self.inbound, self.outbound)
    }
}

pub(super) struct SrtpSender(Context);
pub(super) struct SrtpReceiver {
    key: KeyAndSalt,
    // Only authenticated sources acquire lasting replay/rollover state.
    sources: HashMap<u32, Context>,
}

fn context(key: &KeyAndSalt) -> Result<Context, SipError> {
    Context::new(
        &key[..KEY_LEN],
        &key[KEY_LEN..],
        PROFILE,
        Some(srtp_replay_protection(128)),
        None,
    )
    .map_err(|_| SipError::Srtp("SRTP operation failed"))
}

fn packet_source(packet: &[u8], auth_tag: usize) -> Result<u32, SipError> {
    // The SIP endpoint negotiates no RTP header extensions. The header and
    // its CSRC list remain in the clear and must fit before the SRTP tag.
    if packet.len() < 12 + auth_tag
        || packet[0] >> 6 != 2
        || packet[0] & 0x10 != 0
        || packet.len() < 12 + 4 * usize::from(packet[0] & 0xf) + auth_tag
    {
        return Err(SipError::Protocol("invalid SIP RTP header"));
    }
    Ok(u32::from_be_bytes([
        packet[8], packet[9], packet[10], packet[11],
    ]))
}

impl SrtpSender {
    pub(super) fn encrypt(&mut self, packet: &[u8]) -> Result<Vec<u8>, SipError> {
        packet_source(packet, 0)?;
        self.0
            .encrypt_rtp(packet)
            .map(|p| p.to_vec())
            .map_err(|_| SipError::Srtp("SRTP operation failed"))
    }
}

impl SrtpReceiver {
    pub(super) fn decrypt(&mut self, packet: &[u8]) -> Result<Vec<u8>, SipError> {
        let ssrc = packet_source(packet, TAG_LEN)?;
        let fail = |_| SipError::Protocol("invalid SRTP packet");
        if let Some(context) = self.sources.get_mut(&ssrc) {
            return context
                .decrypt_rtp(packet)
                .map(|p| p.to_vec())
                .map_err(fail);
        }
        let mut source = context(&self.key)?;
        let plaintext = source.decrypt_rtp(packet).map_err(fail)?;
        self.sources.insert(ssrc, source);
        Ok(plaintext.to_vec())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sdp::description::common::Attribute;

    fn media(lines: &[String]) -> MediaDescription {
        let mut m = MediaDescription::new_jsep_media_description("audio".into(), vec![]);
        m.media_name.protos = vec!["RTP".into(), "SAVP".into()];
        m.attributes = lines
            .iter()
            .map(|v| Attribute::new("crypto".into(), Some(v.clone())))
            .collect();
        m
    }

    fn offer(key: &[u8]) -> String {
        format!("7 {SUITE} inline:{}", STANDARD.encode(key))
    }

    #[test]
    fn negotiates_only_unambiguous_supported_inline_keying() {
        let valid = offer(&[1; MATERIAL_LEN]);
        let alternatives = media(&[
            valid.replace("7 AES_CM_128_HMAC_SHA1_80", "1 AES_CM_128_HMAC_SHA1_32"),
            valid.clone(),
        ]);
        assert_eq!(SdesOffer::negotiate(&alternatives).unwrap().tag, "7");
        for changed in [
            valid.replacen("7 ", "0 ", 1),
            valid.replace("inline:", "uri:"),
            offer(&[1; 16]),
            format!("{valid}|2^20"),
            format!("{valid} UNENCRYPTED_SRTP"),
            format!("{valid} UNAUTHENTICATED_SRTP"),
        ] {
            assert!(SdesOffer::negotiate(&media(&[changed])).is_none());
        }
        assert!(SdesOffer::negotiate(&media(&[valid.clone(), valid.clone()])).is_none());
        let mut plain = media(&[valid]);
        plain.media_name.protos[1] = "AVP".into();
        assert!(SdesOffer::negotiate(&plain).is_none());
    }

    #[test]
    fn independent_keys_authenticate_both_directions_and_reject_duplicates() {
        let remote_key = [37; MATERIAL_LEN];
        let (answer, mut local) = SdesOffer::negotiate(&media(&[offer(&remote_key)]))
            .unwrap()
            .answer()
            .unwrap();
        let text = answer
            .strip_prefix("a=crypto:")
            .unwrap()
            .strip_suffix("\r\n")
            .unwrap();
        let answer_offer = SdesOffer::negotiate(&media(&[text.into()])).unwrap();
        assert_eq!(answer_offer.tag, "7");
        assert_ne!(answer_offer.peer_key, remote_key);
        let mut remote_send = SrtpSender(context(&remote_key).unwrap());
        let mut remote_receive = SrtpReceiver {
            key: answer_offer.peer_key,
            sources: HashMap::new(),
        };
        let mut packet = vec![0x80, 0x80, 0xff, 0xff, 0, 0, 0, 1, 1, 2, 3, 4, 0xcc, 0xff];
        for seq in [65535u16, 0, 1] {
            packet[2..4].copy_from_slice(&seq.to_be_bytes());
            let protected = remote_send.encrypt(&packet).unwrap();
            assert_eq!(protected.len(), packet.len() + TAG_LEN);
            let mut altered = protected.clone();
            altered[8] ^= 0xff;
            assert!(local.inbound.decrypt(&altered).is_err());
            assert!(!local
                .inbound
                .sources
                .contains_key(&u32::from_be_bytes([0xfe, 2, 3, 4])));
            assert_eq!(local.inbound.decrypt(&protected).unwrap(), packet);
            assert!(local.inbound.decrypt(&protected).is_err());
            let outgoing = local.outbound.encrypt(&packet).unwrap();
            assert_ne!(outgoing, protected);
            assert_eq!(remote_receive.decrypt(&outgoing).unwrap(), packet);
        }
    }
}
