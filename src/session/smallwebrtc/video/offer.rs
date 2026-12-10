// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use webrtc::api::media_engine::MIME_TYPE_H264;
use webrtc::peer_connection::sdp::session_description::RTCSessionDescription;
use webrtc::rtp_transceiver::{
    rtp_codec::{RTCRtpCodecCapability, RTCRtpCodecParameters},
    RTCPFeedback,
};
use webrtc::sdp::description::{common::Attribute, media::MediaDescription};

use crate::session::smallwebrtc::SmallWebRtcError as Error;

#[derive(PartialEq)]
pub(super) struct VideoOffer {
    pub(super) parameters: RTCRtpCodecParameters,
    pub(super) can_receive: bool,
    pub(super) can_send: bool,
    pub(super) mid: String,
}

fn direction(attrs: &[Attribute]) -> Option<&str> {
    attrs
        .iter()
        .map(|a| a.key.as_str())
        .find(|k| matches!(*k, "sendrecv" | "sendonly" | "recvonly" | "inactive"))
}

// The camera decoder accepts SPS profile_idc 66. Preserve its offered baseline
// constraints and limit the negotiated level to the local encoder's level 3.1.
fn level_31(profile: &str) -> Option<String> {
    if profile.len() != 6 || !profile.bytes().all(|c| c.is_ascii_hexdigit()) {
        return None;
    }
    let id = u8::from_str_radix(&profile[..2], 16).ok()?;
    let flags = u8::from_str_radix(&profile[2..4], 16).ok()?;
    let level = u8::from_str_radix(&profile[4..], 16).ok()?;
    let baseline = id == 0x42 && flags & 0x0f == 0;
    (baseline && matches!(level, 31 | 32 | 40..=42 | 50..=52 | 60..=62))
        .then(|| format!("{}1f", &profile[..4]))
}

fn baseline_fmtp(fmtp: &str) -> Option<String> {
    let mut mode1 = false;
    let mut has_profile = false;
    let mut has_asymmetry = false;
    let mut parameters = Vec::new();
    for field in fmtp.split(';').map(str::trim) {
        let (key, value) = field.split_once('=')?;
        let value = value.trim();
        match key.trim().to_ascii_lowercase().as_str() {
            "packetization-mode" if !mode1 && value == "1" => {
                mode1 = true;
                parameters.push("packetization-mode=1".into());
            }
            "profile-level-id" if !has_profile => {
                has_profile = true;
                parameters.push(format!("profile-level-id={}", level_31(value)?));
            }
            "level-asymmetry-allowed" if !has_asymmetry && matches!(value, "0" | "1") => {
                has_asymmetry = true;
                parameters.push(format!("level-asymmetry-allowed={value}"));
            }
            "packetization-mode" | "profile-level-id" | "level-asymmetry-allowed" => return None,
            _ => {} // Sender parameter sets describe the remote encoder.
        }
    }
    (mode1 && has_profile).then(|| parameters.join(";"))
}

fn values<'a>(
    media: &'a MediaDescription,
    name: &'a str,
    pt: &'a str,
    wildcard: bool,
) -> impl Iterator<Item = &'a str> {
    media
        .attributes
        .iter()
        .filter(move |a| a.key == name)
        .filter_map(move |a| {
            let (format, value) = a.value.as_ref()?.split_once(char::is_whitespace)?;
            (format == pt || (wildcard && format == "*")).then(|| value.trim())
        })
}

fn select(media: &MediaDescription) -> Option<RTCRtpCodecParameters> {
    for pt in &media.media_name.formats {
        let Some(payload_type) = pt.parse::<u8>().ok().filter(|n| (96..=127).contains(n)) else {
            continue;
        };
        let mut maps = values(media, "rtpmap", pt, false);
        if !maps
            .next()
            .is_some_and(|v| v.eq_ignore_ascii_case("H264/90000"))
            || maps.next().is_some()
        {
            continue;
        }
        let mut formats = values(media, "fmtp", pt, false);
        let Some(fmtp) = formats.next().and_then(baseline_fmtp) else {
            continue;
        };
        if formats.next().is_some() {
            continue;
        }
        let mut rtcp_feedback = Vec::new();
        for value in values(media, "rtcp-fb", pt, true) {
            let mut fields = value.split_whitespace();
            let (Some(kind), Some(parameter), None) = (fields.next(), fields.next(), fields.next())
            else {
                continue;
            };
            let (typ, parameter) = (kind.to_ascii_lowercase(), parameter.to_ascii_lowercase());
            if matches!(
                (typ.as_str(), parameter.as_str()),
                ("nack", "pli") | ("ccm", "fir")
            ) {
                let fb = RTCPFeedback { typ, parameter };
                if !rtcp_feedback.contains(&fb) {
                    rtcp_feedback.push(fb);
                }
            }
        }
        return Some(RTCRtpCodecParameters {
            payload_type,
            capability: RTCRtpCodecCapability {
                mime_type: MIME_TYPE_H264.into(),
                clock_rate: 90_000,
                channels: 0,
                sdp_fmtp_line: fmtp,
                rtcp_feedback,
            },
            ..Default::default()
        });
    }
    None
}

pub(super) struct VideoOffers {
    pub(super) camera: Option<VideoOffer>,
    pub(super) screen: Option<VideoOffer>,
}

pub(super) fn from_offer(offer: &RTCSessionDescription) -> Result<VideoOffers, Error> {
    let sdp = offer.unmarshal()?;
    let default_direction = direction(&sdp.attributes).unwrap_or("sendrecv");
    let video = |media: &MediaDescription, allow_output: bool| -> Option<VideoOffer> {
        let dir = direction(&media.attributes).unwrap_or(default_direction);
        if dir == "inactive"
            || (media.media_name.port.value == 0 && !media.has_attribute("bundle-only"))
        {
            return None;
        }
        let can_receive = matches!(dir, "sendrecv" | "sendonly");
        let can_send = allow_output && matches!(dir, "sendrecv" | "recvonly");
        if !can_receive && !can_send {
            return None;
        }
        let mid = media
            .attribute("mid")
            .flatten()
            .filter(|s| !s.trim().is_empty())?;
        Some(VideoOffer {
            parameters: select(media)?,
            can_receive,
            can_send,
            mid: mid.to_owned(),
        })
    };
    // Pipecat's transceiver slots are microphone, camera, screen. The data
    // m-line has no RTP transceiver; inactive RTP sections still occupy a slot.
    let mut rtp = sdp
        .media_descriptions
        .iter()
        .filter(|m| matches!(m.media_name.media.as_str(), "audio" | "video"));
    let screen = match (rtp.next(), rtp.next(), rtp.next()) {
        (Some(audio), Some(camera), Some(screen))
            if audio.media_name.media == "audio"
                && camera.media_name.media == "video"
                && screen.media_name.media == "video" =>
        {
            video(screen, false)
        }
        _ => None,
    };
    // Retain support for camera-only layouts with a different audio ordering.
    let camera = sdp
        .media_descriptions
        .iter()
        .find(|m| m.media_name.media == "video")
        .and_then(|m| video(m, true));
    Ok(VideoOffers { camera, screen })
}

#[cfg(test)]
mod tests {
    use super::*;
    fn description(media: &str) -> RTCSessionDescription {
        RTCSessionDescription::offer(format!(
            "v=0\r\no=- 1 1 IN IP4 127.0.0.1\r\ns=-\r\nt=0 0\r\n{media}"
        ))
        .unwrap()
    }
    #[test]
    fn selects_only_first_active_camera_and_its_offered_feedback() {
        let offer=description("a=recvonly\r\nm=audio 0 UDP/TLS/RTP/SAVPF 0\r\na=mid:audio\r\nm=video 0 UDP/TLS/RTP/SAVPF 99 110\r\na=bundle-only\r\na=mid:camera\r\na=rtpmap:99 VP8/90000\r\na=rtpmap:110 H264/90000\r\na=fmtp:110 packetization-mode=1;profile-level-id=42e02a;sprop-parameter-sets=remote;level-asymmetry-allowed=0;sprop-level-parameter-sets=remote;vendor-param=remote\r\na=rtcp-fb:* nack pli\r\na=rtcp-fb:110 ccm fir\r\na=rtcp-fb:110 nack pli\r\na=rtcp-fb:99 goog-remb\r\n");
        let video = from_offer(&offer).unwrap().camera.unwrap();
        assert_eq!(video.mid, "camera");
        assert!(video.can_send && !video.can_receive);
        assert_eq!(video.parameters.payload_type, 110);
        assert_eq!(
            video.parameters.capability.sdp_fmtp_line,
            "packetization-mode=1;profile-level-id=42e01f;level-asymmetry-allowed=0"
        );
        assert_eq!(video.parameters.capability.rtcp_feedback.len(), 2);
    }
    #[test]
    fn inactive_or_declined_camera_does_not_promote_the_screen() {
        let mapping = "a=rtpmap:101 H264/90000\r\na=fmtp:101 packetization-mode=1;profile-level-id=42e01f\r\n";
        for (port, direction) in [(0, "sendrecv"), (9, "inactive")] {
            let sdp=format!("m=video {port} UDP/TLS/RTP/SAVPF 101\r\na=mid:camera\r\na={direction}\r\n{mapping}m=video 9 UDP/TLS/RTP/SAVPF 101\r\na=mid:screen\r\na=sendrecv\r\n{mapping}");
            assert!(from_offer(&description(&sdp)).unwrap().camera.is_none());
        }
    }

    #[test]
    fn screen_uses_third_transceiver_and_can_only_receive() {
        let mapping = "a=rtpmap:101 H264/90000\r\na=fmtp:101 packetization-mode=1;profile-level-id=42e01f\r\n";
        let prefix = format!("m=audio 9 UDP/TLS/RTP/SAVPF 0\r\na=mid:mic\r\nm=video 0 UDP/TLS/RTP/SAVPF 101\r\na=mid:cam\r\n{mapping}");
        for (direction, enabled) in [
            ("sendonly", true),
            ("sendrecv", true),
            ("recvonly", false),
            ("inactive", false),
        ] {
            let sdp=format!("{prefix}m=video 9 UDP/TLS/RTP/SAVPF 101\r\na=mid:share\r\na={direction}\r\n{mapping}");
            let offers = from_offer(&description(&sdp)).unwrap();
            assert!(offers.camera.is_none());
            assert_eq!(offers.screen.is_some(), enabled);
            if let Some(screen) = offers.screen {
                assert_eq!(screen.mid, "share");
                assert!(screen.can_receive && !screen.can_send);
            }
        }
    }
    #[test]
    fn rejects_unsupported_first_camera_and_unsupported_profiles() {
        let offer=description("m=video 9 UDP/TLS/RTP/SAVPF 100\r\na=mid:camera\r\na=rtpmap:100 VP8/90000\r\nm=video 9 UDP/TLS/RTP/SAVPF 101\r\na=mid:screen\r\na=rtpmap:101 H264/90000\r\na=fmtp:101 packetization-mode=1;profile-level-id=42001f\r\n");
        assert!(from_offer(&offer).unwrap().camera.is_none());
        for profile in [
            "64001f", "4d001f", "4d801f", "58c01f", "42001e", "000000", "42e0ff", "42e1ff",
        ] {
            assert!(
                baseline_fmtp(&format!("profile-level-id={profile};packetization-mode=1"))
                    .is_none()
            );
        }
        for profile in ["42001f", "42E01F"] {
            assert!(level_31(profile).is_some());
        }
        for fmtp in [
            "profile-level-id=42e01f",
            "packetization-mode=0;profile-level-id=42e01f",
            "packetization-mode=1;packetization-mode=0;profile-level-id=42e01f",
        ] {
            assert!(baseline_fmtp(fmtp).is_none());
        }
    }
}
