// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! The video interface of an audio-only build. Offered video is left for the
//! WebRTC stack to decline, nothing is received and image frames are not carried.

use std::sync::{Arc, Weak};

use webrtc::api::media_engine::MediaEngine;
use webrtc::peer_connection::{sdp::session_description::RTCSessionDescription, RTCPeerConnection};
use webrtc::track::track_remote::TrackRemote;

use super::{PeerSession, SmallWebRtcError as Error, Tasks};
use crate::frames::{FrameEnum, ImageRawData};
use crate::processors::Processor;
use crate::session::rtvi::BotCapabilities;

#[derive(Default)]
pub(super) struct CapturePolicy;

#[derive(Clone)]
pub(super) struct Video;

impl Video {
    pub(super) fn negotiate(
        _offer: &RTCSessionDescription,
        _media: &mut MediaEngine,
        _policy: &Arc<CapturePolicy>,
        _tasks: &Tasks,
    ) -> Result<Self, Error> {
        Ok(Self)
    }

    pub(super) fn validate_reoffer(&self, _offer: &RTCSessionDescription) -> Result<(), Error> {
        Ok(())
    }

    pub(super) async fn attach(
        &self,
        _pc: &RTCPeerConnection,
        _tasks: &Tasks,
    ) -> Result<(), Error> {
        Ok(())
    }

    pub(super) async fn set_directions(&self, _pc: &RTCPeerConnection) -> Result<(), Error> {
        Ok(())
    }

    pub(super) fn clear_requests(&self) {}

    pub(super) fn track_status(&self, _message: &serde_json::Value) -> Vec<FrameEnum> {
        Vec::new()
    }

    pub(super) fn receive(
        &self,
        _remote: Arc<TrackRemote>,
        _mid: Option<&str>,
        _pc: Weak<RTCPeerConnection>,
        _user_id: String,
        _tasks: &Tasks,
    ) {
    }

    pub(super) async fn recv(&self) -> Option<FrameEnum> {
        std::future::pending().await
    }

    pub(super) fn send(&self, _image: ImageRawData) -> Result<bool, Error> {
        Ok(false)
    }

    /// No video direction is available without the `smallwebrtc-video` feature.
    pub(super) fn advertise(
        &self,
        capabilities: &mut BotCapabilities,
        _policy: (bool, bool, bool),
    ) {
        capabilities.video_in = Some(false);
        capabilities.video_out = Some(false);
        capabilities.screen_in = Some(false);
    }
}

/// The offer an answer responds to. No part of it is needed without video.
pub(super) struct Offered;

pub(super) fn offered(_offer: &RTCSessionDescription) -> Result<Offered, Error> {
    Ok(Offered)
}

pub(super) fn answer_sdp(
    _offered: &Offered,
    answer: RTCSessionDescription,
) -> Result<String, Error> {
    Ok(answer.sdp)
}

pub(super) fn image_requests(_session: &Arc<PeerSession>) -> Option<Box<dyn Processor>> {
    None
}
