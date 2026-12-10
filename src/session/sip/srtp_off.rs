// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! The SRTP interface of a build without `sip-srtp`. No session description
//! negotiates SDES there, so none of these types has a value.

use sdp::description::media::MediaDescription;

use super::SipError;

pub(super) enum SdesOffer {}

impl SdesOffer {
    pub(super) fn negotiate(_media: &MediaDescription) -> Option<Self> {
        None
    }

    pub(super) fn answer(self) -> Result<(String, SrtpMedia), SipError> {
        match self {}
    }
}

pub(super) enum SrtpMedia {}

impl SrtpMedia {
    pub(super) fn split(self) -> (SrtpReceiver, SrtpSender) {
        match self {}
    }
}

pub(super) enum SrtpSender {}

impl SrtpSender {
    pub(super) fn encrypt(&mut self, _packet: &[u8]) -> Result<Vec<u8>, SipError> {
        match *self {}
    }
}

pub(super) enum SrtpReceiver {}

impl SrtpReceiver {
    pub(super) fn decrypt(&mut self, _packet: &[u8]) -> Result<Vec<u8>, SipError> {
        match *self {}
    }
}
