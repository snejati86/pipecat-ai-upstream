// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use std::collections::VecDeque;
use std::sync::{atomic::Ordering, Arc, Mutex};

use std::time::Instant;

use tokio::sync::mpsc;
use webrtc::peer_connection::peer_connection_state::RTCPeerConnectionState;

use super::super::PeerSession;
use crate::frames::{ErrorFrame, Frame, FrameEnum, UserImageRawFrame, UserImageRequestFrame};
use crate::processors::{FrameDirection, Processor, ProcessorContext};
use crate::session::video_sampling::{
    FrameSchedule, VideoInputMode, VideoSource as SmallWebRtcVideoSource,
};

#[derive(Default)]
pub(in crate::session::smallwebrtc) struct CapturePolicy {
    camera: Mutex<VideoInputMode>,
    screen: Mutex<VideoInputMode>,
}

impl CapturePolicy {
    fn mode(&self, source: SmallWebRtcVideoSource) -> &Mutex<VideoInputMode> {
        match source {
            SmallWebRtcVideoSource::Camera => &self.camera,
            SmallWebRtcVideoSource::Screen => &self.screen,
        }
    }

    pub(in crate::session::smallwebrtc) fn set_mode(
        &self,
        source: SmallWebRtcVideoSource,
        mode: VideoInputMode,
    ) {
        *self.mode(source).lock().unwrap() = mode;
    }
}

#[derive(Default)]
struct Pending {
    schedule: FrameSchedule,
    generation: u64,
    disabled: bool,
    stopped: bool,
    queue: VecDeque<UserImageRequestFrame>,
}

pub(super) struct Capture {
    source: SmallWebRtcVideoSource,
    policy: Arc<CapturePolicy>,
    images: mpsc::Sender<FrameEnum>,
    pending: Mutex<Pending>,
}

impl Capture {
    pub(super) fn new(
        source: SmallWebRtcVideoSource,
        policy: Arc<CapturePolicy>,
        images: mpsc::Sender<FrameEnum>,
    ) -> Self {
        Self {
            source,
            policy,
            images,
            pending: Mutex::new(Pending::default()),
        }
    }

    // Start accepting decoded frames from the current SSRC. Superseded readers
    // cannot deliver images or cancel requests for its replacement.
    pub(super) fn stream(self: &Arc<Self>) -> CaptureStream {
        let mut pending = self.pending.lock().unwrap();
        pending.generation = pending.generation.wrapping_add(1);
        pending.stopped = false;
        CaptureStream {
            capture: self.clone(),
            generation: pending.generation,
        }
    }

    pub(super) fn request_only(&self) -> bool {
        *self.policy.mode(self.source).lock().unwrap() == VideoInputMode::OnRequest
    }

    pub(super) fn clear(&self) {
        self.pending.lock().unwrap().queue.clear();
    }

    pub(super) fn enabled(&self) -> bool {
        !self.pending.lock().unwrap().disabled
    }

    pub(super) fn set_enabled(&self, enabled: bool) -> VecDeque<UserImageRequestFrame> {
        let mut pending = self.pending.lock().unwrap();
        pending.disabled = !enabled;
        if enabled {
            VecDeque::new()
        } else {
            std::mem::take(&mut pending.queue)
        }
    }

    pub(super) fn request(&self, request: UserImageRequestFrame) -> Result<(), RequestRefused> {
        let mut pending = self.pending.lock().unwrap();
        if pending.disabled {
            return Err(RequestRefused::SourceOff);
        }
        if pending.stopped {
            return Err(RequestRefused::SourceStopped);
        }
        if pending.queue.len() >= 64 {
            return Err(RequestRefused::TooManyPending);
        }
        pending.queue.push_back(request);
        Ok(())
    }
}

/// Why an image request cannot be queued on this peer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub(super) enum RequestRefused {
    #[error("The peer turned off the requested video source")]
    SourceOff,
    #[error("The peer stopped sending this video source")]
    SourceStopped,
    #[error("Too many pending image requests for this video source")]
    TooManyPending,
    #[error("The requested participant is not the connected peer")]
    OtherParticipant,
    #[error("The requested peer is disconnected")]
    Disconnected,
    #[error("Unknown SmallWebRTC video source")]
    UnknownSource,
    #[error("The peer is not sending video")]
    NoVideo,
    #[error("The peer is not sending the requested video source")]
    SourceNotOffered,
}

pub(super) struct CaptureStream {
    capture: Arc<Capture>,
    generation: u64,
}

impl CaptureStream {
    pub(super) fn source(&self) -> &'static str {
        self.capture.source.as_str()
    }

    pub(super) fn deliver(&self, image: UserImageRawFrame) {
        self.deliver_at(image, Instant::now());
    }

    fn deliver_at(&self, mut image: UserImageRawFrame, now: Instant) {
        let mut pending = self.capture.pending.lock().unwrap();
        if pending.generation != self.generation || pending.disabled {
            return;
        }
        // Only advance the schedule or consume a request once this image can
        // reach the pipeline. Each source has one pending-frame slot.
        let Ok(slot) = self.capture.images.try_reserve() else {
            return;
        };
        let mode = *self
            .capture
            .policy
            .mode(self.capture.source)
            .lock()
            .unwrap();
        let requested = !pending.queue.is_empty();
        if !pending.schedule.due(mode, requested, now) {
            return;
        }
        if let Some(request) = pending.queue.pop_front() {
            image.text.clone_from(&request.text);
            image.append_to_context = request.append_to_context;
            image.request = Some(Box::new(request));
        }
        image.set_transport_source(Some(self.source().into()));
        slot.send(image.into());
    }
}

impl Drop for CaptureStream {
    fn drop(&mut self) {
        let mut pending = self.capture.pending.lock().unwrap();
        if pending.generation == self.generation {
            pending.stopped = true;
            pending.queue.clear();
        }
    }
}

pub(super) struct ImageRequestInput {
    id: u64,
    name: &'static str,
    session: Arc<PeerSession>,
}

impl ImageRequestInput {
    pub(super) fn new(session: Arc<PeerSession>) -> Self {
        Self {
            id: crate::utils::id::obj_id(),
            name: "SmallWebRTC video input",
            session,
        }
    }

    fn request(&self, mut request: UserImageRequestFrame) -> Result<(), RequestRefused> {
        // Hold the watch read guard while enqueueing so restart_pc can clear
        // the old connection's queues after replacing it.
        let current = self.session.current.borrow();
        if current.id != request.user_id {
            return Err(RequestRefused::OtherParticipant);
        }
        if self.session.closed.load(Ordering::Acquire)
            || current.pc.connection_state() != RTCPeerConnectionState::Connected
        {
            return Err(RequestRefused::Disconnected);
        }
        let source = request
            .video_source
            .get_or_insert_with(|| SmallWebRtcVideoSource::Camera.as_str().into())
            .parse()
            .map_err(|_| RequestRefused::UnknownSource)?;
        let video = current
            .media
            .video
            .0
            .as_ref()
            .ok_or(RequestRefused::NoVideo)?;
        let track = match source {
            SmallWebRtcVideoSource::Camera => &video.camera,
            SmallWebRtcVideoSource::Screen => &video.screen,
        };
        let track = track
            .as_ref()
            .filter(|t| t.offer.can_receive)
            .ok_or(RequestRefused::SourceNotOffered)?;
        track.capture.request(request)
    }
}

pub(super) fn request_error(id: u64, reason: impl Into<String>) -> FrameEnum {
    let mut error = ErrorFrame::non_fatal(reason);
    error.metadata_mut().insert("request_id".into(), id.into());
    error.into()
}

crate::impl_processor!(ImageRequestInput);

#[async_trait::async_trait]
impl Processor for ImageRequestInput {
    fn name(&self) -> &str {
        self.name
    }
    fn id(&self) -> u64 {
        self.id
    }
    async fn process(
        &mut self,
        frame: FrameEnum,
        direction: FrameDirection,
        ctx: &ProcessorContext,
    ) {
        match (direction, frame) {
            (FrameDirection::Upstream, FrameEnum::UserImageRequest(request)) => {
                let id = request.id();
                if let Err(reason) = self.request(request) {
                    ctx.send_downstream(request_error(id, reason.to_string()));
                }
            }
            // A frame decoded shortly before restart_pc can still be in the
            // pipeline input queue after the replacement peer is published.
            (FrameDirection::Downstream, FrameEnum::UserImageRaw(image))
                if image.user_id != self.session.current.borrow().id => {}
            (direction, frame) => ctx.send(frame, direction),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::frames::ImageRawData;

    fn input() -> (Arc<Capture>, mpsc::Receiver<FrameEnum>) {
        let (images, rx) = mpsc::channel(1);
        let policy = Arc::new(CapturePolicy::default());
        policy.set_mode(SmallWebRtcVideoSource::Screen, VideoInputMode::OnRequest);
        (
            Arc::new(Capture::new(SmallWebRtcVideoSource::Screen, policy, images)),
            rx,
        )
    }

    fn image(value: u8) -> UserImageRawFrame {
        UserImageRawFrame::new(
            ImageRawData {
                image: vec![value; 3],
                size: (1, 1),
                format: Some("RGB".into()),
            },
            "peer".into(),
        )
    }

    fn request() -> UserImageRequestFrame {
        UserImageRequestFrame::new("peer".into())
    }

    #[test]
    fn per_source_modes_preserve_requests_and_restart_the_sample_clock_on_delivery() {
        use std::{num::NonZeroU32, time::Duration};

        let (capture, mut frames) = input();
        let policy = &capture.policy;
        let source = SmallWebRtcVideoSource::Screen;
        let start = Instant::now();
        let stream = capture.stream();
        let arrive = |ms| stream.deliver_at(image(1), start + Duration::from_millis(ms));
        // A queued OnRequest capture survives the switch to sampled delivery.
        let snapshot = request();
        capture.request(snapshot.clone()).unwrap();
        policy.set_mode(source, VideoInputMode::Sampled(NonZeroU32::new(2).unwrap()));
        assert_eq!(
            *policy.mode(SmallWebRtcVideoSource::Camera).lock().unwrap(),
            VideoInputMode::Continuous
        );
        arrive(0);
        let FrameEnum::UserImageRaw(first) = frames.try_recv().unwrap() else {
            panic!("missing snapshot")
        };
        assert_eq!(first.request.unwrap().id(), snapshot.id());
        arrive(400);
        assert!(frames.try_recv().is_err());
        let second = request();
        capture.request(second.clone()).unwrap();
        arrive(420);
        let FrameEnum::UserImageRaw(next) = frames.try_recv().unwrap() else {
            panic!("missing second snapshot")
        };
        assert_eq!(next.request.unwrap().id(), second.id());
        arrive(860);
        assert!(frames.try_recv().is_err());
        arrive(870);
        assert!(frames.try_recv().is_ok());
        policy.set_mode(source, VideoInputMode::OnRequest);
        arrive(2000);
        assert!(frames.try_recv().is_err());
    }

    #[test]
    fn congested_output_retains_requests_for_the_next_deliverable_image() {
        let (capture, mut rx) = input();
        let stream = capture.stream();
        let first = request();
        let second = request();
        for req in [&first, &second] {
            capture.request(req.clone()).unwrap();
        }
        stream.deliver(image(1));
        stream.deliver(image(2));
        let FrameEnum::UserImageRaw(first_image) = rx.try_recv().unwrap() else {
            panic!("missing image")
        };
        assert_eq!(first_image.request.unwrap().id(), first.id());
        stream.deliver(image(3));
        let FrameEnum::UserImageRaw(second_image) = rx.try_recv().unwrap() else {
            panic!("missing image")
        };
        assert_eq!(second_image.request.unwrap().id(), second.id());
        assert_eq!(second_image.image.image, [3; 3]);
        stream.deliver(image(4));
        assert!(rx.try_recv().is_err());
    }

    #[test]
    fn departed_peer_or_source_does_not_forward_queued_requests() {
        let (capture, mut rx) = input();
        let old_stream = capture.stream();
        for _ in 0..64 {
            capture.request(request()).unwrap();
        }
        assert!(capture.request(request()).is_err());
        capture.clear();
        old_stream.deliver(image(1));
        assert!(rx.try_recv().is_err());
        let new_stream = capture.stream();
        let expected = request();
        capture.request(expected.clone()).unwrap();
        old_stream.deliver(image(2));
        drop(old_stream);
        assert!(rx.try_recv().is_err());
        new_stream.deliver(image(3));
        let FrameEnum::UserImageRaw(frame) = rx.try_recv().unwrap() else {
            panic!("missing image")
        };
        assert_eq!(frame.request.unwrap().id(), expected.id());
        capture.request(request()).unwrap();
        drop(new_stream);
        assert!(capture.request(request()).is_err());
        capture.stream().deliver(image(4));
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn restart_retires_old_requests_and_close_clears_current_ones() {
        use crate::session::smallwebrtc::SmallWebRtcPeer;
        use webrtc::api::{media_engine::MediaEngine, APIBuilder};
        use webrtc::rtp_transceiver::rtp_codec::RTPCodecType;

        rustls::crypto::aws_lc_rs::default_provider()
            .install_default()
            .ok();
        let mut media = MediaEngine::default();
        media.register_default_codecs().unwrap();
        let client = APIBuilder::new()
            .with_media_engine(media)
            .build()
            .new_peer_connection(Default::default())
            .await
            .unwrap();
        for kind in [RTPCodecType::Audio, RTPCodecType::Video] {
            client.add_transceiver_from_kind(kind, None).await.unwrap();
        }
        client.create_data_channel("app", None).await.unwrap();
        let offer = client.create_offer(None).await.unwrap().sdp;
        let (mut peer, first) = SmallWebRtcPeer::accept_offer(offer.clone(), Default::default())
            .await
            .unwrap();
        peer.set_video_on_request_only(SmallWebRtcVideoSource::Camera, true);
        let camera = || {
            peer.session
                .current
                .borrow()
                .media
                .video
                .0
                .as_ref()
                .unwrap()
                .camera
                .as_ref()
                .unwrap()
                .capture
                .clone()
        };
        let old = camera();
        old.request(request()).unwrap();
        let second = peer
            .signaling()
            .renegotiate(&first.pc_id, offer, true)
            .await
            .unwrap();
        assert_ne!(first.pc_id, second.pc_id);
        assert!(old.pending.lock().unwrap().queue.is_empty());
        let replacement = camera();
        assert!(replacement.request_only());
        assert!(replacement.pending.lock().unwrap().queue.is_empty());
        replacement.request(request()).unwrap();
        peer.close().await.unwrap();
        assert!(replacement.pending.lock().unwrap().queue.is_empty());
        client.close().await.unwrap();
    }
}
