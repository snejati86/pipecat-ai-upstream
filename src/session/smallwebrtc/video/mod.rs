// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! H.264 camera input/output and screen input with packed RGB24 pipeline frames.

pub(super) mod capture;
mod codec;
mod offer;

use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Weak,
};
use std::time::Duration;

use tokio::sync::{mpsc, Mutex};
use tokio::time::Instant;
use webrtc::api::media_engine::MediaEngine;
use webrtc::media::{io::sample_builder::SampleBuilder, Sample};
use webrtc::peer_connection::{sdp::session_description::RTCSessionDescription, RTCPeerConnection};
use webrtc::rtcp::payload_feedbacks::{
    full_intra_request::FullIntraRequest, picture_loss_indication::PictureLossIndication,
};
use webrtc::rtp::codecs::h264::H264Packet;
use webrtc::rtp_transceiver::{
    rtp_codec::RTPCodecType, rtp_transceiver_direction::RTCRtpTransceiverDirection,
};
use webrtc::sdp::description::{common::Attribute, session::SessionDescription};
use webrtc::track::{
    track_local::track_local_static_sample::TrackLocalStaticSample, track_remote::TrackRemote,
};

use super::{PeerSession, SmallWebRtcError as Error, Tasks};
use crate::frames::{Frame, FrameEnum, ImageRawData, UserImageRawFrame};
use crate::processors::Processor;
use crate::session::video_sampling::{VideoInputMode, VideoSource as SmallWebRtcVideoSource};
pub(super) use capture::CapturePolicy;
use capture::{request_error, Capture, CaptureStream, ImageRequestInput};
use codec::{CameraDecoder, CameraEncoder};
use offer::VideoOffer;

const FRAME_TIME: Duration = Duration::from_nanos(1_000_000_000 / 30);

// webrtc-rs shares codecs across video sections. An inactive transceiver can
// consequently advertise the camera codec on a screen MID that never offered
// it. Signal rejected tracks using the offered MID and format (RFC 3264 §6).
pub(super) fn offered(offer: &RTCSessionDescription) -> Result<SessionDescription, Error> {
    Ok(offer.unmarshal()?)
}

pub(super) fn answer_sdp(
    offered: &SessionDescription,
    answer: RTCSessionDescription,
) -> Result<String, Error> {
    let mut sdp = answer.unmarshal()?;
    let mut rejected = Vec::new();
    for (local, remote) in sdp
        .media_descriptions
        .iter_mut()
        .zip(&offered.media_descriptions)
    {
        if local.media_name.media != "video"
            || (local.media_name.port.value != 0 && !local.has_attribute("inactive"))
        {
            continue;
        }
        let (Some(mid), Some(format)) = (
            remote.attribute("mid").flatten(),
            remote.media_name.formats.first(),
        ) else {
            continue;
        };
        local.media_name.port.value = 0;
        local.media_name.formats = vec![format.clone()];
        local.attributes = remote
            .attributes
            .iter()
            .filter(|a| {
                a.key == "mid"
                    || (matches!(a.key.as_str(), "rtpmap" | "fmtp")
                        && a.value.as_deref().and_then(|v| v.split_whitespace().next())
                            == Some(format))
            })
            .cloned()
            .collect();
        local
            .attributes
            .push(Attribute::new("inactive".into(), None));
        rejected.push(mid);
    }
    if rejected.is_empty() {
        return Ok(answer.sdp);
    }
    sdp.attributes.retain_mut(|attr| {
        let Some(value) = attr.value.as_mut().filter(|_| attr.key == "group") else {
            return true;
        };
        let mut members = value.split_whitespace();
        if members.next() != Some("BUNDLE") {
            return true;
        }
        let remaining: Vec<_> = members.filter(|mid| !rejected.contains(mid)).collect();
        if remaining.is_empty() {
            return false;
        }
        *value = format!("BUNDLE {}", remaining.join(" "));
        true
    });
    Ok(sdp.marshal())
}

/// The video of one peer connection. Empty when the offer negotiated none.
#[derive(Clone)]
pub(super) struct Video(Option<Arc<VideoTracks>>);

impl Video {
    pub(super) fn negotiate(
        offer: &RTCSessionDescription,
        media: &mut MediaEngine,
        policy: &Arc<CapturePolicy>,
        tasks: &Tasks,
    ) -> Result<Self, Error> {
        VideoTracks::negotiate(offer, media, policy, tasks).map(Self)
    }

    pub(super) fn validate_reoffer(&self, offer: &RTCSessionDescription) -> Result<(), Error> {
        VideoTracks::validate_reoffer(self.0.as_ref(), offer)
    }

    pub(super) async fn attach(&self, pc: &RTCPeerConnection, tasks: &Tasks) -> Result<(), Error> {
        match &self.0 {
            Some(tracks) => tracks.attach(pc, tasks).await,
            None => Ok(()),
        }
    }

    pub(super) async fn set_directions(&self, pc: &RTCPeerConnection) -> Result<(), Error> {
        VideoTracks::set_directions(self.0.as_ref(), pc).await
    }

    pub(super) fn clear_requests(&self) {
        if let Some(tracks) = &self.0 {
            tracks.clear_requests();
        }
    }

    /// Apply a peer's `trackStatus` message and fail the requests it cancels.
    pub(super) fn track_status(&self, message: &serde_json::Value) -> Vec<FrameEnum> {
        self.0
            .as_ref()
            .map_or_else(Vec::new, |tracks| tracks.track_status(message))
    }

    pub(super) fn receive(
        &self,
        remote: Arc<TrackRemote>,
        mid: Option<&str>,
        pc: Weak<RTCPeerConnection>,
        user_id: String,
        tasks: &Tasks,
    ) {
        if let Some(tracks) = &self.0 {
            tracks.receive(remote, mid, pc, user_id, tasks);
        }
    }

    /// The next decoded image. Pending without negotiated video input.
    pub(super) async fn recv(&self) -> Option<FrameEnum> {
        match &self.0 {
            Some(tracks) => tracks.recv().await,
            None => std::future::pending().await,
        }
    }

    /// Queue an image for the camera encoder. Returns whether the peer accepts video.
    pub(super) fn send(&self, image: ImageRawData) -> Result<bool, Error> {
        match &self.0 {
            Some(tracks) => tracks.send(image),
            None => Ok(false),
        }
    }

    /// Restrict the capabilities of a bot-ready message to the negotiated directions.
    pub(super) fn advertise(&self, frame: &mut FrameEnum, policy: (bool, bool, bool)) {
        advertise_capabilities(frame, self.0.as_ref(), policy);
    }
}

/// The processor that queues the pipeline's image requests on this peer.
pub(super) fn image_requests(session: &Arc<PeerSession>) -> Option<Box<dyn Processor>> {
    Some(Box::new(ImageRequestInput::new(session.clone())))
}

impl super::SmallWebRtcPeer {
    /// Select request-only or continuous delivery for one video source.
    ///
    /// Both sources stream continuously by default. An upstream
    /// [`UserImageRequestFrame`](crate::frames::UserImageRequestFrame) with the active
    /// peer ID tags the next delivered frame from that source. An omitted source
    /// selects the camera. Settings survive peer replacement.
    pub fn set_video_on_request_only(&mut self, source: SmallWebRtcVideoSource, enabled: bool) {
        let mode = if enabled {
            VideoInputMode::OnRequest
        } else {
            VideoInputMode::Continuous
        };
        self.set_video_input_mode(source, mode);
    }

    /// Set this source's capture rate while preserving its queued image requests.
    /// Camera and screen stream continuously by default. The mode survives peer replacement.
    pub fn set_video_input_mode(&self, source: SmallWebRtcVideoSource, mode: VideoInputMode) {
        self.session.capture.set_mode(source, mode);
    }
}

impl super::SmallWebRtcSignaling {
    /// Change one source's capture mode after the peer has entered its running session.
    pub fn set_video_input_mode(&self, source: SmallWebRtcVideoSource, mode: VideoInputMode) {
        self.0.capture.set_mode(source, mode);
    }
}

struct VideoTracks {
    camera: Option<VideoTrack>,
    screen: Option<VideoTrack>,
    output: Option<VideoOutput>,
}

struct VideoTrack {
    offer: VideoOffer,
    capture: Arc<Capture>,
    images: Mutex<mpsc::Receiver<FrameEnum>>,
}

impl VideoTrack {
    fn new(offer: VideoOffer, source: SmallWebRtcVideoSource, policy: &Arc<CapturePolicy>) -> Self {
        let (incoming, images) = mpsc::channel(1);
        Self {
            offer,
            capture: Arc::new(Capture::new(source, policy.clone(), incoming)),
            images: Mutex::new(images),
        }
    }

    async fn recv(track: Option<&Self>) -> Option<FrameEnum> {
        match track {
            Some(track) if track.offer.can_receive => {
                let mut images = track.images.lock().await;
                loop {
                    let image = images.recv().await?;
                    // Sampling can be enabled after a frame was buffered.
                    if matches!(&image, FrameEnum::UserImageRaw(f) if f.request.is_some())
                        || (track.capture.enabled() && !track.capture.request_only())
                    {
                        return Some(image);
                    }
                }
            }
            _ => std::future::pending().await,
        }
    }
}

struct VideoOutput {
    track: Arc<TrackLocalStaticSample>,
    frames: mpsc::Sender<ImageRawData>,
    keyframe: Arc<AtomicBool>,
}

impl VideoTracks {
    fn negotiate(
        offer: &RTCSessionDescription,
        media: &mut MediaEngine,
        policy: &Arc<CapturePolicy>,
        tasks: &Tasks,
    ) -> Result<Option<Arc<Self>>, Error> {
        let negotiated = offer::from_offer(offer)?;
        if negotiated.camera.is_none() && negotiated.screen.is_none() {
            return Ok(None);
        }
        for track in negotiated.camera.iter().chain(&negotiated.screen) {
            media.register_codec(track.parameters.clone(), RTPCodecType::Video)?;
        }
        let output = if let Some(offer) = negotiated.camera.as_ref().filter(|o| o.can_send) {
            let track = Arc::new(TrackLocalStaticSample::new(
                offer.parameters.capability.clone(),
                "camera".into(),
                "pipecat".into(),
            ));
            let (frames, rx) = mpsc::channel(1);
            let keyframe = Arc::new(AtomicBool::new(true));
            tasks.spawn(encode_video(
                CameraEncoder::new()?,
                rx,
                track.clone(),
                keyframe.clone(),
            ));
            Some(VideoOutput {
                track,
                frames,
                keyframe,
            })
        } else {
            None
        };
        Ok(Some(Arc::new(Self {
            camera: negotiated
                .camera
                .map(|offer| VideoTrack::new(offer, SmallWebRtcVideoSource::Camera, policy)),
            screen: negotiated
                .screen
                .map(|offer| VideoTrack::new(offer, SmallWebRtcVideoSource::Screen, policy)),
            output,
        })))
    }

    fn validate_reoffer(
        current: Option<&Arc<Self>>,
        offer: &RTCSessionDescription,
    ) -> Result<(), Error> {
        let next = offer::from_offer(offer)?;
        let same = current.and_then(|v| v.camera.as_ref()).map(|t| &t.offer)
            == next.camera.as_ref()
            && current.and_then(|v| v.screen.as_ref()).map(|t| &t.offer) == next.screen.as_ref();
        if same {
            Ok(())
        } else {
            Err(Error::RestartRequired("video negotiation"))
        }
    }

    async fn attach(&self, pc: &RTCPeerConnection, tasks: &Tasks) -> Result<(), Error> {
        if let Some(output) = &self.output {
            let sender = pc.add_track(output.track.clone()).await?;
            let keyframe = output.keyframe.clone();
            tasks.spawn(async move {
                while let Ok((packets, _)) = sender.read_rtcp().await {
                    if packets.iter().any(|p| {
                        p.as_any().is::<PictureLossIndication>()
                            || p.as_any().is::<FullIntraRequest>()
                    }) {
                        keyframe.store(true, Ordering::Release);
                    }
                }
            });
        }
        Ok(())
    }

    fn track(&self, mid: Option<&str>) -> Option<&VideoTrack> {
        let mid = mid?;
        self.camera
            .iter()
            .chain(&self.screen)
            .find(|track| track.offer.mid == mid)
    }

    async fn set_directions(
        current: Option<&Arc<Self>>,
        pc: &RTCPeerConnection,
    ) -> Result<(), Error> {
        use RTCRtpTransceiverDirection::{Inactive, Recvonly, Sendonly, Sendrecv};
        for transceiver in pc.get_transceivers().await {
            if transceiver.kind() != RTPCodecType::Video {
                continue;
            }
            let track = current.and_then(|v| v.track(transceiver.mid().as_deref()));
            let direction = if let Some(track) = track {
                let offer = &track.offer;
                transceiver
                    .set_codec_preferences(vec![offer.parameters.clone()])
                    .await?;
                match (offer.can_receive, offer.can_send) {
                    (true, true) => Sendrecv,
                    (true, false) => Recvonly,
                    (false, true) => Sendonly,
                    _ => Inactive,
                }
            } else {
                Inactive
            };
            transceiver.set_direction(direction).await;
        }
        Ok(())
    }

    fn clear_requests(&self) {
        for track in self.camera.iter().chain(&self.screen) {
            track.capture.clear();
        }
    }

    fn track_status(&self, message: &serde_json::Value) -> Vec<FrameEnum> {
        let Some(enabled) = message["enabled"].as_bool() else {
            return Vec::new();
        };
        if message["type"] != "trackStatus" {
            return Vec::new();
        }
        // SmallWebRTC's indices are microphone, camera, screen.
        let (track, source) = match message["receiver_index"].as_u64() {
            Some(1) => (&self.camera, SmallWebRtcVideoSource::Camera),
            Some(2) => (&self.screen, SmallWebRtcVideoSource::Screen),
            _ => return Vec::new(),
        };
        track
            .iter()
            .flat_map(|track| track.capture.set_enabled(enabled))
            .map(|request| {
                request_error(
                    request.id(),
                    format!("The peer turned off its {} video.", source.as_str()),
                )
            })
            .collect()
    }

    fn receive(
        &self,
        remote: Arc<TrackRemote>,
        mid: Option<&str>,
        pc: Weak<RTCPeerConnection>,
        user_id: String,
        tasks: &Tasks,
    ) {
        let Some(track) = self.track(mid).filter(|t| t.offer.can_receive) else {
            return;
        };
        let send_pli = track
            .offer
            .parameters
            .capability
            .rtcp_feedback
            .iter()
            .any(|fb| fb.typ == "nack" && fb.parameter == "pli");
        tasks.spawn(decode_video(
            remote,
            track.offer.parameters.payload_type,
            track.capture.stream(),
            pc,
            send_pli,
            user_id,
        ));
    }

    async fn recv(&self) -> Option<FrameEnum> {
        // Separate bounded queues keep a fast camera from displacing screen frames.
        tokio::select! {
            frame = VideoTrack::recv(self.camera.as_ref()) => frame,
            frame = VideoTrack::recv(self.screen.as_ref()) => frame,
        }
    }

    fn send(&self, image: ImageRawData) -> Result<bool, Error> {
        let Some(output) = &self.output else {
            return Ok(false);
        };
        CameraEncoder::validate(&image)?;
        match output.frames.try_reserve() {
            Ok(permit) => permit.send(image),
            Err(mpsc::error::TrySendError::Full(_)) => {}
            Err(mpsc::error::TrySendError::Closed(_)) => {
                return Err(Error::MediaStopped("camera encoder"))
            }
        };
        Ok(true)
    }
}

fn advertise_capabilities(
    frame: &mut FrameEnum,
    video: Option<&Arc<VideoTracks>>,
    policy: (bool, bool, bool),
) {
    let FrameEnum::OutputTransportMessageUrgent(msg) = frame else {
        return;
    };
    if msg.message["label"] != "rtvi-ai" || msg.message["type"] != "bot-ready" {
        return;
    }
    if let Some(caps) = msg
        .message
        .pointer_mut("/data/capabilities")
        .and_then(serde_json::Value::as_object_mut)
    {
        let camera = video.and_then(|v| v.camera.as_ref());
        caps.insert(
            "video_in".into(),
            (policy.0 && camera.is_some_and(|c| c.offer.can_receive)).into(),
        );
        caps.insert(
            "video_out".into(),
            (policy.1 && camera.is_some_and(|c| c.offer.can_send)).into(),
        );
        caps.insert(
            "screen_in".into(),
            (policy.2 && video.is_some_and(|v| v.screen.is_some())).into(),
        );
    }
}

async fn encode_video(
    mut encoder: CameraEncoder,
    mut images: mpsc::Receiver<ImageRawData>,
    track: Arc<TrackLocalStaticSample>,
    keyframe: Arc<AtomicBool>,
) {
    let mut next = Instant::now();
    while let Some(image) = images.recv().await {
        tokio::time::sleep_until(next).await;
        next = Instant::now() + FRAME_TIME;
        let force = keyframe.swap(false, Ordering::AcqRel);
        let Ok((next_encoder, result)) = tokio::task::spawn_blocking(move || {
            let result = encoder.encode(&image, force);
            (encoder, result)
        })
        .await
        else {
            break;
        };
        encoder = next_encoder;
        match result {
            Ok(bytes) if !bytes.is_empty() => {
                if let Err(err) = track
                    .write_sample(&Sample {
                        data: bytes.into(),
                        duration: FRAME_TIME,
                        ..Default::default()
                    })
                    .await
                {
                    tracing::debug!(%err, "camera RTP write failed");
                    break;
                }
            }
            Ok(_) => {}
            Err(err) => tracing::warn!(%err, "camera encoding failed"),
        }
    }
}

async fn decode_video(
    track: Arc<TrackRemote>,
    payload: u8,
    capture: CaptureStream,
    pc: Weak<RTCPeerConnection>,
    send_pli: bool,
    user_id: String,
) {
    let source = capture.source();
    let mut decoder = match CameraDecoder::new() {
        Ok(decoder) => decoder,
        Err(err) => {
            tracing::warn!(%err, source, "video decoder initialization failed");
            return;
        }
    };
    // Large IDRs span many MTU-sized RTP fragments. Bound outstanding
    // packets while allowing a whole supported access unit to arrive.
    let mut samples = SampleBuilder::new(2048, H264Packet::default(), 90_000);
    let mut need_keyframe = true;
    let mut next_pli = Instant::now();
    let mut previous_timestamp = None;
    let mut pts = 0_u64;
    while let Ok((packet, _)) = track.read_rtp().await {
        if packet.header.payload_type != payload {
            continue;
        }
        samples.push(packet);
        while let Some((sample, timestamp)) = samples.pop_with_timestamp() {
            need_keyframe |= sample.prev_dropped_packets > 0;
            if let Some(last) = previous_timestamp.replace(timestamp) {
                pts = pts.saturating_add(u64::from(timestamp.wrapping_sub(last)));
            }
            let Ok((next_decoder, result)) = tokio::task::spawn_blocking(move || {
                let result = decoder.decode(&sample.data);
                (decoder, result)
            })
            .await
            else {
                return;
            };
            decoder = next_decoder;
            match result {
                Ok(Some(image)) => {
                    let mut frame = UserImageRawFrame::new(image, user_id.clone());
                    frame.set_pts(Some(pts));
                    capture.deliver(frame);
                }
                Ok(None) => {}
                Err(err) => {
                    tracing::debug!(%err, source, "discarding undecodable video frame");
                    need_keyframe = true;
                }
            }
        }
        if send_pli && need_keyframe && Instant::now() >= next_pli {
            let Some(pc) = pc.upgrade() else {
                break;
            };
            let _ = pc
                .write_rtcp(&[Box::new(PictureLossIndication {
                    sender_ssrc: 0,
                    media_ssrc: track.ssrc(),
                })])
                .await;
            next_pli = Instant::now() + Duration::from_secs(1);
            need_keyframe = false;
        }
    }
}
