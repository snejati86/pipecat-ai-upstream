// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! A native SmallWebRTC audio/data-channel peer. The application owns the
//! signalling routes and peer registry. Audio negotiates Opus or G.711 PCMU.

mod codec;
mod playback;
#[cfg(feature = "smallwebrtc-video")]
mod video;
use codec::{Codec, InputDecoder};
use playback::Playback;

use futures_util::{sink, stream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::{mpsc, watch, Mutex};
use webrtc::api::interceptor_registry::register_default_interceptors;
use webrtc::api::media_engine::MediaEngine;
use webrtc::api::setting_engine::SettingEngine;
use webrtc::api::APIBuilder;
use webrtc::data_channel::RTCDataChannel;
use webrtc::error::Error;
pub use webrtc::ice_transport::ice_server::RTCIceServer;
use webrtc::interceptor::registry::Registry;
pub use webrtc::peer_connection::configuration::RTCConfiguration;
use webrtc::peer_connection::peer_connection_state::RTCPeerConnectionState;
use webrtc::peer_connection::sdp::session_description::RTCSessionDescription;
use webrtc::peer_connection::RTCPeerConnection;
use webrtc::rtp_transceiver::rtp_codec::RTPCodecType;
use webrtc::track::track_local::track_local_static_sample::TrackLocalStaticSample;

#[cfg(feature = "smallwebrtc-video")]
pub use super::video_sampling::VideoInputMode as SmallWebRtcVideoInputMode;
#[cfg(feature = "smallwebrtc-video")]
pub use video::capture::SmallWebRtcVideoSource;
#[cfg(feature = "smallwebrtc-video")]
use video::capture::{CapturePolicy, ImageRequestInput};

pub use super::rtvi::{RtviOptions, RtviSessionOptions};
use super::SessionParams;
use crate::audio::resampler::SincStreamAudioResampler;
use crate::frames::{
    FrameEnum, InputAudioRawFrame, InputTransportMessageFrame, OutputTransportMessageUrgentFrame,
};
use crate::processors::Processor;
use crate::utils::helpers::generate_unique_id;

/// HTTP-answer payload returned by Pipecat's SmallWebRTC signalling handler.
#[derive(Debug, serde::Serialize)]
pub struct SmallWebRtcAnswer {
    pub pc_id: String,
    pub sdp: String,
    pub r#type: &'static str,
}

/// An accepted SmallWebRTC peer. Call `close` to release the ICE and media resources.
pub struct SmallWebRtcPeer {
    session: Arc<PeerSession>,
}

struct Connection {
    id: String,
    pc: Arc<RTCPeerConnection>,
    codec: Codec,
    payload_type: u8,
    incoming: Mutex<mpsc::Receiver<FrameEnum>>,
    state: watch::Receiver<RTCPeerConnectionState>,
    media: MediaOutput,
}

struct PeerSession {
    #[cfg(feature = "smallwebrtc-video")]
    capture: Arc<CapturePolicy>,
    config: RTCConfiguration,
    current: watch::Sender<Arc<Connection>>,
    signaling: Mutex<()>,
    closed: AtomicBool,
}

/// Handle for applying SDP offers and trickled candidates to a running session.
#[derive(Clone)]
pub struct SmallWebRtcSignaling(Arc<PeerSession>);

/// A candidate in the SmallWebRTC PATCH request's `candidates` array.
#[derive(Debug, serde::Deserialize)]
pub struct SmallWebRtcIceCandidate {
    pub candidate: String,
    pub sdp_mid: String,
    pub sdp_mline_index: u16,
}

/// Outbound side of a peer. Clone this handle for playback concurrent with receiving media.
#[derive(Clone)]
pub struct SmallWebRtcOutput(Arc<PeerSession>);

struct MediaOutput {
    #[cfg(feature = "smallwebrtc-video")]
    video: Option<Arc<video::VideoTracks>>,
    data: watch::Receiver<Option<Arc<RTCDataChannel>>>,
    playback: Arc<TrackLocalStaticSample>,
    audio: Arc<Mutex<Playback>>,
}

impl Connection {
    async fn open(
        sdp: String,
        config: RTCConfiguration,
        #[cfg(feature = "smallwebrtc-video")] capture: &Arc<CapturePolicy>,
    ) -> Result<(Self, SmallWebRtcAnswer), Error> {
        let offer = codec::parse_offer(sdp)?;
        // webrtc-dtls uses the process default when creating its certificate
        // verifier. Other transports can enable a second rustls provider.
        if rustls::crypto::CryptoProvider::get_default().is_none() {
            let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        }
        let mut media = MediaEngine::default();
        let (codec, parameters) = Codec::from_offer(&offer)?;
        let capability = parameters.capability.clone();
        let payload_type = parameters.payload_type;
        let audio_output = Playback::new(codec)?;
        media.register_codec(parameters, RTPCodecType::Audio)?;
        #[cfg(feature = "smallwebrtc-video")]
        let video = video::VideoTracks::negotiate(&offer, &mut media, capture)?;
        let interceptors = register_default_interceptors(Registry::new(), &mut media)?;
        let mut settings = SettingEngine::default();
        settings.set_include_loopback_candidate(true);
        let api = APIBuilder::new()
            .with_media_engine(media)
            .with_setting_engine(settings)
            .with_interceptor_registry(interceptors)
            .build();
        let pc = Arc::new(api.new_peer_connection(config).await?);
        let playback = Arc::new(TrackLocalStaticSample::new(
            capability,
            "audio".into(),
            "pipecat".into(),
        ));
        let (incoming_tx, incoming) = mpsc::channel(64);
        let (data_tx, data) = watch::channel(None);
        let (state_tx, state) = watch::channel(RTCPeerConnectionState::New);
        #[cfg(feature = "smallwebrtc-video")]
        let capture_tracks = video.clone();
        pc.on_peer_connection_state_change(Box::new(move |state| {
            #[cfg(feature = "smallwebrtc-video")]
            if matches!(
                state,
                RTCPeerConnectionState::Disconnected
                    | RTCPeerConnectionState::Failed
                    | RTCPeerConnectionState::Closed
            ) {
                if let Some(tracks) = &capture_tracks {
                    tracks.clear_requests();
                }
            }
            state_tx.send_replace(state);
            Box::pin(async {})
        }));
        let id = generate_unique_id("peer");
        let audio_tx = incoming_tx.clone();
        #[cfg(feature = "smallwebrtc-video")]
        let video_input = (video.clone(), Arc::downgrade(&pc), id.clone());
        pc.on_track(Box::new(move |track, _, _transceiver| {
            if track.kind() == RTPCodecType::Video {
                #[cfg(feature = "smallwebrtc-video")]
                if let (Some(video), pc, user_id) = &video_input {
                    video.receive(
                        track,
                        _transceiver.mid().as_deref(),
                        pc.clone(),
                        user_id.clone(),
                    );
                }
                return Box::pin(async {});
            }
            let tx = audio_tx.clone();
            tokio::spawn(async move {
                let mut decoder = match InputDecoder::new(codec) {
                    Ok(decoder) => decoder,
                    Err(err) => {
                        tracing::warn!(%err, "WebRTC audio decoder initialization failed");
                        return;
                    }
                };
                while let Ok((packet, _)) = track.read_rtp().await {
                    if packet.header.payload_type != payload_type {
                        continue;
                    }
                    let pcm = match decoder.decode(&packet.payload) {
                        Ok(pcm) => pcm,
                        Err(err) => {
                            tracing::debug!(%err, "discarding invalid WebRTC audio packet");
                            continue;
                        }
                    };
                    let frame = InputAudioRawFrame::new(pcm, codec.rate(), 1);
                    if tx.send(frame.into()).await.is_err() {
                        break;
                    }
                }
            });
            Box::pin(async {})
        }));
        #[cfg(feature = "smallwebrtc-video")]
        let status_tracks = video.clone();
        pc.on_data_channel(Box::new(move |channel| {
            let tx = incoming_tx.clone();
            #[cfg(feature = "smallwebrtc-video")]
            let status_tracks = status_tracks.clone();
            channel.on_message(Box::new(move |message| {
                let tx = tx.clone();
                #[cfg(feature = "smallwebrtc-video")]
                let status_tracks = status_tracks.clone();
                Box::pin(async move {
                    // The upstream client uses bare ping strings for liveness and
                    // reserves the signalling envelope for track state changes.
                    if let Ok(value) = serde_json::from_slice::<serde_json::Value>(&message.data) {
                        if value["type"] == "signalling" {
                            #[cfg(feature = "smallwebrtc-video")]
                            if let Some(tracks) = status_tracks {
                                for error in tracks.track_status(&value["message"]) {
                                    if tx.send(error).await.is_err() {
                                        break;
                                    }
                                }
                            }
                        } else if value.is_object() {
                            let _ = tx.send(InputTransportMessageFrame::new(value).into()).await;
                        }
                    }
                })
            }));
            let channel_ref = Arc::downgrade(&channel);
            let ready = data_tx.clone();
            channel.on_open(Box::new(move || {
                Box::pin(async move {
                    ready.send_replace(channel_ref.upgrade());
                })
            }));
            Box::pin(async {})
        }));
        let media = MediaOutput {
            #[cfg(feature = "smallwebrtc-video")]
            video,
            data,
            playback,
            audio: Arc::new(Mutex::new(audio_output)),
        };
        let peer = Self {
            id,
            pc,
            codec,
            payload_type,
            incoming: Mutex::new(incoming),
            state,
            media,
        };
        let sender = peer.pc.add_track(peer.media.playback.clone()).await?;
        tokio::spawn(async move { while sender.read_rtcp().await.is_ok() {} });
        #[cfg(feature = "smallwebrtc-video")]
        if let Some(video) = &peer.media.video {
            video.attach(&peer.pc).await?;
        }
        let answer = peer.answer(offer).await?;
        Ok((peer, answer))
    }

    // webrtc-rs changes its signalling state before it checks ICE details.
    // Check the BUNDLE credentials and candidates before applying a reoffer so
    // a malformed HTTP request cannot strand a running peer in HaveRemoteOffer.
    fn validate_reoffer(offer: &RTCSessionDescription) -> Result<(), Error> {
        let sdp = offer.unmarshal()?;
        for attribute in ["ice-ufrag", "ice-pwd"] {
            let mut values = sdp
                .attribute(attribute)
                .map(String::as_str)
                .into_iter()
                .chain(
                    sdp.media_descriptions
                        .iter()
                        .filter(|media| media.attribute("inactive").is_none())
                        .filter_map(|media| media.attribute(attribute).flatten()),
                );
            let Some(value) = values.next() else {
                return Err(Error::new(format!("Missing {attribute} in reoffer")));
            };
            if value.is_empty() || values.any(|other| other != value) {
                return Err(Error::new(format!("Invalid BUNDLE {attribute} in reoffer")));
            }
        }
        for media in &sdp.media_descriptions {
            if media.attribute("mid").flatten().is_none_or(str::is_empty) {
                return Err(Error::ErrPeerConnRemoteDescriptionWithoutMidValue);
            }
            for candidate in media.attributes.iter().filter(|a| a.is_ice_candidate()) {
                webrtc::ice::candidate::candidate_base::unmarshal_candidate(
                    candidate.value.as_deref().unwrap_or(""),
                )?;
            }
        }
        Ok(())
    }

    async fn answer(&self, offer: RTCSessionDescription) -> Result<SmallWebRtcAnswer, Error> {
        #[cfg(feature = "smallwebrtc-video")]
        let offered = offer.unmarshal()?;
        self.pc.set_remote_description(offer).await?;
        #[cfg(feature = "smallwebrtc-video")]
        video::VideoTracks::set_directions(self.media.video.as_ref(), &self.pc).await?;
        let mut gathered = self.pc.gathering_complete_promise().await;
        self.pc
            .set_local_description(self.pc.create_answer(None).await?)
            .await?;
        tokio::time::timeout(Duration::from_secs(20), gathered.recv())
            .await
            .map_err(|_| Error::new("ICE gathering timed out".into()))?;
        let description = self
            .pc
            .local_description()
            .await
            .ok_or_else(|| Error::new("missing local description".into()))?;
        #[cfg(feature = "smallwebrtc-video")]
        let sdp = video::answer_sdp(&offered, description)?;
        #[cfg(not(feature = "smallwebrtc-video"))]
        let sdp = description.sdp;
        Ok(SmallWebRtcAnswer {
            pc_id: self.id.clone(),
            sdp,
            r#type: "answer",
        })
    }

    async fn wait_connected(&self) -> Result<(), Error> {
        use RTCPeerConnectionState::{Closed, Connected, Failed};
        let mut state = self.state.clone();
        let state = tokio::time::timeout(
            Duration::from_secs(30),
            state.wait_for(|s| matches!(s, Connected | Closed | Failed)),
        )
        .await
        .map_err(|_| Error::new("peer connection timed out".into()))?
        .map_err(|_| Error::new("peer connection closed".into()))?;
        if *state == Connected {
            Ok(())
        } else {
            Err(Error::new(format!("peer connection {state:?}")))
        }
    }

    async fn recv(&self) -> Option<FrameEnum> {
        self.wait_connected().await.ok()?;
        let mut state = self.state.clone();
        let mut incoming = self.incoming.lock().await;
        tokio::select! {
            _ = state.wait_for(|s| matches!(s, RTCPeerConnectionState::Closed | RTCPeerConnectionState::Failed)) => None,
            frame = async {
                #[cfg(feature = "smallwebrtc-video")]
                if let Some(video) = &self.media.video {
                    return tokio::select! {
                        frame = incoming.recv() => frame,
                        image = video.recv() => image,
                    };
                }
                incoming.recv().await
            } => frame,
        }
    }

    async fn add_candidate(&self, candidate: SmallWebRtcIceCandidate) -> Result<(), Error> {
        self.pc
            .add_ice_candidate(webrtc::ice_transport::ice_candidate::RTCIceCandidateInit {
                candidate: candidate.candidate,
                sdp_mid: Some(candidate.sdp_mid),
                sdp_mline_index: Some(candidate.sdp_mline_index),
                username_fragment: None,
            })
            .await
    }
}

impl MediaOutput {
    async fn send(&self, frame: &FrameEnum) -> Result<bool, Error> {
        match frame {
            #[cfg(feature = "smallwebrtc-video")]
            FrameEnum::OutputImageRaw(f) => {
                return self
                    .video
                    .as_ref()
                    .map_or(Ok(false), |video| video.send(&f.image));
            }
            FrameEnum::OutputAudioRaw(f) => {
                Playback::write(&self.audio, &self.playback, &f.audio).await?
            }
            FrameEnum::TTSAudioRaw(f) => {
                Playback::write(&self.audio, &self.playback, &f.audio).await?
            }
            FrameEnum::TTSStopped(_) => self.audio.lock().await.flush(&self.playback).await?,
            FrameEnum::Interruption(_) => self.audio.lock().await.interrupt()?,
            FrameEnum::OutputTransportMessage(f) => self.write_message(&f.message).await?,
            FrameEnum::OutputTransportMessageUrgent(f) => self.write_message(&f.message).await?,
            _ => return Ok(false),
        }
        Ok(true)
    }

    async fn write_message(&self, value: &serde_json::Value) -> Result<(), Error> {
        let mut data = self.data.clone();
        let channel = tokio::time::timeout(Duration::from_secs(20), data.wait_for(Option::is_some))
            .await
            .map_err(|_| Error::new("data channel did not open".into()))?
            .map_err(|_| Error::new("data channel unavailable".into()))?
            .clone()
            .ok_or_else(|| Error::new("data channel unavailable".into()))?;
        channel.send_text(value.to_string()).await?;
        Ok(())
    }
}

impl Drop for Connection {
    fn drop(&mut self) {
        if self.pc.connection_state() != RTCPeerConnectionState::Closed {
            if let Ok(runtime) = tokio::runtime::Handle::try_current() {
                let pc = self.pc.clone();
                runtime.spawn(async move {
                    let _ = pc.close().await;
                });
            }
        }
    }
}

impl PeerSession {
    // A terminal result from an old transport can arrive while a replacement
    // offer is gathering ICE. Let that offer publish its peer before deciding
    // whether to end the resident application pipeline.
    async fn superseded(&self, current: &watch::Receiver<Arc<Connection>>) -> bool {
        let _operation = self.signaling.lock().await;
        current.has_changed().unwrap_or(false)
    }

    async fn connected(
        &self,
        current: &mut watch::Receiver<Arc<Connection>>,
    ) -> Result<Arc<Connection>, Error> {
        loop {
            let connection = current.borrow_and_update().clone();
            tokio::select! {
                biased;
                _ = current.changed() => continue,
                result = connection.wait_connected() => match result {
                    Ok(()) => return Ok(connection),
                    Err(_) if self.superseded(current).await => continue,
                    Err(err) => return Err(err),
                },
            }
        }
    }
}

impl SmallWebRtcPeer {
    /// Negotiate an initial SDP offer with gathered local ICE candidates.
    pub async fn accept_offer(
        sdp: String,
        config: RTCConfiguration,
    ) -> Result<(Self, SmallWebRtcAnswer), Error> {
        #[cfg(feature = "smallwebrtc-video")]
        let capture = Arc::new(CapturePolicy::default());
        let (connection, answer) = Connection::open(
            sdp,
            config.clone(),
            #[cfg(feature = "smallwebrtc-video")]
            &capture,
        )
        .await?;
        let (current, _) = watch::channel(Arc::new(connection));
        Ok((
            Self {
                session: Arc::new(PeerSession {
                    #[cfg(feature = "smallwebrtc-video")]
                    capture,
                    config,
                    current,
                    signaling: Mutex::new(()),
                    closed: AtomicBool::new(false),
                }),
            },
            answer,
        ))
    }

    /// Select request-only or continuous delivery for one video source.
    ///
    /// Both sources stream continuously by default. An upstream
    /// [`UserImageRequestFrame`](crate::frames::UserImageRequestFrame) with the active
    /// peer ID tags the next delivered frame from that source. An omitted source
    /// selects the camera. Settings survive peer replacement.
    #[cfg(feature = "smallwebrtc-video")]
    pub fn set_video_on_request_only(&mut self, source: SmallWebRtcVideoSource, enabled: bool) {
        let mode = if enabled {
            SmallWebRtcVideoInputMode::OnRequest
        } else {
            SmallWebRtcVideoInputMode::Continuous
        };
        self.set_video_input_mode(source, mode);
    }

    /// Set this source's capture rate while preserving its queued image requests.
    /// Camera and screen stream continuously by default. The mode survives peer replacement.
    #[cfg(feature = "smallwebrtc-video")]
    pub fn set_video_input_mode(
        &self,
        source: SmallWebRtcVideoSource,
        mode: SmallWebRtcVideoInputMode,
    ) {
        self.session.capture.set_mode(source, mode);
    }

    /// Retain this handle when moving the peer into a running session.
    pub fn signaling(&self) -> SmallWebRtcSignaling {
        SmallWebRtcSignaling(self.session.clone())
    }

    /// Wait for ICE and DTLS on the current peer before sending an initial greeting.
    pub async fn wait_connected(&self) -> Result<(), Error> {
        let mut current = self.session.current.subscribe();
        self.session.connected(&mut current).await.map(|_| ())
    }

    /// Receive decoded PCM and application messages across peer replacements.
    pub async fn recv(&mut self) -> Option<FrameEnum> {
        let mut current = self.session.current.subscribe();
        loop {
            let connection = current.borrow_and_update().clone();
            tokio::select! {
                biased;
                _ = current.changed() => continue,
                frame = connection.recv() => {
                    if frame.is_some() { return frame; }
                    if !self.session.superseded(&current).await { return None; }
                }
            }
        }
    }

    /// Clone the sender to consume a pipeline's downstream output concurrently.
    pub fn output(&self) -> SmallWebRtcOutput {
        SmallWebRtcOutput(self.session.clone())
    }

    /// Close the current transport and prevent outstanding offers from replacing it.
    pub async fn close(&mut self) -> Result<(), Error> {
        self.session.closed.store(true, Ordering::Release);
        let _operation = self.session.signaling.lock().await;
        let peer = self.session.current.borrow().clone();
        #[cfg(feature = "smallwebrtc-video")]
        if let Some(video) = &peer.media.video {
            video.clear_requests();
        }
        peer.pc.close().await
    }
}

impl Drop for SmallWebRtcPeer {
    fn drop(&mut self) {
        if !self.session.closed.swap(true, Ordering::AcqRel) {
            let session = self.session.clone();
            if let Ok(runtime) = tokio::runtime::Handle::try_current() {
                runtime.spawn(async move {
                    let _operation = session.signaling.lock().await;
                    let peer = session.current.borrow().clone();
                    let _ = peer.pc.close().await;
                });
            }
        }
    }
}

impl SmallWebRtcSignaling {
    /// Change one source's capture mode after the peer has entered its running session.
    #[cfg(feature = "smallwebrtc-video")]
    pub fn set_video_input_mode(
        &self,
        source: SmallWebRtcVideoSource,
        mode: SmallWebRtcVideoInputMode,
    ) {
        self.0.capture.set_mode(source, mode);
    }

    #[cfg(feature = "runner")]
    pub(super) fn same_session(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }

    fn current(&self, id: Option<&str>) -> Result<Arc<Connection>, Error> {
        let current = self.0.current.borrow().clone();
        if self.0.closed.load(Ordering::Acquire) || id.is_some_and(|id| current.id != id) {
            Err(Error::ErrConnectionClosed)
        } else {
            Ok(current)
        }
    }

    /// Answer a new offer for an existing connection. The usual reoffer keeps
    /// the existing PeerConnection and codec. Pipecat's `restart_pc` instead
    /// creates a new PeerConnection and returns a new id for subsequent PATCHes.
    pub async fn renegotiate(
        &self,
        pc_id: &str,
        sdp: String,
        restart_pc: bool,
    ) -> Result<SmallWebRtcAnswer, Error> {
        let _operation = self.0.signaling.lock().await;
        let current = self.current(Some(pc_id))?;
        if restart_pc {
            let (next, answer) = Connection::open(
                sdp,
                self.0.config.clone(),
                #[cfg(feature = "smallwebrtc-video")]
                &self.0.capture,
            )
            .await?;
            self.current(Some(pc_id))?;
            self.0.current.send_replace(Arc::new(next));
            #[cfg(feature = "smallwebrtc-video")]
            if let Some(video) = &current.media.video {
                video.clear_requests();
            }
            return Ok(answer);
        }

        let offer = codec::parse_offer(sdp)?;
        if !current.codec.offered_with(&offer, current.payload_type)? {
            return Err(Error::new(
                "Changing audio codec or payload type requires restart_pc".into(),
            ));
        }
        #[cfg(feature = "smallwebrtc-video")]
        video::VideoTracks::validate_reoffer(current.media.video.as_ref(), &offer)?;
        Connection::validate_reoffer(&offer)?;
        current.answer(offer).await
    }

    /// Apply a PATCH batch to its named connection under one negotiation lock.
    pub async fn add_ice_candidates(
        &self,
        pc_id: &str,
        candidates: Vec<SmallWebRtcIceCandidate>,
    ) -> Result<(), Error> {
        let _operation = self.0.signaling.lock().await;
        let connection = self.current(Some(pc_id))?;
        for candidate in candidates {
            connection.add_candidate(candidate).await?;
        }
        Ok(())
    }

    /// Apply an individual candidate to the current connection.
    pub async fn add_ice_candidate(&self, candidate: SmallWebRtcIceCandidate) -> Result<(), Error> {
        let _operation = self.0.signaling.lock().await;
        self.current(None)?.add_candidate(candidate).await
    }
}

impl SmallWebRtcOutput {
    /// Send PCM or an application message to the active transport.
    pub async fn send(&self, frame: &FrameEnum) -> Result<bool, Error> {
        let mut current = self.0.current.subscribe();
        let connection = self.0.connected(&mut current).await?;
        tokio::select! {
            biased;
            // The old transport may have played part of this frame. Resume with
            // the next frame on the new transport without replaying audio.
            _ = current.changed() => Ok(true),
            result = connection.media.send(frame) => match result {
                Err(_) if self.0.superseded(&current).await => Ok(true),
                result => result,
            },
        }
    }
}

/// Run a native Pipecat pipeline on an accepted SmallWebRTC peer. Send the
/// SDP answer to the client before awaiting this function. The pipeline
/// receives mono PCM at its configured sample rate and JSON application messages.
/// Playback downmixes and resamples pipeline PCM to the negotiated codec. RTVI 2.4
/// is available on the data channel.
pub async fn run_smallwebrtc_session(
    peer: SmallWebRtcPeer,
    processors: Vec<Box<dyn Processor>>,
    params: SessionParams,
) -> Result<(), Error> {
    run_smallwebrtc_session_with_options(peer, processors, params, RtviOptions::default()).await
}

/// Configure the RTVI capabilities and text events for a SmallWebRTC pipeline.
pub async fn run_smallwebrtc_session_with_options(
    peer: SmallWebRtcPeer,
    processors: Vec<Box<dyn Processor>>,
    params: SessionParams,
    options: RtviOptions,
) -> Result<(), Error> {
    run_smallwebrtc_session_with_config(
        peer,
        processors,
        params,
        options.with_raw_file_envelopes().with_raw_ui_envelopes(),
    )
    .await
}

/// Run a SmallWebRTC pipeline with explicit RTVI configuration, including
/// typed file/UI envelopes and opt-in audio loudness.
pub async fn run_smallwebrtc_session_with_config(
    mut peer: SmallWebRtcPeer,
    processors: Vec<Box<dyn Processor>>,
    params: SessionParams,
    mut options: RtviSessionOptions,
) -> Result<(), Error> {
    let capabilities = &mut options.protocol.capabilities;
    capabilities.audio_out.get_or_insert(true);
    #[cfg(feature = "smallwebrtc-video")]
    let video_policy = (
        capabilities.video_in.unwrap_or(true),
        capabilities.video_out.unwrap_or(true),
        capabilities.screen_in.unwrap_or(true),
    );
    capabilities.video_in.get_or_insert(false);
    capabilities.video_out.get_or_insert(false);
    let output = peer.output();
    #[cfg(feature = "smallwebrtc-video")]
    let transport_session = peer.session.clone();
    let rate = params.pipeline_sample_rate;
    let result = async {
        if rate == 0 {
            return Err(Error::new("pipeline sample rate must be positive".into()));
        }
        peer.wait_connected().await?;
        let frames = stream::try_unfold(
            (&mut peer, SincStreamAudioResampler::new(), None),
            |(peer, mut resampler, mut source_rate)| async move {
                let Some(mut frame) = peer.recv().await else {
                    return Ok(None);
                };
                if let FrameEnum::InputAudioRaw(input) = &mut frame {
                    if source_rate != Some(input.audio.sample_rate) {
                        resampler = SincStreamAudioResampler::new();
                        source_rate = Some(input.audio.sample_rate);
                    }
                    if rate != input.audio.sample_rate {
                        let pcm = resampler
                            .resample(&input.audio.audio, input.audio.sample_rate, rate)
                            .map_err(|err| Error::new(err.to_string()))?;
                        input.audio = crate::frames::AudioRawData::new(pcm, rate, 1);
                    }
                }
                Ok(Some((frame, (peer, resampler, source_rate))))
            },
        );
        let outgoing = sink::unfold(output, move |output, frame: FrameEnum| async move {
            // RTVI may handshake again after restart_pc. Advertise only the
            // directions available on the active video for this handshake.
            #[cfg(feature = "smallwebrtc-video")]
            let frame = {
                let mut frame = frame;
                let current = output.0.current.borrow();
                video::advertise_capabilities(
                    &mut frame,
                    current.media.video.as_ref(),
                    video_policy,
                );
                frame
            };
            output.send(&frame).await?;
            Ok(output)
        });
        #[cfg(feature = "smallwebrtc-video")]
        let processors = {
            let mut processors = processors;
            processors.insert(0, Box::new(ImageRequestInput::new(transport_session)));
            processors
        };
        super::driver::run(
            processors,
            params,
            super::driver::SessionRtvi(Some(options)),
            frames,
            Some,
            |event| Some(OutputTransportMessageUrgentFrame::new(event).into()),
            outgoing,
        )
        .await
    }
    .await;
    let closed = peer.close().await;
    result.and(closed)
}
