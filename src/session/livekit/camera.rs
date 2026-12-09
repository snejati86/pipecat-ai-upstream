// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

mod sampling;
use crate::session::video_sampling::{FrameSchedule, VideoInputMode};
pub use sampling::LiveKitVideoCapture;
use sampling::Overrides;

use std::{
    collections::{HashMap, VecDeque},
    num::NonZeroU32,
    sync::{Arc, Mutex},
    time::Instant,
};

use ::livekit::{
    prelude::{RemoteVideoTrack, TrackSid, TrackSource},
    webrtc::{
        video_frame::{BoxVideoFrame, VideoFormatType},
        video_stream::native::NativeVideoStream,
    },
};
use futures_util::{
    future::AbortHandle,
    stream::{Abortable, BoxStream, SelectAll},
    StreamExt,
};

use crate::frames::{
    ErrorFrame, Frame, FrameEnum, ImageRawData, UserImageRawFrame, UserImageRequestFrame,
};
use crate::processors::{FrameDirection, Processor, ProcessorContext};

/// Capture a remote camera or screen share as RGB24 frames, up to 4096 × 2160 pixels in total.
/// Up to 64 image requests per participant and source can wait for the next available frames.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum LiveKitVideoInputMode {
    #[default]
    Disabled,
    Continuous,
    OnRequest,
    /// Pass frames on the Pipecat sampling schedule and always answer queued snapshots.
    Sampled(NonZeroU32),
}

impl From<LiveKitVideoInputMode> for VideoInputMode {
    fn from(mode: LiveKitVideoInputMode) -> Self {
        match mode {
            LiveKitVideoInputMode::Continuous => Self::Continuous,
            LiveKitVideoInputMode::Sampled(rate) => Self::Sampled(rate),
            LiveKitVideoInputMode::Disabled | LiveKitVideoInputMode::OnRequest => Self::OnRequest,
        }
    }
}

/// Existing camera configuration uses the same per-source capture modes.
pub use LiveKitVideoInputMode as LiveKitCameraMode;

#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
pub enum LiveKitVideoSource {
    Camera,
    Screen,
}

use LiveKitVideoSource as Source;

impl LiveKitVideoSource {
    pub(super) fn from_publication(source: TrackSource) -> Self {
        if source == TrackSource::Screenshare {
            Self::Screen
        } else {
            Self::Camera
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::Camera => "camera",
            Self::Screen => "screenVideo",
        }
    }
}

#[derive(Clone)]
struct Modes {
    overrides: Option<Overrides>,
    camera: LiveKitVideoInputMode,
    screen: LiveKitVideoInputMode,
}

impl Modes {
    fn get(&self, source: Source) -> LiveKitVideoInputMode {
        match source {
            Source::Camera => self.camera,
            Source::Screen => self.screen,
        }
    }
    fn for_track(&self, key: &TrackKey) -> LiveKitVideoInputMode {
        self.overrides
            .as_ref()
            .and_then(|overrides| overrides.lock().unwrap().get(key).copied())
            .unwrap_or_else(|| self.get(key.1))
    }
}

struct InputTrack {
    sid: TrackSid,
    muted: bool,
    cancel: AbortHandle,
    requests: VecDeque<UserImageRequestFrame>,
}

impl InputTrack {
    fn reject_pending(&mut self, source: Source, pending: &mut VecDeque<FrameEnum>) {
        let message = format!("The participant stopped sending {} video", source.name());
        pending.extend(
            self.requests
                .drain(..)
                .map(|request| request_error(&request, &message)),
        );
    }
}

type TrackKey = (String, Source);
type Sources = Arc<Mutex<HashMap<TrackKey, InputTrack>>>;

fn request_error(request: &UserImageRequestFrame, message: &str) -> FrameEnum {
    let mut error = ErrorFrame::non_fatal(message);
    error
        .metadata_mut()
        .insert("request_id".into(), request.id().into());
    error.into()
}

pub(super) struct VideoRequests {
    modes: Modes,
    id: u64,
    name: String,
    sources: Sources,
}

crate::impl_processor!(VideoRequests);

#[async_trait::async_trait]
impl Processor for VideoRequests {
    fn name(&self) -> &str {
        &self.name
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
            (FrameDirection::Upstream, FrameEnum::UserImageRequest(mut request)) => {
                let source = match request
                    .video_source
                    .get_or_insert_with(|| "camera".into())
                    .as_str()
                {
                    "camera" => Source::Camera,
                    "screenVideo" => Source::Screen,
                    _ => {
                        ctx.send_downstream(request_error(
                            &request,
                            "Unsupported LiveKit video source",
                        ));
                        return;
                    }
                };
                let mut sources = self.sources.lock().unwrap();
                let key = (request.user_id.clone(), source);
                let error = match sources.get_mut(&key).filter(|track| !track.muted) {
                    _ if self.modes.for_track(&key) == LiveKitVideoInputMode::Disabled => {
                        "Unsupported LiveKit video source".into()
                    }
                    None => format!("The participant is not sending {} video", source.name()),
                    Some(track) if track.requests.len() >= 64 => {
                        format!("Too many pending {} image requests", source.name())
                    }
                    Some(track) => {
                        track.requests.push_back(request);
                        return;
                    }
                };
                ctx.send_downstream(request_error(&request, &error));
            }
            (direction, other) => ctx.send(other, direction),
        }
    }
}

pub(super) struct VideoInput {
    modes: Modes,
    sources: Sources,
    schedules: HashMap<TrackKey, FrameSchedule>,
    streams: SelectAll<BoxStream<'static, (TrackKey, TrackSid, BoxVideoFrame)>>,
    pending: VecDeque<FrameEnum>,
}

impl VideoInput {
    pub(super) fn new(camera: LiveKitVideoInputMode, screen: LiveKitVideoInputMode) -> Self {
        Self {
            modes: Modes {
                camera,
                screen,
                overrides: None,
            },
            sources: Default::default(),
            schedules: HashMap::new(),
            streams: SelectAll::new(),
            pending: VecDeque::new(),
        }
    }

    pub(super) fn processor(&self) -> VideoRequests {
        VideoRequests {
            modes: self.modes.clone(),
            id: crate::utils::base_object::obj_id(),
            name: "LiveKit image requests".into(),
            sources: self.sources.clone(),
        }
    }

    pub(super) fn enable_control(
        &mut self,
        control: &LiveKitVideoCapture,
    ) -> Result<(), super::LiveKitError> {
        self.modes.overrides = Some(control.bind()?);
        Ok(())
    }
    pub(super) fn subscribes(&self, source: Source) -> bool {
        self.modes.overrides.is_some() || self.enabled(source)
    }

    pub(super) fn enabled(&self, source: Source) -> bool {
        self.modes.get(source) != LiveKitVideoInputMode::Disabled
    }

    pub(super) fn attach(
        &mut self,
        identity: String,
        source: Source,
        track: RemoteVideoTrack,
        muted: bool,
    ) {
        let key = (identity, source);
        self.remove(&key, None);
        self.schedules.entry(key.clone()).or_default();
        let (cancel, registration) = AbortHandle::new_pair();
        let sid = track.sid();
        self.sources.lock().unwrap().insert(
            key.clone(),
            InputTrack {
                sid: sid.clone(),
                muted,
                cancel,
                requests: VecDeque::new(),
            },
        );
        let frames = NativeVideoStream::new(track.rtc_track())
            .map(move |frame| (key.clone(), sid.clone(), frame));
        self.streams
            .push(Abortable::new(frames, registration).boxed());
    }

    pub(super) fn set_muted(
        &mut self,
        identity: String,
        source: Source,
        sid: &TrackSid,
        muted: bool,
    ) {
        let mut tracks = self.sources.lock().unwrap();
        if let Some(track) = tracks
            .get_mut(&(identity, source))
            .filter(|track| &track.sid == sid)
        {
            track.muted = muted;
            if muted {
                track.reject_pending(source, &mut self.pending);
            }
        }
    }

    pub(super) fn remove_participant(&mut self, identity: String) {
        for source in [Source::Camera, Source::Screen] {
            let key = (identity.clone(), source);
            self.remove(&key, None);
            self.schedules.remove(&key);
            if let Some(overrides) = &self.modes.overrides {
                overrides.lock().unwrap().remove(&key);
            }
        }
    }

    pub(super) fn remove_track(&mut self, identity: String, source: Source, sid: &TrackSid) {
        self.remove(&(identity, source), Some(sid));
    }

    fn remove(&mut self, key: &TrackKey, sid: Option<&TrackSid>) {
        let mut sources = self.sources.lock().unwrap();
        if !sources
            .get(key)
            .is_some_and(|track| sid.is_none_or(|sid| sid == &track.sid))
        {
            return;
        }
        let mut track = sources.remove(key).expect("present video track");
        track.cancel.abort();
        track.reject_pending(key.1, &mut self.pending);
    }

    pub(super) fn ready(&self) -> bool {
        !self.pending.is_empty() || !self.streams.is_empty()
    }

    pub(super) async fn next(&mut self) -> Option<FrameEnum> {
        if let Some(event) = self.pending.pop_front() {
            return Some(event);
        }
        while let Some((key, sid, frame)) = self.streams.next().await {
            let request = {
                let mut sources = self.sources.lock().unwrap();
                let Some(source) = sources
                    .get_mut(&key)
                    .filter(|track| track.sid == sid && !track.muted)
                else {
                    continue;
                };
                let request = source.requests.pop_front();
                let schedule = self
                    .schedules
                    .get_mut(&key)
                    .expect("subscribed source has a sampling schedule");
                if !schedule.due(
                    self.modes.for_track(&key).into(),
                    request.is_some(),
                    Instant::now(),
                ) {
                    continue;
                }
                request
            };
            match rgb(&frame) {
                Some(image) => {
                    let mut result = UserImageRawFrame::new(image, key.0);
                    result.set_transport_source(Some(key.1.name().into()));
                    if let Some(request) = request {
                        result.text.clone_from(&request.text);
                        result.append_to_context = request.append_to_context;
                        result.request = Some(Box::new(request));
                    }
                    return Some(result.into());
                }
                None => {
                    if let Some(request) = request {
                        return Some(request_error(
                            &request,
                            "Invalid LiveKit video frame dimensions",
                        ));
                    }
                }
            }
        }
        None
    }
}

fn rgb(frame: &BoxVideoFrame) -> Option<ImageRawData> {
    let buffer = frame.buffer.as_ref();
    let (width, height) = (buffer.width(), buffer.height());
    let pixels = width.checked_mul(height)?;
    if pixels == 0 || pixels > 4096 * 2160 {
        return None;
    }
    let mut bytes = vec![0; pixels as usize * 4];
    // libyuv's ABGR output stores R, G, B, A bytes in memory.
    buffer.to_argb(
        VideoFormatType::ABGR,
        &mut bytes,
        width * 4,
        width as i32,
        height as i32,
    );
    // Compact RGBA in place to avoid allocating a second full-size frame.
    for i in 1..pixels as usize {
        bytes.copy_within(i * 4..i * 4 + 3, i * 3);
    }
    bytes.truncate(pixels as usize * 3);
    Some(ImageRawData {
        image: bytes,
        size: (width, height),
        format: Some("RGB".into()),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use ::livekit::webrtc::video_frame::{I420Buffer, VideoFrame, VideoRotation};

    #[test]
    fn native_i420_uses_rgb_byte_order() {
        let mut buffer = I420Buffer::new(8, 4);
        let (y, u, v) = buffer.data_mut();
        y.fill(81);
        u.fill(90);
        v.fill(240);
        let frame = VideoFrame::new(VideoRotation::VideoRotation0, Box::new(buffer) as _);
        let image = rgb(&frame).unwrap();
        assert_eq!(image.size, (8, 4));
        assert_eq!(image.format.as_deref(), Some("RGB"));
        assert_eq!(image.image.len(), 8 * 4 * 3);
        assert!(image
            .image
            .as_chunks::<3>()
            .0
            .iter()
            .all(|p| p[0] >= 245 && p[1] <= 5 && p[2] <= 5));
    }

    #[tokio::test]
    async fn unpublishing_superseded_track_preserves_camera_requests() {
        let mut cameras = VideoInput::new(
            LiveKitVideoInputMode::OnRequest,
            LiveKitVideoInputMode::Disabled,
        );
        let current = TrackSid::try_from("TR_current".to_owned()).unwrap();
        let old = TrackSid::try_from("TR_old".to_owned()).unwrap();
        let (cancel, _) = AbortHandle::new_pair();
        let request = UserImageRequestFrame::new("alice".to_owned());
        let request_id = request.id();
        cameras.sources.lock().unwrap().insert(
            ("alice".to_owned(), Source::Camera),
            InputTrack {
                sid: current.clone(),
                muted: false,
                cancel,
                requests: VecDeque::from([request]),
            },
        );
        cameras.remove_track("alice".into(), Source::Camera, &old);
        assert!(!cameras.ready());
        cameras.remove_track("alice".into(), Source::Camera, &current);
        let Some(FrameEnum::Error(error)) = cameras.next().await else {
            panic!("pending request should fail")
        };
        assert_eq!(error.metadata()["request_id"], request_id);
        assert!(!error.fatal);
        assert!(!cameras.ready());
    }

    #[tokio::test]
    async fn removing_one_video_source_preserves_the_other_sources_request() {
        let mut input = VideoInput::new(
            LiveKitVideoInputMode::OnRequest,
            LiveKitVideoInputMode::Continuous,
        );
        let camera_sid = TrackSid::try_from("TR_camera".to_owned()).unwrap();
        let screen_sid = TrackSid::try_from("TR_screen".to_owned()).unwrap();
        let mut requests = Vec::new();
        for (source, sid) in [
            (Source::Camera, camera_sid),
            (Source::Screen, screen_sid.clone()),
        ] {
            let request = UserImageRequestFrame::new("alice".into());
            requests.push(request.id());
            let (cancel, _) = AbortHandle::new_pair();
            input.sources.lock().unwrap().insert(
                ("alice".into(), source),
                InputTrack {
                    sid,
                    muted: false,
                    cancel,
                    requests: VecDeque::from([request]),
                },
            );
        }
        input.remove_track("alice".into(), Source::Screen, &screen_sid);
        let Some(FrameEnum::Error(screen)) = input.next().await else {
            panic!("missing screen error")
        };
        assert_eq!(screen.metadata()["request_id"], requests[1]);
        assert!(!input.ready());
        input.remove_participant("alice".into());
        let Some(FrameEnum::Error(camera)) = input.next().await else {
            panic!("missing camera error")
        };
        assert_eq!(camera.metadata()["request_id"], requests[0]);
        assert!(!input.ready());
    }

    #[test]
    fn enabling_screen_capture_only_subscribes_to_screen_video() {
        let input = VideoInput::new(
            LiveKitVideoInputMode::Disabled,
            LiveKitVideoInputMode::Continuous,
        );
        assert!(input.enabled(Source::from_publication(TrackSource::Screenshare)));
        assert!(!input.enabled(Source::from_publication(TrackSource::Camera)));
        assert!(!input.enabled(Source::from_publication(TrackSource::Unknown)));
    }

    #[tokio::test]
    async fn disabled_video_returns_correlated_errors_for_both_sources() {
        let input = VideoInput::new(
            LiveKitVideoInputMode::Disabled,
            LiveKitVideoInputMode::Disabled,
        );
        let mut processor = input.processor();
        let (down, mut errors) = tokio::sync::mpsc::unbounded_channel();
        let (up, _) = tokio::sync::mpsc::unbounded_channel();
        let ctx = ProcessorContext::new(down, up, tokio_util::sync::CancellationToken::new(), 0);
        for source in [None, Some("screenVideo".to_owned())] {
            let mut request = UserImageRequestFrame::new("alice".into());
            request.video_source = source;
            let id = request.id();
            processor
                .process(request.into(), FrameDirection::Upstream, &ctx)
                .await;
            let FrameEnum::Error(error) = errors.try_recv().unwrap() else {
                panic!("missing correlated error")
            };
            assert_eq!(error.metadata()["request_id"], id);
            assert!(!error.fatal);
        }
    }
    #[tokio::test]
    async fn muting_a_source_finishes_queued_requests_and_unmute_resumes_capture() {
        let mut input = VideoInput::new(
            LiveKitVideoInputMode::Disabled,
            LiveKitVideoInputMode::OnRequest,
        );
        let sid = TrackSid::try_from("TR_screen".to_owned()).unwrap();
        let (cancel, _) = AbortHandle::new_pair();
        let queued = UserImageRequestFrame::new("alice".into());
        let id = queued.id();
        let key = ("alice".to_owned(), Source::Screen);
        input.sources.lock().unwrap().insert(
            key.clone(),
            InputTrack {
                sid: sid.clone(),
                muted: false,
                cancel,
                requests: VecDeque::from([queued]),
            },
        );
        input.set_muted(key.0.clone(), key.1, &sid, true);
        let Some(FrameEnum::Error(error)) = input.next().await else {
            panic!("missing mute error")
        };
        assert_eq!(error.metadata()["request_id"], id);
        assert!(!error.fatal);
        assert!(input.sources.lock().unwrap()[&key].muted);
        input.set_muted(key.0.clone(), key.1, &sid, false);
        let sources = input.sources.lock().unwrap();
        assert!(!sources[&key].muted);
        assert!(sources[&key].requests.is_empty());
    }
}
