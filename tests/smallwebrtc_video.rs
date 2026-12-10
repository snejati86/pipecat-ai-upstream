// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

#![cfg(feature = "smallwebrtc-video")]

use std::collections::{HashSet, VecDeque};
use std::process::Stdio;
use std::sync::atomic::{AtomicU8, Ordering};
use std::time::Duration;

use pipecat::frames::{
    OutputImageRawFrame, OutputTransportMessageFrame, UserImageRawFrame, UserImageRequestFrame,
};
use pipecat::prelude::*;
use pipecat::session::smallwebrtc::{
    run_smallwebrtc_session, SmallWebRtcPeer, SmallWebRtcVideoInputMode, SmallWebRtcVideoSource,
};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::Command;

const WIDTH: usize = 160;
const HEIGHT: usize = 96;
const COLORS: [[u8; 3]; 4] = [[190, 45, 50], [45, 185, 70], [45, 70, 195], [190, 175, 50]];

const SCREEN_COLORS: [[u8; 3]; 4] = [
    [165, 45, 180],
    [40, 175, 180],
    [185, 105, 40],
    [85, 60, 175],
];

struct CameraEcho {
    id: u64,
    name: &'static str,
    pc_id: String,
    observed: Arc<AtomicU8>,
    last_camera_pts: Option<u64>,
    last_screen_pts: Option<u64>,
}

impl_processor!(CameraEcho);

fn matches_layout(
    rgb: &[u8],
    (width, height): (usize, usize),
    colors: &[[u8; 3]; 4],
    phase: usize,
) -> bool {
    (0..4).all(|quadrant| {
        let x = width / 4 + quadrant % 2 * width / 2;
        let y = height / 4 + quadrant / 2 * height / 2;
        let index = 3 * (y * width + x);
        rgb[index..index + 3]
            .iter()
            .zip(colors[(quadrant + phase) % 4])
            .all(|(actual, expected)| actual.abs_diff(expected) <= 36)
    })
}

#[derive(Default)]
struct CaptureAudit {
    id: u64,
    name: &'static str,
    pc_id: String,
    begun: bool,
    ordinary_before: usize,
    ordinary_after: usize,
    camera_request: Option<UserImageRequestFrame>,
    screen_requests: VecDeque<UserImageRequestFrame>,
    fulfilled_camera: usize,
    fulfilled_screen: usize,
    image_ids: HashSet<u64>,
    first_notified: bool,
    saw_initial_layout: bool,
    requested_new_layout: bool,
    saw_new_layout: bool,
}

impl_processor!(CaptureAudit);

impl CaptureAudit {
    fn request(user: &str, source: Option<&str>, index: u64) -> UserImageRequestFrame {
        let mut request = UserImageRequestFrame::new(user.to_owned());
        request.video_source = source.map(str::to_owned);
        request.text = Some(format!("describe capture {index}"));
        request.append_to_context = Some(index.is_multiple_of(2));
        request.function_name = Some("describe_display".to_owned());
        request.tool_call_id = Some(format!("call-{index}"));
        request.set_pts(Some(9_000 + index));
        request
            .metadata_mut()
            .insert("request-index".into(), serde_json::json!(index));
        request
    }

    fn ask_screen(&mut self, index: u64, ctx: &ProcessorContext) {
        let request = Self::request(&self.pc_id, Some("screenVideo"), index);
        self.screen_requests.push_back(request.clone());
        ctx.send_upstream(request.into());
    }

    fn begin_requests(&mut self, ctx: &ProcessorContext) {
        ctx.send_upstream(Self::request("unrelated-peer", Some("screenVideo"), 8).into());
        ctx.send_upstream(Self::request(&self.pc_id, Some("absent"), 9).into());
        let request = Self::request(&self.pc_id, None, 0);
        self.camera_request = Some(request.clone());
        ctx.send_upstream(request.into());
        self.ask_screen(1, ctx);
        self.ask_screen(2, ctx);
    }

    fn inspect(&mut self, image: &UserImageRawFrame, ctx: &ProcessorContext) {
        let source = image.transport_source().expect("captured source");
        if let Some(request) = image.request.as_deref() {
            let expected = match source {
                "screenVideo" => {
                    assert_eq!(image.image.size, (128, 80));
                    if matches_layout(&image.image.image, (128, 80), &SCREEN_COLORS, 0) {
                        self.saw_initial_layout = true;
                    }
                    if matches_layout(&image.image.image, (128, 80), &SCREEN_COLORS, 2) {
                        assert!(
                            self.requested_new_layout,
                            "new screen received before it was sent"
                        );
                        self.saw_new_layout = true;
                    }
                    self.fulfilled_screen += 1;
                    self.screen_requests
                        .pop_front()
                        .expect("one screen image per request")
                }
                "camera" => {
                    assert_eq!(image.image.size, (WIDTH as u32, HEIGHT as u32));
                    assert!((0..3).any(|phase| matches_layout(
                        &image.image.image,
                        (WIDTH, HEIGHT),
                        &COLORS,
                        phase
                    )));
                    self.fulfilled_camera += 1;
                    self.camera_request
                        .take()
                        .expect("one default camera request")
                }
                _ => panic!("unexpected image source {source}"),
            };
            assert_eq!(image.user_id, self.pc_id);
            assert_eq!(
                request.id(),
                expected.id(),
                "requests answered in FIFO order"
            );
            assert_eq!(request.user_id, self.pc_id);
            assert_eq!(request.video_source.as_deref(), Some(source));
            assert_eq!(request.text, expected.text);
            assert_eq!(request.append_to_context, expected.append_to_context);
            assert_eq!(request.function_name, expected.function_name);
            assert_eq!(request.tool_call_id, expected.tool_call_id);
            assert_eq!(request.pts(), expected.pts());
            assert_eq!(request.metadata(), expected.metadata());
            assert_eq!(image.text, expected.text);
            assert_eq!(image.append_to_context, expected.append_to_context);
            assert_ne!(image.id(), request.id());
            assert!(
                self.image_ids.insert(image.id()),
                "duplicate response frame ID"
            );
            if self.screen_requests.is_empty() && self.fulfilled_screen >= 2 {
                // SCTP and the independently jitter-buffered video stream have no
                // cross-stream ordering. Each retry is a new request for one frame.
                let still_waiting =
                    !self.saw_initial_layout || (self.requested_new_layout && !self.saw_new_layout);
                if source == "screenVideo" && still_waiting {
                    assert!(self.fulfilled_screen < 42, "screen layout did not arrive within 42 requested frames (initial={}, changed={})", self.saw_initial_layout, self.saw_new_layout);
                    self.ask_screen(100 + self.fulfilled_screen as u64, ctx);
                } else if !self.first_notified
                    && self.fulfilled_camera == 1
                    && self.saw_initial_layout
                {
                    self.first_notified = true;
                    ctx.send_downstream(
                        OutputTransportMessageFrame::new(serde_json::json!(
                            {"type":"first-captures","camera":1,"screen":self.fulfilled_screen}
                        ))
                        .into(),
                    );
                }
            }
        } else {
            assert_eq!(
                source, "camera",
                "unsolicited frame from request-only screen"
            );
            if self.begun {
                self.ordinary_before += 1;
                if self.ordinary_before == 6 {
                    self.begin_requests(ctx);
                }
            }
            if self.saw_new_layout {
                self.ordinary_after += 1;
                if self.ordinary_after == 6 {
                    ctx.send_downstream(
                        OutputTransportMessageFrame::new(serde_json::json!(
                            {"type":"all-captures","camera":1,"screen":self.fulfilled_screen}
                        ))
                        .into(),
                    );
                }
            }
        }
    }
}

#[async_trait]
impl Processor for CaptureAudit {
    fn id(&self) -> u64 {
        self.id
    }
    fn name(&self) -> &str {
        self.name
    }

    async fn process(
        &mut self,
        frame: FrameEnum,
        direction: FrameDirection,
        ctx: &ProcessorContext,
    ) {
        match &frame {
            FrameEnum::InputTransportMessage(message)
                if message.message["type"] == "begin-captures" =>
            {
                assert!(!self.begun);
                self.begun = true;
            }
            FrameEnum::InputTransportMessage(message)
                if message.message["type"] == "capture-new-screen" =>
            {
                assert!(self.first_notified && !self.requested_new_layout);
                self.requested_new_layout = true;
                self.ask_screen(3, ctx);
            }
            FrameEnum::UserImageRaw(image) => self.inspect(image, ctx),
            _ => {}
        }
        ctx.send(frame, direction);
    }
}

struct TrackStatusAudit {
    id: u64,
    name: &'static str,
    peer: String,
    request: Option<UserImageRequestFrame>,
    stage: u8,
    camera_frames: usize,
}

impl_processor!(TrackStatusAudit);

impl TrackStatusAudit {
    fn request_screen(&mut self, ctx: &ProcessorContext) {
        let request = CaptureAudit::request(&self.peer, Some("screenVideo"), self.stage.into());
        self.request = Some(request.clone());
        ctx.send_upstream(request.into());
    }

    fn acknowledge(kind: &str, ctx: &ProcessorContext) {
        ctx.send_downstream(
            OutputTransportMessageFrame::new(serde_json::json!({
                "track-status-check": kind
            }))
            .into(),
        );
    }
}

#[async_trait]
impl Processor for TrackStatusAudit {
    fn id(&self) -> u64 {
        self.id
    }

    fn name(&self) -> &str {
        self.name
    }

    async fn process(
        &mut self,
        frame: FrameEnum,
        direction: FrameDirection,
        ctx: &ProcessorContext,
    ) {
        match &frame {
            FrameEnum::InputTransportMessage(frame) if frame.message["ask-for-screen"] == true => {
                assert!(matches!(self.stage, 0 | 2 | 4));
                self.stage += 1;
                self.camera_frames = 0;
                self.request_screen(ctx);
            }
            FrameEnum::Error(error) if matches!(self.stage, 1 | 3) => {
                let request = self.request.take().expect("pending screen request");
                assert_eq!(error.metadata()["request_id"], request.id());
                assert!(error.error.contains("turned off"));
                assert!(!error.fatal);
                self.stage += 1;
                self.camera_frames = 0;
                if self.stage == 4 {
                    Self::acknowledge("disabled-request-failed", ctx);
                }
            }
            FrameEnum::UserImageRaw(image) if image.transport_source() == Some("camera") => {
                self.camera_frames += 1;
                if self.stage == 1 && self.camera_frames == 6 {
                    Self::acknowledge("pending-screen-request", ctx);
                }
                if self.stage == 2 && self.camera_frames == 6 {
                    Self::acknowledge("camera-still-active", ctx);
                }
            }
            FrameEnum::UserImageRaw(image) if image.transport_source() == Some("screenVideo") => {
                assert_eq!(self.stage, 5, "control failed to suppress screen capture");
                let request = self.request.take().expect("new screen request");
                assert_eq!(image.request.as_ref().unwrap().id(), request.id());
                self.stage = 6;
                Self::acknowledge("enabled-request-completed", ctx);
            }
            _ => {}
        }
        ctx.send(frame, direction);
    }
}

#[async_trait]
impl Processor for CameraEcho {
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
        match frame {
            FrameEnum::UserImageRaw(f) => {
                assert_eq!(f.user_id, self.pc_id);
                let is_screen = match f.transport_source() {
                    Some("screenVideo") => true,
                    Some("camera") => false,
                    other => panic!("unexpected video source: {other:?}"),
                };
                let (size, colors, last_pts) = if is_screen {
                    ((128, 80), &SCREEN_COLORS, &mut self.last_screen_pts)
                } else {
                    ((WIDTH, HEIGHT), &COLORS, &mut self.last_camera_pts)
                };
                let pts = f.pts().expect("source RTP timestamp");
                if let Some(last) = last_pts.replace(pts) {
                    assert!(pts > last);
                }
                assert_eq!(f.image.size, (size.0 as u32, size.1 as u32));
                assert_eq!(f.image.format.as_deref(), Some("RGB"));
                assert_eq!(f.image.image.len(), size.0 * size.1 * 3);
                if let Some(phase) =
                    (0..3).find(|p| matches_layout(&f.image.image, size, colors, *p))
                {
                    let bit = 1 << (phase + if is_screen { 3 } else { 0 });
                    let previous = self.observed.fetch_or(bit, Ordering::Relaxed);
                    if is_screen && previous & bit == 0 {
                        ctx.send_downstream(
                            OutputTransportMessageFrame::new(
                                serde_json::json!({"source":"screenVideo","phase":phase}),
                            )
                            .into(),
                        );
                    }
                }
                if is_screen {
                    return;
                }
                let mut rgb = f.image.image;
                for pixel in rgb.as_chunks_mut::<3>().0 {
                    pixel.rotate_right(1);
                }
                let mut echo = OutputImageRawFrame::new(rgb, f.image.size, Some("RGB".into()));
                echo.fields.pts = f.fields.pts;
                ctx.send_downstream(echo.into());
            }
            FrameEnum::InputAudioRaw(f) => {
                assert_eq!((f.audio.sample_rate, f.audio.num_channels), (24_000, 1));
                ctx.send_downstream(OutputAudioRawFrame::new(f.audio.audio, 24_000, 1).into());
            }
            FrameEnum::InputTransportMessage(f) => {
                ctx.send_downstream(
                    OutputTransportMessageFrame::new(serde_json::json!({"received": f.message}))
                        .into(),
                );
            }
            other => ctx.send(other, direction),
        }
    }
}

#[tokio::test]
#[ignore = "requires Python aiortc>=1.17,<2, PyAV and NumPy"]
async fn aiortc_h264_camera_audio_and_messages() {
    exercise_video(None).await;
}

#[tokio::test]
#[ignore = "requires Python aiortc>=1.17,<2, PyAV and NumPy"]
async fn aiortc_h264_camera_and_screen_share_one_connection() {
    exercise_video(Some("--screen")).await;
}

#[tokio::test]
#[ignore = "requires Python aiortc>=1.17,<2, PyAV and NumPy"]
async fn aiortc_h264_camera_rejects_vp8_only_screen() {
    exercise_video(Some("--vp8-screen")).await;
}

#[tokio::test]
#[ignore = "requires Python aiortc>=1.17,<2, PyAV and NumPy"]
async fn aiortc_request_only_screen_and_default_camera() {
    exercise_video(Some("--image-requests")).await;
}

#[tokio::test]
#[ignore = "requires Python aiortc>=1.17,<2, PyAV, NumPy, and Pipecat 1.18"]
async fn aiortc_track_status_cancels_screen_requests_and_preserves_camera() {
    exercise_video(Some("--track-status")).await;
}

async fn exercise_video(mode: Option<&str>) {
    // Each live fixture starts independent video encoders and a peer connection.
    // Keep their realtime media deadlines independent of one another.
    static LIVE_VIDEO_PEER: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
    let _peer_slot = LIVE_VIDEO_PEER.lock().await;
    tokio::time::timeout(Duration::from_secs(45), async {
        let python = std::env::var_os("PIPECAT_WEBRTC_PYTHON").unwrap_or_else(|| "python3".into());
        let mut client = Command::new(python)
            .arg(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/tests/smallwebrtc_video_peer.py"
            ))
            .args(mode)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .expect("start aiortc camera peer");
        let mut offers = BufReader::new(client.stdout.take().unwrap()).lines();
        let offer: serde_json::Value =
            serde_json::from_str(&offers.next_line().await.unwrap().unwrap()).unwrap();
        assert_eq!(offer["type"], "offer");
        let (mut peer, answer) = SmallWebRtcPeer::accept_offer(
            offer["sdp"].as_str().unwrap().to_owned(),
            Default::default(),
        )
        .await
        .expect("negotiate audio, camera and data");
        let mut input = client.stdin.take().unwrap();
        input
            .write_all(&serde_json::to_vec(&answer).unwrap())
            .await
            .unwrap();
        input.write_all(b"\n").await.unwrap();
        input.shutdown().await.unwrap();
        let mut processors: Vec<Box<dyn Processor>> = Vec::new();
        if mode == Some("--image-requests") {
            peer.set_video_on_request_only(SmallWebRtcVideoSource::Screen, true);
            processors.push(Box::new(CaptureAudit {
                id: obj_id(),
                name: "Image requests",
                pc_id: answer.pc_id.clone(),
                ..Default::default()
            }));
        }
        if mode == Some("--track-status") {
            peer.signaling().set_video_input_mode(
                SmallWebRtcVideoSource::Camera,
                SmallWebRtcVideoInputMode::Sampled(std::num::NonZeroU32::new(5).unwrap()),
            );
            peer.set_video_on_request_only(SmallWebRtcVideoSource::Screen, true);
            processors.push(Box::new(TrackStatusAudit {
                id: obj_id(),
                name: "Track status",
                peer: answer.pc_id.clone(),
                request: None,
                stage: 0,
                camera_frames: 0,
            }));
        }
        let observed = Arc::new(AtomicU8::default());
        let processor = CameraEcho {
            id: obj_id(),
            name: "Camera echo",
            pc_id: answer.pc_id,
            observed: observed.clone(),
            last_camera_pts: None,
            last_screen_pts: None,
        };
        processors.push(Box::new(processor));
        let params = SessionParams {
            enable_mute: false,
            pipeline_sample_rate: 24_000,
            ..Default::default()
        };
        let verify_client = async {
            assert!(
                client.wait().await.unwrap().success(),
                "aiortc media and data validation"
            );
        };
        let (session, ()) = tokio::join!(
            run_smallwebrtc_session(peer, processors, params, Default::default()),
            verify_client
        );
        session.expect("finish camera session");
        assert_eq!(
            observed.load(Ordering::Relaxed),
            match mode {
                Some("--screen") => 0b11_1111,
                Some("--image-requests") => 0b10_1111,
                Some("--track-status") => 0b1111,
                _ => 0b111,
            },
            "missing decoded video patterns"
        );
    })
    .await
    .expect("camera interoperability deadline");
}

#[tokio::test]
async fn vp8_only_camera_offer_preserves_opus_and_data() {
    use webrtc::api::media_engine::{MediaEngine, MIME_TYPE_OPUS, MIME_TYPE_VP8};
    use webrtc::api::APIBuilder;
    use webrtc::rtp_transceiver::rtp_codec::{
        RTCRtpCodecCapability, RTCRtpCodecParameters, RTPCodecType,
    };
    use webrtc::sdp::description::session::SessionDescription;

    tokio::time::timeout(Duration::from_secs(25), async {
        let mut media = MediaEngine::default();
        for (kind, mime, payload, rate, channels) in [
            (RTPCodecType::Audio, MIME_TYPE_OPUS, 111, 48_000, 2),
            (RTPCodecType::Video, MIME_TYPE_VP8, 96, 90_000, 0),
        ] {
            media
                .register_codec(
                    RTCRtpCodecParameters {
                        capability: RTCRtpCodecCapability {
                            mime_type: mime.to_owned(),
                            clock_rate: rate,
                            channels,
                            ..Default::default()
                        },
                        payload_type: payload,
                        ..Default::default()
                    },
                    kind,
                )
                .unwrap();
        }
        let client = APIBuilder::new()
            .with_media_engine(media)
            .build()
            .new_peer_connection(Default::default())
            .await
            .unwrap();
        client
            .add_transceiver_from_kind(RTPCodecType::Audio, None)
            .await
            .unwrap();
        client
            .add_transceiver_from_kind(RTPCodecType::Video, None)
            .await
            .unwrap();
        client.create_data_channel("app", None).await.unwrap();
        let offer = client.create_offer(None).await.unwrap();
        assert!(offer.sdp.to_ascii_lowercase().contains("vp8/90000"));
        assert!(!offer.sdp.to_ascii_lowercase().contains("h264/"));
        let (mut peer, answer) = SmallWebRtcPeer::accept_offer(offer.sdp, Default::default())
            .await
            .expect("an unsupported camera codec should still permit audio and data");
        let sdp = SessionDescription::unmarshal(&mut std::io::Cursor::new(answer.sdp.as_bytes()))
            .unwrap();
        let section = |kind: &str| {
            sdp.media_descriptions
                .iter()
                .find(|m| m.media_name.media == kind)
                .unwrap()
        };
        let audio = section("audio");
        assert!(audio.media_name.port.value > 0 && audio.attribute("sendrecv").is_some());
        assert_eq!(audio.media_name.formats, ["111"]);
        let opus = sdp.get_codec_for_payload_type(111).unwrap();
        assert!(opus.name.eq_ignore_ascii_case("opus"));
        assert_eq!(opus.clock_rate, 48_000);
        let video = section("video");
        assert_eq!(video.media_name.port.value, 0);
        assert!(video.has_attribute("inactive"));
        assert!(video.attribute("mid").flatten().is_some());
        assert_eq!(video.media_name.formats, ["96"]);
        assert_eq!(video.attribute("rtpmap").flatten(), Some("96 VP8/90000"));
        assert!(!answer.sdp.to_ascii_lowercase().contains("h264/"));
        let data = section("application");
        assert!(data.media_name.port.value > 0);
        assert!(data
            .media_name
            .formats
            .iter()
            .any(|s| s == "webrtc-datachannel"));
        peer.close().await.unwrap();
        client.close().await.unwrap();
    })
    .await
    .expect("VP8-only offer deadline");
}
