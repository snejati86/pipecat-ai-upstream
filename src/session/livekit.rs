// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! LiveKit SFU participant with mono PCM audio and reliable room messages.
//! The caller supplies a room-scoped join token with publish and subscribe grants.

mod camera;
mod dtmf;
mod mixer;
mod video_output;
use camera::LiveKitVideoSource as Source;
pub use camera::{
    LiveKitCameraMode, LiveKitVideoCapture, LiveKitVideoInputMode, LiveKitVideoSource,
};
pub use video_output::{LiveKitVideoFormat, LiveKitVideoOutput};

use ::livekit::{
    prelude::{
        DataPacket, LocalAudioTrack, LocalTrack, Participant, RemoteTrack, RemoteTrackPublication,
        Room, RoomError, RoomEvent, RoomOptions, TrackKind, TrackPublication, TrackPublishOptions,
        TrackSid, TrackSource,
    },
    webrtc::{
        audio_frame::AudioFrame,
        audio_source::{native::NativeAudioSource, RtcAudioSource},
        audio_stream::native::NativeAudioStream,
    },
};
use futures_util::{
    future::{AbortHandle, AbortRegistration},
    sink,
    stream::{self, Abortable, BoxStream, SelectAll},
    StreamExt,
};
use std::{borrow::Cow, collections::HashMap, error::Error, time::Duration};
use tokio::{sync::mpsc, time::Instant};

pub use super::rtvi::RtviOptions;
use super::SessionParams;
use crate::audio::{resampler::SincStreamAudioResampler, utils::mix_channels};
use crate::frames::{
    AudioRawData, BotConnectedFrame, ClientConnectedFrame, Frame, FrameEnum, InputAudioRawFrame,
    InputDTMFFrame, InputTransportMessageFrame, OutputTransportMessageUrgentFrame,
};
use crate::processors::Processor;

pub type LiveKitError = Box<dyn Error + Send + Sync>;
const TRACK_RATE: u32 = 48_000;

// A cancelled session future still needs to disconnect its SDK participant.
struct JoinedRoom(Option<Room>);

impl Drop for JoinedRoom {
    fn drop(&mut self) {
        if let (Some(room), Ok(runtime)) = (self.0.take(), tokio::runtime::Handle::try_current()) {
            runtime.spawn(async move {
                let _ = room.close().await;
            });
        }
    }
}

struct ParticipantPcm {
    identity: String,
    pcm: Vec<u8>,
}

struct RoomInput {
    events: mpsc::Receiver<(Duration, RoomEvent)>,
    joined_at: Duration,
    initial_clients: usize,
    audio: SelectAll<BoxStream<'static, Result<ParticipantPcm, LiveKitError>>>,
    readers: HashMap<TrackSid, (String, AbortHandle)>,
    mixed: Option<mixer::MixedInput>,
    video_inputs: camera::VideoInput,
    rate: u32,
}

impl RoomInput {
    fn subscribe(&self, publication: &RemoteTrackPublication) {
        if publication.kind() == TrackKind::Audio
            || (publication.kind() == TrackKind::Video
                && self
                    .video_inputs
                    .subscribes(Source::from_publication(publication.source())))
        {
            publication.set_subscribed(true);
        }
    }

    fn audio_stream(
        track: ::livekit::prelude::RemoteAudioTrack,
        identity: String,
        rate: u32,
        cancel: AbortRegistration,
    ) -> BoxStream<'static, Result<ParticipantPcm, LiveKitError>> {
        let mut resampler = SincStreamAudioResampler::new();
        let stream =
            NativeAudioStream::new(track.rtc_track(), TRACK_RATE as i32, 1).map(move |audio| {
                let bytes: Vec<u8> = audio
                    .data
                    .iter()
                    .flat_map(|sample| sample.to_le_bytes())
                    .collect();
                let pcm = if audio.sample_rate == rate {
                    bytes
                } else {
                    resampler.resample(&bytes, audio.sample_rate, rate)?
                };
                Ok(ParticipantPcm {
                    identity: identity.clone(),
                    pcm,
                })
            });
        Abortable::new(stream, cancel).boxed()
    }

    fn remove_participant(&mut self, identity: &str) {
        self.readers.retain(|_, (id, reader)| {
            if id == identity {
                reader.abort();
                return false;
            }
            true
        });
        if let Some(mixed) = &mut self.mixed {
            mixed.remove(identity);
        }
    }

    fn remove_track(&mut self, sid: &TrackSid) {
        if let Some((id, reader)) = self.readers.remove(sid) {
            reader.abort();
            if let Some(mixed) = &mut self.mixed {
                mixed.remove(&id);
            }
        }
    }

    async fn next(&mut self) -> Option<Result<FrameEnum, LiveKitError>> {
        loop {
            if self.initial_clients > 0 {
                self.initial_clients -= 1;
                return Some(Ok(ClientConnectedFrame::with_elapsed(self.joined_at).into()));
            }
            if let Some(frame) = self.mixed.as_mut().and_then(|mix| mix.ready.pop_front()) {
                return Some(Ok(frame.into()));
            }
            let (observed_at, event) = tokio::select! {
                event = self.events.recv() => event?,
                Some(image) = self.video_inputs.next(), if self.video_inputs.ready() => return Some(Ok(image)),
                Some(frame) = self.audio.next(), if !self.audio.is_empty() => {
                    let audio = match frame {
                        Ok(audio) => audio,
                        Err(error) => return Some(Err(error)),
                    };
                    if let Some(mix) = &mut self.mixed {
                        if let Err(error) = mix.push(&audio.identity, &audio.pcm, self.rate) {
                            return Some(Err(error.into()));
                        }
                        continue;
                    }
                    if audio.pcm.is_empty() { continue; }
                    let mut frame = InputAudioRawFrame::new(audio.pcm, self.rate, 1);
                    frame.set_transport_source(Some(audio.identity));
                    return Some(Ok(frame.into()));
                }
            };
            match event {
                RoomEvent::Connected {
                    participants_with_tracks,
                } => {
                    self.initial_clients = participants_with_tracks.len();
                    for (_, publications) in participants_with_tracks {
                        for publication in publications {
                            self.subscribe(&publication);
                        }
                    }
                }
                RoomEvent::ParticipantConnected(_) => {
                    return Some(Ok(ClientConnectedFrame::with_elapsed(observed_at).into()));
                }
                RoomEvent::TrackPublished { publication, .. } => self.subscribe(&publication),
                RoomEvent::TrackSubscribed {
                    track: RemoteTrack::Audio(track),
                    participant,
                    ..
                } => {
                    let id = participant.identity().to_string();
                    if self.mixed.is_some() {
                        self.remove_participant(&id);
                    }
                    let sid = track.sid();
                    self.remove_track(&sid);
                    let (cancel, registration) = AbortHandle::new_pair();
                    self.readers.insert(sid, (id.clone(), cancel));
                    let rate = if self.mixed.is_some() {
                        TRACK_RATE
                    } else {
                        self.rate
                    };
                    self.audio
                        .push(Self::audio_stream(track, id, rate, registration));
                }
                RoomEvent::TrackSubscribed {
                    track: RemoteTrack::Video(track),
                    publication,
                    participant,
                } if self
                    .video_inputs
                    .subscribes(Source::from_publication(publication.source())) =>
                {
                    self.video_inputs.attach(
                        participant.identity().to_string(),
                        Source::from_publication(publication.source()),
                        track,
                        publication.is_muted(),
                    );
                }
                RoomEvent::TrackMuted {
                    participant: Participant::Remote(participant),
                    publication: TrackPublication::Remote(publication),
                } if publication.kind() == TrackKind::Video => {
                    self.video_inputs.set_muted(
                        participant.identity().to_string(),
                        Source::from_publication(publication.source()),
                        &publication.sid(),
                        true,
                    );
                }
                RoomEvent::TrackUnmuted {
                    participant: Participant::Remote(participant),
                    publication: TrackPublication::Remote(publication),
                } if publication.kind() == TrackKind::Video => {
                    self.video_inputs.set_muted(
                        participant.identity().to_string(),
                        Source::from_publication(publication.source()),
                        &publication.sid(),
                        false,
                    );
                }
                RoomEvent::TrackUnsubscribed {
                    publication,
                    participant,
                    ..
                }
                | RoomEvent::TrackUnpublished {
                    publication,
                    participant,
                    ..
                } => {
                    self.remove_track(&publication.sid());
                    if publication.kind() == TrackKind::Video {
                        self.video_inputs.remove_track(
                            participant.identity().to_string(),
                            Source::from_publication(publication.source()),
                            &publication.sid(),
                        );
                    }
                }
                RoomEvent::ParticipantDisconnected(participant) => {
                    let id = participant.identity().to_string();
                    self.remove_participant(&id);
                    self.video_inputs.remove_participant(id);
                }
                RoomEvent::SipDTMFReceived {
                    digit: Some(digit), ..
                } => {
                    if let Some(button) = dtmf::parse(&digit) {
                        return Some(Ok(InputDTMFFrame::new(button).into()));
                    }
                }
                RoomEvent::DataReceived {
                    payload,
                    participant,
                    ..
                } => {
                    if let Ok(message @ serde_json::Value::Object(_)) =
                        serde_json::from_slice(&payload)
                    {
                        let mut frame = InputTransportMessageFrame::new(message);
                        frame.set_transport_source(participant.map(|p| p.identity().to_string()));
                        return Some(Ok(frame.into()));
                    }
                }
                RoomEvent::Disconnected { .. } => return None,
                _ => {}
            }
        }
    }
}

struct RoomOutput<'a> {
    room: &'a Room,
    microphone: NativeAudioSource,
    video: Option<video_output::VideoOutput>,
    resampler: SincStreamAudioResampler,
    input_rate: Option<u32>,
}

impl RoomOutput<'_> {
    async fn capture(&self, bytes: &[u8]) -> Result<(), LiveKitError> {
        // Bound the temporary conversion and preserve sample order for long TTS frames.
        for chunk in bytes.chunks((TRACK_RATE as usize / 10) * 2) {
            let samples: Vec<_> = chunk
                .as_chunks::<2>()
                .0
                .iter()
                .copied()
                .map(i16::from_le_bytes)
                .collect();
            self.microphone
                .capture_frame(&AudioFrame {
                    sample_rate: TRACK_RATE,
                    num_channels: 1,
                    samples_per_channel: samples.len() as u32,
                    data: Cow::Owned(samples),
                })
                .await?;
        }
        Ok(())
    }

    async fn flush(&mut self) -> Result<(), LiveKitError> {
        let tail = self.resampler.flush();
        self.capture(&tail).await?;
        self.resampler = SincStreamAudioResampler::new();
        self.input_rate = None;
        Ok(())
    }

    async fn audio(&mut self, input: &AudioRawData) -> Result<(), LiveKitError> {
        let channels = input.num_channels as usize;
        if input.sample_rate == 0
            || channels == 0
            || !input.audio.len().is_multiple_of(channels * 2)
        {
            return Err("invalid LiveKit PCM16 audio frame".into());
        }
        if self
            .input_rate
            .is_some_and(|rate| rate != input.sample_rate)
        {
            self.flush().await?;
        }
        self.input_rate = Some(input.sample_rate);
        let mono = if channels == 1 {
            Cow::Borrowed(input.audio.as_slice())
        } else {
            Cow::Owned(mix_channels(&input.audio, channels))
        };
        if input.sample_rate == TRACK_RATE {
            return self.capture(&mono).await;
        }
        let bytes = self
            .resampler
            .resample(&mono, input.sample_rate, TRACK_RATE)?;
        self.capture(&bytes).await
    }

    async fn message(
        &self,
        value: &serde_json::Value,
        destination: Option<&str>,
    ) -> Result<(), LiveKitError> {
        let payload = match value {
            serde_json::Value::Object(_) => serde_json::to_vec(value)?,
            serde_json::Value::String(text) => text.as_bytes().to_vec(),
            _ => return Err("LiveKit transport messages must contain an object or string".into()),
        };
        self.room
            .local_participant()
            .publish_data(DataPacket {
                payload,
                reliable: true,
                destination_identities: destination.into_iter().map(Into::into).collect(),
                ..Default::default()
            })
            .await?;
        Ok(())
    }

    async fn send(&mut self, frame: FrameEnum) -> Result<(), LiveKitError> {
        match frame {
            FrameEnum::OutputAudioRaw(f) => self.audio(&f.audio).await?,
            FrameEnum::TTSAudioRaw(f) => self.audio(&f.audio).await?,
            FrameEnum::OutputDTMF(f) => {
                if let Some(event) = dtmf::event(f.button) {
                    // Upstream treats an individual publication failure as nonfatal.
                    if let Err(error) = self.room.local_participant().publish_dtmf(event).await {
                        tracing::warn!(%error, "could not publish LiveKit DTMF");
                    }
                }
            }
            FrameEnum::OutputImageRaw(f) => {
                if let Some(video) = &self.video {
                    video.write(&f.image);
                }
            }
            FrameEnum::OutputTransportMessage(f) => {
                self.message(&f.message, f.transport_destination()).await?
            }
            FrameEnum::OutputTransportMessageUrgent(f) => {
                self.message(&f.message, f.transport_destination()).await?
            }
            FrameEnum::TTSStopped(_) => self.flush().await?,
            FrameEnum::Interruption(_) => {
                self.microphone.clear_buffer();
                self.resampler = SincStreamAudioResampler::new();
                self.input_rate = None;
            }
            _ => {}
        }
        Ok(())
    }
}

/// Audio routing and RTVI configuration for the LiveKit transport.
#[derive(Debug, Clone)]
pub struct LiveKitOptions {
    /// Set to false to mix all participants into a single input stream for one STT/VAD.
    /// The default preserves per-participant audio and its transport_source, like Python 1.18.
    pub audio_in_user_tracks: bool,
    /// Opt in to remote camera frames, continuously or when a processor requests an image.
    pub camera: LiveKitCameraMode,
    /// Capture remote screen-share tracks independently from cameras.
    pub screen: LiveKitVideoInputMode,
    /// Subscribe to remote video and allow an application to override sampling per participant/source.
    /// With this opt-in, sources disabled by default can be captured during the session.
    pub video_capture: Option<LiveKitVideoCapture>,
    /// Opt in to a single published camera for matching OutputImageRawFrames.
    pub video_out: Option<LiveKitVideoOutput>,
    pub rtvi: RtviOptions,
}

impl Default for LiveKitOptions {
    fn default() -> Self {
        Self {
            audio_in_user_tracks: true,
            camera: LiveKitCameraMode::Disabled,
            screen: LiveKitVideoInputMode::Disabled,
            video_capture: None,
            video_out: None,
            rtvi: RtviOptions::default(),
        }
    }
}

/// Join a LiveKit room, publish bot audio, and run a pipeline until it ends or the room disconnects.
/// Incoming audio and JSON frames carry their participant identity in `transport_source`.
/// Set `transport_destination` on outbound messages to address one participant.
pub async fn run_livekit_session(
    url: &str,
    token: &str,
    processors: Vec<Box<dyn Processor>>,
    params: SessionParams,
) -> Result<(), LiveKitError> {
    run_livekit_session_with_options(url, token, processors, params, RtviOptions::default()).await
}

pub async fn run_livekit_session_with_options(
    url: &str,
    token: &str,
    processors: Vec<Box<dyn Processor>>,
    params: SessionParams,
    options: RtviOptions,
) -> Result<(), LiveKitError> {
    run_livekit_session_with_params(
        url,
        token,
        processors,
        params,
        LiveKitOptions {
            rtvi: options,
            ..Default::default()
        },
    )
    .await
}

/// Join with explicit participant audio routing. A mixed input frame has no individual transport_source.
pub async fn run_livekit_session_with_params(
    url: &str,
    token: &str,
    mut processors: Vec<Box<dyn Processor>>,
    params: SessionParams,
    config: LiveKitOptions,
) -> Result<(), LiveKitError> {
    let session_start = Instant::now();
    let LiveKitOptions {
        audio_in_user_tracks,
        camera,
        screen,
        video_capture,
        video_out,
        rtvi: mut options,
    } = config;
    let rate = params.pipeline_sample_rate;
    if rate == 0 {
        return Err("LiveKit input audio sample rate must be positive".into());
    }
    options.capabilities.audio_in.get_or_insert(true);
    options.capabilities.audio_out.get_or_insert(true);
    let mut video_inputs = camera::VideoInput::new(camera, screen);
    if let Some(control) = &video_capture {
        video_inputs.enable_control(control)?;
    }
    let screen_enabled = video_inputs.enabled(Source::Screen);
    options.capabilities.video_in =
        Some(video_capture.is_some() || video_inputs.enabled(Source::Camera) || screen_enabled);
    options.capabilities.screen_in = if video_capture.is_some() && !screen_enabled {
        None
    } else {
        Some(screen_enabled)
    };
    processors.insert(0, Box::new(video_inputs.processor()));
    if let Some(config) = video_out {
        config.validate()?;
    }
    options.capabilities.video_out = Some(video_out.is_some());
    let mut config = RoomOptions::default();
    config.auto_subscribe = false;
    let (room, mut events) = Room::connect(url, token, config).await?;
    let mut joined = JoinedRoom(Some(room));
    let room = joined.0.as_ref().expect("joined room");
    let result = async {
        let microphone = NativeAudioSource::new(Default::default(), TRACK_RATE, 1, 100);
        let track = LocalAudioTrack::create_audio_track(
            "pipecat-microphone",
            RtcAudioSource::Native(microphone.clone()),
        );
        room.local_participant()
            .publish_track(
                LocalTrack::Audio(track),
                TrackPublishOptions {
                    source: TrackSource::Microphone,
                    ..Default::default()
                },
            )
            .await?;
        // Like the 1.18 transport, announce the bot only after its local
        // tracks have been published successfully.
        let joined_at = session_start.elapsed();
        let (timed_tx, timed_rx) = mpsc::channel(64);
        // Timestamp SDK events while the driver prepares the pipeline and
        // schedules its greeting. The relay is scoped to this session future.
        let relay = async move {
            while let Some(event) = events.recv().await {
                if timed_tx
                    .send((session_start.elapsed(), event))
                    .await
                    .is_err()
                {
                    break;
                }
            }
        };
        let video = match video_out {
            Some(config) => Some(video_output::VideoOutput::publish(room, config).await?),
            None => None,
        };
        let input = RoomInput {
            events: timed_rx,
            joined_at,
            initial_clients: 0,
            audio: SelectAll::new(),
            readers: HashMap::new(),
            mixed: (!audio_in_user_tracks).then(mixer::MixedInput::default),
            video_inputs,
            rate,
        };
        let frames = stream::unfold(input, |mut input| async move {
            let frame = input.next().await?;
            Some((frame, input))
        });
        let output = RoomOutput {
            room,
            microphone,
            video,
            resampler: SincStreamAudioResampler::new(),
            input_rate: None,
        };
        let sink = sink::unfold(output, |mut output, frame| async move {
            output.send(frame).await?;
            Ok::<_, LiveKitError>(output)
        });
        let drive = super::driver::run_with_connection(
            processors,
            params,
            Some(options),
            (BotConnectedFrame::with_elapsed(joined_at).into(), frames),
            Some,
            |message| Some(OutputTransportMessageUrgentFrame::new(message).into()),
            sink,
        );
        tokio::pin!(drive);
        tokio::select! {
            result = &mut drive => result,
            () = relay => drive.await,
        }
    }
    .await;
    let room = joined.0.take().expect("joined room");
    let closed = tokio::spawn(async move { room.close().await }).await?;
    match closed {
        Ok(()) | Err(RoomError::AlreadyClosed) => result,
        Err(error) => result.and(Err(error.into())),
    }
}
