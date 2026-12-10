// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! Shared pipeline lifecycle, playback and RTVI handling for network sessions.

#[path = "playback_progress.rs"]
mod playback_progress;
use playback_progress::{pcm_duration, PlaybackProgress};

use futures_util::{pin_mut, Sink, SinkExt, Stream, StreamExt};
use std::time::Duration;
use tokio::time::{sleep_until, Instant};

use super::rtvi::{RtviOptions, RtviSessionOptions, ServerMessage};
use super::{prepare_session, SessionParams};
use crate::frames::{
    BotStartedSpeakingFrame, BotStoppedSpeakingFrame, CancelFrame, ClientConnectedFrame, EndFrame,
    FrameEnum, InterruptionFrame, StopFrame,
};
use crate::pipeline::{DirectedFrame, PriorityReceiver};
use crate::processors::{FrameDirection, Processor};

pub(super) struct SessionRtvi(pub Option<RtviSessionOptions>);

// Transports with application-level file and UI dispatch keep those envelopes
// until their entry points expose the corresponding session options.
impl From<Option<RtviOptions>> for SessionRtvi {
    fn from(options: Option<RtviOptions>) -> Self {
        Self(options.map(|options| options.with_raw_file_envelopes().with_raw_ui_envelopes()))
    }
}

/// Drive one transport using its reader, frame encoder, event encoder and writer.
/// Encoding before announcing speech lets transports filter unsupported audio.
pub(super) async fn run<E, M>(
    processors: Vec<Box<dyn Processor>>,
    params: SessionParams,
    rtvi_options: impl Into<SessionRtvi>,
    reader: impl Stream<Item = Result<FrameEnum, E>>,
    frame_message: impl Fn(FrameEnum) -> Option<M>,
    event_message: impl Fn(serde_json::Value) -> Option<M>,
    writer: impl Sink<M, Error = E>,
) -> Result<(), E> {
    run_with_connection(
        processors,
        params,
        rtvi_options,
        (ClientConnectedFrame::new().into(), reader),
        frame_message,
        event_message,
        writer,
    )
    .await
}

/// The SFU supplies its own successful room-join milestone. Other transports
/// start with the peer connection that established their reader.
pub(super) async fn run_with_connection<E, M>(
    processors: Vec<Box<dyn Processor>>,
    params: SessionParams,
    rtvi_options: impl Into<SessionRtvi>,
    input: (FrameEnum, impl Stream<Item = Result<FrameEnum, E>>),
    frame_message: impl Fn(FrameEnum) -> Option<M>,
    event_message: impl Fn(serde_json::Value) -> Option<M>,
    writer: impl Sink<M, Error = E>,
) -> Result<(), E> {
    run_with_outcome(
        processors,
        params,
        rtvi_options,
        input,
        frame_message,
        event_message,
        (writer, std::convert::identity),
    )
    .await
    .map(|_| ())
}

/// A transport can drain buffered media after a locally completed EndFrame.
/// Cancellation, StopFrame, pipeline failure and an exhausted reader end immediately.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum DriverExit {
    End,
    Immediate,
}

/// Receive transport-bound frames. MoQ can expose priority controls between
/// packet writes while transports that accept entire frames use the raw receiver.
pub(super) trait SessionOutput {
    fn recv(&mut self) -> impl std::future::Future<Output = Option<DirectedFrame>> + Send;
}

impl SessionOutput for PriorityReceiver {
    async fn recv(&mut self) -> Option<DirectedFrame> {
        PriorityReceiver::recv(self).await
    }
}

pub(super) async fn run_with_outcome<E, M, O: SessionOutput>(
    processors: Vec<Box<dyn Processor>>,
    params: SessionParams,
    rtvi_options: impl Into<SessionRtvi>,
    input: (FrameEnum, impl Stream<Item = Result<FrameEnum, E>>),
    frame_message: impl Fn(FrameEnum) -> Option<M>,
    event_message: impl Fn(serde_json::Value) -> Option<M>,
    output: (impl Sink<M, Error = E>, impl FnOnce(PriorityReceiver) -> O),
) -> Result<DriverExit, E> {
    // RTVI messages stay typed until they are encoded for the transport here.
    let event_message = |event: ServerMessage<'_>| event_message(event.to_value());
    let (connected, reader) = input;
    let (writer, adapt_output) = output;
    pin_mut!(reader, writer);
    let rtvi = rtvi_options.into().0.map(|mut opts| {
        opts.protocol
            .capabilities
            .metrics
            .get_or_insert(params.enable_metrics || params.enable_usage_metrics);
        super::rtvi::Rtvi::new(params.allow_interruptions, opts)
    });
    let (mut pipeline, output, bot_speaking) = prepare_session(processors, &params).await;
    let mut output = adapt_output(output);
    let mut upstream = pipeline.take_upstream();
    pipeline.send(connected).await;

    let read = async {
        while let Some(frame) = reader.next().await {
            let frame = frame?;
            let frame = match &rtvi {
                Some(rtvi) => rtvi.receive(&pipeline, frame).await,
                None => Some(frame),
            };
            if let Some(frame) = frame {
                pipeline.send(frame).await;
            }
        }
        Ok(DriverExit::Immediate)
    };

    let write = async {
        let mut volume = super::volume::OutputVolume::new(params.audio_out_volume);
        let mut playback = PlaybackProgress::default();
        let mut silence_deadline: Option<Instant> = None;
        loop {
            tokio::select! {
                _ = async {
                    match silence_deadline {
                        Some(deadline) => sleep_until(deadline).await,
                        None => std::future::pending().await,
                    }
                } => {
                    if bot_speaking.send_replace(false) {
                        pipeline.queue_frame(BotStoppedSpeakingFrame::new().into(), FrameDirection::Upstream).await;
                    }
                    if let Some(event) = rtvi.as_ref().and_then(|rtvi| rtvi.speaking_event(false)) {
                        if let Some(message) = event_message(event) { writer.send(message).await?; }
                    }
                    silence_deadline = None;
                }
                _ = async {
                    match playback.next() {
                        Some(at) => sleep_until(at).await,
                        None => std::future::pending().await,
                    }
                } => {
                    for cue in playback.pop() {
                        if let Some(rtvi) = &rtvi {
                            for event in rtvi.output_events(&cue.into()) {
                                if let Some(message) = event_message(event) { writer.send(message).await?; }
                            }
                        }
                    }
                }
                directed = output.recv() => {
                    let Some(directed) = directed else { return Ok(DriverExit::Immediate); };
                    let Some(frame) = volume.process(directed.frame) else { continue; };
                    match &frame {
                        FrameEnum::End(_) => return Ok(DriverExit::End),
                        FrameEnum::Cancel(_) | FrameEnum::Stop(_) => return Ok(DriverExit::Immediate),
                        _ => {}
                    }
                    let frame = match frame {
                        FrameEnum::AggregatedTextProgress(f)
                            if rtvi.is_some() && f.fields.pts.is_some() && f.context_id.is_some() => {
                            playback.cue(f);
                            continue;
                        }
                        other => other,
                    };
                    let mut audio_timing = None;
                    if rtvi.is_some() {
                        match &frame {
                            FrameEnum::TTSStarted(f) => {
                                if let Some(id) = &f.context_id { playback.start(id); }
                            }
                            FrameEnum::TTSStopped(f) => {
                                if let Some(id) = &f.context_id { playback.stop(id); }
                            }
                            FrameEnum::Interruption(_) => playback.interrupt(),
                            FrameEnum::TTSAudioRaw(f) => {
                                audio_timing = pcm_duration(&f.audio).map(|d| (f.context_id.clone(), d));
                            }
                            FrameEnum::OutputAudioRaw(f) => {
                                audio_timing = pcm_duration(&f.audio).map(|d| (None, d));
                            }
                            _ => {}
                        }
                    }
                    if let Some(rtvi) = &rtvi {
                        for event in rtvi.output_events(&frame) {
                            if let Some(message) = event_message(event) { writer.send(message).await?; }
                        }
                    }
                    if matches!(frame, FrameEnum::FatalError(_))
                        || matches!(&frame, FrameEnum::Error(error) if error.fatal)
                    {
                        return Ok(DriverExit::Immediate);
                    }
                    let is_audio = matches!(frame, FrameEnum::OutputAudioRaw(_) | FrameEnum::TTSAudioRaw(_));
                    let Some(message) = frame_message(frame) else { continue; };
                    if is_audio {
                        if !bot_speaking.send_replace(true) {
                            pipeline.queue_frame(BotStartedSpeakingFrame::new().into(), FrameDirection::Upstream).await;
                        }
                        if let Some(event) = rtvi.as_ref().and_then(|rtvi| rtvi.speaking_event(true)) {
                            if let Some(message) = event_message(event) { writer.send(message).await?; }
                        }
                        silence_deadline = Some(Instant::now() + Duration::from_millis(params.silence_timeout_ms));
                    }
                    writer.send(message).await?;
                    if let Some((id, duration)) = audio_timing {
                        playback.written(id.as_deref(), duration, Instant::now());
                    }
                }
            }
        }
    };

    let control = async {
        let Some(upstream) = &mut upstream else {
            return std::future::pending::<Result<DriverExit, E>>().await;
        };
        while let Some(directed) = upstream.recv().await {
            let frame = match directed.frame {
                FrameEnum::EndTask(end) => end
                    .reason
                    .map_or_else(EndFrame::new, EndFrame::with_reason)
                    .into(),
                FrameEnum::StopTask(_) => StopFrame::new().into(),
                FrameEnum::CancelTask(cancel) => CancelFrame::new(cancel.reason).into(),
                FrameEnum::InterruptionTask(interruption) => interruption
                    .notify
                    .map_or_else(InterruptionFrame::new, InterruptionFrame::with_notify)
                    .into(),
                FrameEnum::Error(error) => {
                    tracing::warn!(error = %error.error, fatal = error.fatal, "session pipeline error");
                    if !error.fatal {
                        continue;
                    }
                    CancelFrame::new(Some(error.error)).into()
                }
                FrameEnum::FatalError(error) => CancelFrame::new(Some(error.error)).into(),
                _ => continue,
            };
            pipeline.send(frame).await;
        }
        std::future::pending::<Result<DriverExit, E>>().await
    };

    let result = tokio::select! {
        incoming = read => incoming,
        outgoing = write => outgoing,
        result = control => result,
    };

    drop(output);
    drop(upstream);
    pipeline.shutdown().await;
    result
}

#[cfg(test)]
mod connection_tests {
    use std::sync::Arc;

    use futures_util::{sink, stream, StreamExt};
    use tokio::sync::{mpsc, Semaphore};
    use tokio::time::timeout;

    use super::*;
    use crate::frames::{BotConnectedFrame, OutputAudioRawFrame};
    use crate::observers::StartupTimingObserver;
    use crate::pipeline::PipelineOptions;

    #[tokio::test]
    async fn only_a_completed_end_frame_allows_a_transport_to_drain() {
        let cases = [
            (Some(EndFrame::new().into()), DriverExit::End),
            (Some(CancelFrame::new(None).into()), DriverExit::Immediate),
            (Some(StopFrame::new().into()), DriverExit::Immediate),
            (
                Some(crate::frames::ErrorFrame::new("fatal", true).into()),
                DriverExit::Immediate,
            ),
            (None, DriverExit::Immediate),
        ];
        for (frame, expected) in cases {
            let reader = match frame {
                Some(frame) => stream::iter([Ok::<_, std::io::Error>(frame)])
                    .chain(stream::pending())
                    .left_stream(),
                None => stream::empty().right_stream(),
            };
            let exit = timeout(
                Duration::from_secs(3),
                run_with_outcome(
                    Vec::new(),
                    SessionParams::default(),
                    None,
                    (ClientConnectedFrame::new().into(), reader),
                    Some,
                    |_| None,
                    (
                        sink::drain().sink_map_err(|never| match never {}),
                        std::convert::identity,
                    ),
                ),
            )
            .await
            .unwrap()
            .unwrap();
            assert_eq!(exit, expected);
        }
    }

    #[tokio::test]
    async fn interruption_overtakes_output_queued_behind_a_slow_transport() {
        let (client, incoming) = mpsc::channel::<FrameEnum>(8);
        let reader = stream::unfold(incoming, |mut input| async move {
            input.recv().await.map(|frame| (frame, input))
        })
        .map(Ok::<_, std::io::Error>);
        // The transport accepts one audio frame per permit.
        let gate = Arc::new(Semaphore::new(0));
        let (written, mut transport) = mpsc::unbounded_channel();
        let writer = sink::unfold(
            (gate.clone(), written),
            |(gate, written), frame: FrameEnum| async move {
                let audio = matches!(frame, FrameEnum::OutputAudioRaw(_));
                written.send((frame.id(), false)).unwrap();
                if audio {
                    gate.acquire().await.unwrap().forget();
                    written.send((frame.id(), true)).unwrap();
                }
                Ok::<_, std::io::Error>((gate, written))
            },
        );
        let params = SessionParams {
            enable_mute: false,
            ..Default::default()
        };
        let drive = tokio::spawn(run(
            Vec::new(),
            params,
            None,
            reader,
            Some,
            |_| None,
            writer,
        ));

        let audio: Vec<FrameEnum> = (0..3)
            .map(|_| OutputAudioRawFrame::new(vec![0; 320], 8000, 1).into())
            .collect();
        let ids: Vec<u64> = audio.iter().map(|frame| frame.id()).collect();
        let interruption: FrameEnum = InterruptionFrame::new().into();
        let interruption_id = interruption.id();
        let mut audio = audio.into_iter();
        timeout(Duration::from_secs(5), async {
            client.send(audio.next().unwrap()).await.unwrap();
            // Wait until the transport is busy with the first audio frame.
            while transport.recv().await.unwrap() != (ids[0], false) {}
            for frame in audio.chain([interruption]) {
                client.send(frame).await.unwrap();
            }
            while client.capacity() < client.max_capacity() {
                tokio::task::yield_now().await;
            }
            gate.add_permits(3);
            let mut order = Vec::new();
            while order.len() < 4 {
                let (id, _) = transport.recv().await.unwrap();
                if (id == interruption_id || ids.contains(&id)) && order.last() != Some(&id) {
                    order.push(id);
                }
            }
            assert_eq!(order, [ids[0], interruption_id, ids[1], ids[2]]);
        })
        .await
        .unwrap();
        drop(client);
        timeout(Duration::from_secs(3), drive)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn sfu_driver_reports_transmitted_join_before_the_first_real_client() {
        let observer = Arc::new(StartupTimingObserver::new());
        let mut bot = observer.subscribe_bot_connection();
        let mut timing = observer.subscribe_transport_timing();
        let params = SessionParams {
            pipeline_options: PipelineOptions {
                observers: vec![observer],
                ..Default::default()
            },
            enable_mute: false,
            ..Default::default()
        };
        let (client, incoming) = mpsc::channel::<FrameEnum>(1);
        let reader = stream::unfold(incoming, |mut input| async move {
            input.recv().await.map(|frame| (frame, input))
        })
        .map(Ok::<_, std::io::Error>);
        let joined_at = Duration::from_millis(75);
        let drive = tokio::spawn(run_with_connection(
            Vec::new(),
            params,
            None,
            (BotConnectedFrame::with_elapsed(joined_at).into(), reader),
            Some,
            |_| None,
            sink::drain().sink_map_err(|never| match never {}),
        ));
        timeout(Duration::from_secs(3), bot.wait_for(Option::is_some))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(*bot.borrow(), Some(joined_at));
        // An SFU room may have no remote participants for the lifetime of the session.
        assert!(timing.borrow().is_none());
        let participant_at = Duration::from_secs(2);
        client
            .send(ClientConnectedFrame::with_elapsed(participant_at).into())
            .await
            .unwrap();
        timeout(Duration::from_secs(3), timing.wait_for(Option::is_some))
            .await
            .unwrap()
            .unwrap();
        let report = timing.borrow().unwrap();
        assert_eq!(report.bot_connected, Some(joined_at));
        assert_eq!(report.client_connected, participant_at);
        drop(client);
        timeout(Duration::from_secs(3), drive)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }
}
