// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! Client-side redial and replay. The pipeline and its RTVI state span the
//! entire call; each dial gets a new publisher identity and transport tracks.

use std::{
    sync::atomic::{AtomicBool, Ordering},
    time::Duration,
};

use futures_util::{pin_mut, sink, stream, StreamExt};
use serde_json::json;
use tokio::sync::{mpsc, Mutex, Notify};
use tokio::time::{sleep, sleep_until, timeout_at, Instant};
use tokio_util::sync::CancellationToken;

use super::transcript::{ReceivedTranscript, TranscriptHistory};
use super::{media, origin, transcript, MoqError, MoqSessionParams, SessionTracks};
use crate::frames::FrameEnum;
use crate::processors::Processor;
use crate::session::{driver::DriverExit, SessionParams};

const FIRST_RETRY: Duration = Duration::from_millis(500);
const MAX_RETRY: Duration = Duration::from_secs(2);
const PEER_DATA_GRACE: Duration = Duration::from_secs(5);

struct Publication {
    history: TranscriptHistory,
    tracks: Option<SessionTracks>,
    send_audio: bool,
    lost: CancellationToken,
}

impl Publication {
    async fn attach(
        &mut self,
        mut tracks: SessionTracks,
        lost: CancellationToken,
    ) -> Result<(), MoqError> {
        self.history.replay(&mut tracks.messages).await?;
        self.tracks = Some(tracks);
        self.lost = lost;
        self.send_audio = false;
        Ok(())
    }

    async fn send(&mut self, frame: FrameEnum) -> Result<(), MoqError> {
        let message = match frame {
            FrameEnum::OutputTransportMessage(f) => f.message,
            FrameEnum::OutputTransportMessageUrgent(f) => f.message,
            frame => {
                if self.send_audio {
                    if let Some(tracks) = &mut self.tracks {
                        // Release the encoder immediately on link loss, even if
                        // a TTS processor supplied an entire paced utterance.
                        tokio::select! {
                            result=tracks.send(frame) => result?,
                            _=self.lost.cancelled() => {},
                        }
                    }
                }
                return Ok(());
            }
        };
        self.history
            .append(message, self.tracks.as_mut().map(|t| &mut t.messages))
    }

    async fn finish(
        &mut self,
        exit: Option<DriverExit>,
        stopped: impl std::future::Future<Output = Result<(), MoqError>>,
    ) -> Result<(), MoqError> {
        self.send_audio = false;
        let Some(mut tracks) = self.tracks.take() else {
            return Ok(());
        };
        let notify = if exit.is_some() {
            self.history.append(
                json!({"label":"moq-transport","type":"session-ending"}),
                Some(&mut tracks.messages),
            )
        } else {
            Ok(())
        };
        let drained = if notify.is_ok() && exit == Some(DriverExit::End) {
            tracks.drain_audio(stopped).await
        } else {
            Ok(())
        };
        let close = tracks.finish();
        notify.and(drained).and(close)
    }
}

enum PeerState {
    Finished,
    TracksEnded,
}

struct Link {
    connection: moq_tokio::Connection,
    lost: CancellationToken,
    origin: moq_net::origin::Consumer,
    remote: moq_net::broadcast::Consumer,
}

struct Client<'a> {
    url: reqwest::Url,
    native: moq_tokio::Client,
    config: &'a MoqSessionParams,
    rate: u32,
    output: &'a Mutex<Publication>,
    link: Option<Link>,
    peer_ending: AtomicBool,
    received: ReceivedTranscript,
    // One budget per outage, even when a reachable relay repeatedly accepts
    // the connection and fails to serve any peer media.
    deadline: Option<Instant>,
    delay: Duration,
}

impl Client<'_> {
    async fn dial(&self, deadline: Instant) -> Result<Link, MoqError> {
        let publish = origin();
        let subscribe = origin();
        let tracks = SessionTracks::publish(&publish, self.config, self.rate)?;
        let lost = CancellationToken::new();
        timeout_at(deadline, async {
            self.output.lock().await.attach(tracks, lost.clone()).await
        })
        .await??;
        let dial = self
            .native
            .clone()
            .with_publisher(&publish)
            .with_subscriber(subscribe.clone());
        let connection =
            timeout_at(deadline, dial.connect(self.url.clone()).established()).await??;
        let origin = subscribe.consume();
        let remote = tokio::select! {
            r = timeout_at(deadline, origin.routed_broadcast(self.config.request_path.as_str())) => r??,
            r = connection.closed() => {
                r?;
                return Err(moq_net::Error::Closed.into());
            }
        };
        self.output.lock().await.send_audio = true;
        Ok(Link {
            connection,
            lost,
            origin,
            remote,
        })
    }

    fn peer_back(&mut self) {
        self.deadline = None;
        self.delay = FIRST_RETRY;
    }

    async fn close(&mut self, exit: Option<DriverExit>) -> Result<(), MoqError> {
        if let Some(link) = &self.link {
            link.lost.cancel();
        }
        let exit = exit.map(|reason| {
            if self.peer_ending.load(Ordering::Relaxed) {
                DriverExit::Immediate
            } else {
                reason
            }
        });
        let connection = self.link.as_ref().map(|link| &link.connection);
        let disconnected = async move {
            if let Some(connection) = connection {
                connection.closed().await?;
            }
            Ok(())
        };
        let flush = self.output.lock().await.finish(exit, disconnected).await;
        let close = if let Some(link) = self.link.take() {
            link.connection.close().await
        } else {
            Ok(())
        };
        if self.peer_ending.load(Ordering::Relaxed) {
            return Ok(());
        }
        flush?;
        Ok(close?)
    }

    async fn connect(&mut self, mut wait: bool) -> Result<(), MoqError> {
        let deadline = *self
            .deadline
            .get_or_insert_with(|| Instant::now() + self.config.connection_timeout);
        loop {
            if wait {
                timeout_at(deadline, sleep(self.delay)).await?;
                self.delay = (self.delay * 2).min(MAX_RETRY);
            }
            match self.dial(deadline).await {
                Ok(link) => {
                    self.link = Some(link);
                    return Ok(());
                }
                Err(error) => {
                    let _ = self.close(None).await;
                    if !retryable(&error) || Instant::now() >= deadline {
                        return Err(error);
                    }
                    tracing::debug!(%error, "retrying MoQ connection");
                }
            }
            wait = true;
        }
    }

    async fn forward(
        &mut self,
        input: &mpsc::Sender<Result<FrameEnum, MoqError>>,
    ) -> Result<PeerState, MoqError> {
        let link = self.link.as_ref().ok_or("no active MoQ link")?;
        let seen = Notify::new();
        let audio = media::incoming_audio(&link.origin, &link.remote, self.rate);
        let text = transcript::incoming_messages(
            &link.remote,
            &self.config.transcript_track,
            &self.peer_ending,
            &mut self.received,
            Some(&seen),
        );
        let incoming = stream::select(audio, text);
        pin_mut!(incoming);
        let stalled = stalled(&link.connection);
        tokio::pin!(stalled);
        let grace = Instant::now() + PEER_DATA_GRACE;
        loop {
            let due = self.deadline.map_or(grace, |deadline| deadline.min(grace));
            let next = tokio::select! {
                next = incoming.next() => next,
                _ = seen.notified(), if self.deadline.is_some() => {
                    self.deadline = None; self.delay = FIRST_RETRY;
                    continue;
                }
                result = link.connection.closed() => { result?; return Err(moq_net::Error::Closed.into()); }
                _ = &mut stalled => return Err(moq_net::Error::Timeout.into()),
                _ = sleep_until(due), if self.deadline.is_some() => return Err(moq_net::Error::Timeout.into()),
            };
            let Some(frame) = next else {
                return Ok(PeerState::TracksEnded);
            };
            let frame = frame?;
            self.deadline = None;
            self.delay = FIRST_RETRY;
            if input.send(Ok(frame)).await.is_err() {
                return Ok(PeerState::Finished);
            }
            if self.peer_ending.load(Ordering::Relaxed) {
                // Give the pipeline its EndFrame before closing the input.
                tokio::select! { _ = input.closed() => {}, _ = link.connection.closed() => {} }
                return Ok(PeerState::Finished);
            }
        }
    }

    async fn pump(
        &mut self,
        input: mpsc::Sender<Result<FrameEnum, MoqError>>,
    ) -> Result<(), MoqError> {
        loop {
            // A peer can redial its relay without disconnecting our link. Give
            // its newly announced tracks one subscription on this same session.
            let mut outcome = self.forward(&input).await;
            if matches!(outcome, Ok(PeerState::TracksEnded)) {
                let deadline = *self
                    .deadline
                    .get_or_insert_with(|| Instant::now() + self.config.connection_timeout);
                let link = self.link.as_mut().ok_or("no active MoQ link")?;
                let next = tokio::select! {
                    remote = link.origin.routed_broadcast(self.config.request_path.as_str()) => remote.map_err(MoqError::from),
                    closed = link.connection.closed() => Err(closed.err().map_or_else(|| MoqError::from(moq_net::Error::Closed), MoqError::from)),
                    _ = sleep_until(deadline) => return Ok(()),
                };
                outcome = match next {
                    Ok(remote) => {
                        link.remote = remote;
                        self.forward(&input).await
                    }
                    Err(error) => Err(error),
                };
            }
            match outcome {
                Ok(PeerState::Finished) => return Ok(()),
                Ok(PeerState::TracksEnded) => {}
                Err(error) if self.peer_ending.load(Ordering::Relaxed) => {
                    tracing::debug!(%error, "MoQ peer finished its session");
                    return Ok(());
                }
                Err(error) if retryable(&error) => {
                    tracing::debug!(%error, "recovering MoQ session")
                }
                Err(error) => return Err(error),
            }
            self.deadline
                .get_or_insert_with(|| Instant::now() + self.config.connection_timeout);
            let _ = self.close(None).await;
            self.connect(true).await?;
        }
    }
}

async fn stalled(connection: &moq_tokio::Connection) {
    let monitor = connection.monitor();
    let mut last = None;
    let mut progress = Instant::now();
    loop {
        let Some(bytes) = monitor.stats().and_then(|stats| stats.bytes_received) else {
            return std::future::pending().await;
        };
        if last != Some(bytes) {
            last = Some(bytes);
            progress = Instant::now();
        }
        if progress.elapsed() >= Duration::from_secs(15) {
            return;
        }
        sleep(Duration::from_secs(1)).await;
    }
}

fn retryable(error: &MoqError) -> bool {
    if let Some(err) = error.downcast_ref::<moq_tokio::Error>() {
        if err.is_auth()
            || matches!(
                err,
                moq_tokio::Error::Tls(_)
                    | moq_tokio::Error::PinnedRedirect
                    | moq_tokio::Error::RefusedRedirect(_)
            )
        {
            return false;
        }
        if let Some(status) = err.status() {
            return matches!(status, 408 | 429 | 502 | 503 | 504);
        }
        // The native QUIC backend turns a remote TLS alert into a string. In
        // particular, a certificate mismatch must never start a redial loop.
        let message = err.to_string().to_ascii_lowercase();
        return !message.contains("cryptographic handshake failed")
            && !message.contains("certificate")
            && !message.contains("fingerprint");
    }
    if let Some(err) = error.downcast_ref::<moq_net::Error>() {
        return !matches!(
            err,
            moq_net::Error::Unauthorized
                | moq_net::Error::Session(moq_net::SessionError::Unauthorized)
        );
    }
    error.is::<moq_audio::Error>() || error.is::<moq_json::Error>() || error.is::<moq_mux::Error>()
}

pub(super) async fn run(
    url: reqwest::Url,
    native: moq_tokio::Client,
    config: MoqSessionParams,
    processors: Vec<Box<dyn Processor>>,
    params: SessionParams,
) -> Result<(), MoqError> {
    let output = Mutex::new(Publication {
        history: TranscriptHistory::new(),
        tracks: None,
        send_audio: false,
        lost: CancellationToken::new(),
    });
    let mut client = Client {
        url,
        native,
        config: &config,
        rate: params.pipeline_sample_rate,
        output: &output,
        link: None,
        peer_ending: AtomicBool::new(false),
        received: ReceivedTranscript::default(),
        deadline: None,
        delay: FIRST_RETRY,
    };
    client.connect(false).await?;
    client.peer_back();
    let (tx, rx) = mpsc::channel(32);
    let frames = stream::unfold(rx, |mut rx| async move {
        rx.recv().await.map(|frame| (frame, rx))
    });
    let outgoing = sink::unfold(&output, |out, frame| async move {
        out.lock().await.send(frame).await?;
        Ok(out)
    });
    let result = {
        let pipeline = super::drive_pipeline(
            processors,
            params,
            config.rtvi_options.clone(),
            frames,
            outgoing,
        );
        let network = client.pump(tx);
        tokio::pin!(pipeline, network);
        tokio::select! {
            app = &mut pipeline => app,
            link = &mut network => link.and(pipeline.await).map(|_| DriverExit::Immediate),
        }
    };
    let closed = client
        .close(Some(
            result.as_ref().copied().unwrap_or(DriverExit::Immediate),
        ))
        .await;
    result.and(closed)
}
