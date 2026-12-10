// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! Pipecat 1.18 Media over QUIC sessions. A bot can dial an HTTPS WebTransport
//! relay or accept peers on its own listener. Both roles publish mono Opus and
//! ordered RTVI JSON, and consume the selected peer's Opus and RTVI tracks.

use std::{
    future::Future,
    net::SocketAddr,
    path::PathBuf,
    sync::atomic::{AtomicBool, Ordering},
    time::Duration,
};

use futures_util::{sink, stream, Sink, Stream, StreamExt};
use moq_mux::catalog::hang::Extra;
use serde_json::json;
use tokio::time::timeout;

use crate::frames::{FrameEnum, OutputTransportMessageUrgentFrame};
use crate::processors::Processor;

use super::driver::DriverExit;
pub use super::rtvi::RtviOptions;
use super::SessionParams;
pub use error::MoqError;
use media::AudioOutput;
pub use server::{MoqServer, MoqServerTls};
use transcript::{PublishedTranscript, ReceivedTranscript};
mod error;
mod media;
mod reconnect;
mod server;
mod transcript;

/// PEM certificate chain and matching private key presented when a relay
/// requests a client certificate. The leaf certificate comes first in the chain.
#[derive(Clone, Debug)]
pub struct MoqClientIdentity {
    pub cert: PathBuf,
    pub key: PathBuf,
}

/// Track paths and TLS configuration for one outbound MoQ connection.
/// Uses the system trust store by default. To connect to a private relay,
/// supply either PEM roots or SHA-256 server certificate fingerprints.
#[derive(Clone, Debug)]
pub struct MoqClientParams {
    pub request_path: String,
    pub response_path: String,
    pub audio_out_track: String,
    pub transcript_track: String,
    /// SHA-256 fingerprints of trusted server certificates, encoded as hex.
    pub tls_fingerprints: Vec<String>,
    /// PEM-encoded root certificates for a private trust store.
    pub tls_roots: Vec<PathBuf>,
    /// Optional client identity for mutual TLS. Server verification still
    /// uses the configured roots or fingerprints.
    pub tls_identity: Option<MoqClientIdentity>,
    /// Local UDP source address. The default selects an ephemeral dual-stack
    /// endpoint. A fixed address and port also apply to redials.
    pub bind: Option<SocketAddr>,
    /// Keep the pipeline alive across transient relay loss and replay its ordered
    /// transcript after a redial. Retains all transcript records until the call
    /// ends. Realtime audio produced during an outage is discarded.
    pub reconnect: bool,
    /// Maximum wait for a connection, and for the peer to announce its broadcast.
    pub connection_timeout: Duration,
    pub rtvi_options: RtviOptions,
}

impl Default for MoqClientParams {
    fn default() -> Self {
        Self {
            request_path: "pipecat/request".into(),
            response_path: "pipecat/response".into(),
            audio_out_track: "bot-audio".into(),
            transcript_track: "transcript.json.z".into(),
            tls_fingerprints: Vec::new(),
            tls_roots: Vec::new(),
            tls_identity: None,
            bind: None,
            reconnect: false,
            connection_timeout: Duration::from_secs(30),
            rtvi_options: RtviOptions::default(),
        }
    }
}

/// Broadcast paths, track names and pipeline settings shared by both network roles.
#[derive(Clone, Debug)]
pub struct MoqSessionParams {
    pub request_path: String,
    pub response_path: String,
    pub audio_out_track: String,
    pub transcript_track: String,
    pub connection_timeout: Duration,
    pub rtvi_options: RtviOptions,
}

impl From<MoqClientParams> for MoqSessionParams {
    fn from(client: MoqClientParams) -> Self {
        Self {
            request_path: client.request_path,
            response_path: client.response_path,
            audio_out_track: client.audio_out_track,
            transcript_track: client.transcript_track,
            connection_timeout: client.connection_timeout,
            rtvi_options: client.rtvi_options,
        }
    }
}

impl Default for MoqSessionParams {
    fn default() -> Self {
        MoqClientParams::default().into()
    }
}

/// A local origin and the task that runs its cache timers. The task stops
/// when the origin is dropped at the end of its connection or listener.
struct Origin {
    producer: moq_net::origin::Producer,
    timers: tokio::task::JoinHandle<moq_net::Error>,
}

impl Origin {
    fn new() -> Self {
        let (producer, driver) = moq_net::origin::Producer::new(Default::default());
        Self {
            producer,
            timers: tokio::spawn(moq_net::time::run(driver)),
        }
    }
}

impl std::ops::Deref for Origin {
    type Target = moq_net::origin::Producer;

    fn deref(&self) -> &Self::Target {
        &self.producer
    }
}

impl Drop for Origin {
    fn drop(&mut self) {
        self.timers.abort();
    }
}

/// Dial a single trusted WebTransport session and drive the native bot pipeline.
/// Receive signed little-endian mono PCM at the pipeline sample rate. Output
/// PCM is downmixed, resampled and encoded to 48 kHz Opus. The transcript
/// track carries RTVI 2.4 and application messages as DEFLATE-compressed JSON.
///
/// By default the session ends when its connection closes. Set
/// [`MoqClientParams::reconnect`] to recover within the configured timeout.
pub async fn run_moq_session(
    url: &str,
    mut config: MoqClientParams,
    processors: Vec<Box<dyn Processor>>,
    params: SessionParams,
) -> Result<(), MoqError> {
    let url = reqwest::Url::parse(url).map_err(MoqError::Url)?;
    if url.scheme() != "https" {
        return Err(MoqError::Config("MoQ requires an HTTPS WebTransport URL"));
    }
    let mut dial = moq_tokio::connect::Config::default();
    dial.tls.fingerprint = std::mem::take(&mut config.tls_fingerprints);
    dial.tls.root = std::mem::take(&mut config.tls_roots);
    if let Some(identity) = config.tls_identity.take() {
        dial.tls.cert = Some(identity.cert);
        dial.tls.key = Some(identity.key);
    }
    dial.bind = config.bind;
    dial.once = Some(true);
    let reconnect = config.reconnect;
    let config = MoqSessionParams::from(config);
    let client = dial.init(Default::default())?;
    if reconnect {
        return reconnect::run(url, client, config, processors, params).await;
    }
    let publish = Origin::new();
    let subscribe = Origin::new();
    let tracks = SessionTracks::publish(&publish, &config, params.pipeline_sample_rate)?;
    let client = client
        .with_publisher(&*publish)
        .with_subscriber(subscribe.producer.clone());
    let connection =
        timeout(config.connection_timeout, client.connect(url).established()).await??;
    let result = tracks
        .run(&subscribe, config, processors, params, async {
            Ok(connection.closed().await?)
        })
        .await;
    let closed = connection.close().await;
    if result? {
        Ok(())
    } else {
        Ok(closed?)
    }
}

// The client publishes its catalog before dialing. The listener publishes before
// polling its first accept. Both roles keep this publication through cleanup.
struct SessionTracks {
    broadcast: moq_net::broadcast::Producer,
    audio: AudioOutput,
    messages: PublishedTranscript,
}

enum TrackExit {
    LocalEnd,
    PeerGoodbye,
    Immediate,
}

impl SessionTracks {
    fn publish(
        publish: &moq_net::origin::Producer,
        config: &MoqSessionParams,
        rate: u32,
    ) -> Result<Self, MoqError> {
        if rate == 0 || config.connection_timeout.is_zero() {
            return Err(MoqError::Config(
                "pipeline sample rate and MoQ connection timeout must be positive",
            ));
        }
        if config.request_path.is_empty()
            || config.response_path.is_empty()
            || config.request_path == config.response_path
            || config.audio_out_track.is_empty()
            || config.transcript_track.is_empty()
            || config.audio_out_track == config.transcript_track
        {
            return Err(MoqError::Config(
                "MoQ requires distinct, nonempty broadcast paths and track names",
            ));
        }
        let mut broadcast = publish.create_broadcast(config.response_path.as_str())?;
        let catalog_config = moq_mux::catalog::Config::default()
            .with_catalog(moq_mux::catalog::hang::Catalog::<Extra>::default());
        let catalog = moq_mux::catalog::Producer::new(&mut broadcast, catalog_config)?;
        let messages =
            PublishedTranscript::new(&mut broadcast, &catalog, &config.transcript_track)?;
        let audio = AudioOutput::new(&mut broadcast, catalog, &config.audio_out_track)?;
        broadcast.announce(Default::default())?;
        Ok(Self {
            broadcast,
            audio,
            messages,
        })
    }

    /// Returns true when the peer explicitly announced its graceful shutdown.
    async fn run(
        mut self,
        subscribe: &moq_net::origin::Producer,
        config: MoqSessionParams,
        processors: Vec<Box<dyn Processor>>,
        params: SessionParams,
        stopped: impl Future<Output = Result<(), MoqError>>,
    ) -> Result<bool, MoqError> {
        tokio::pin!(stopped);
        let result = self
            .drive(
                subscribe.consume(),
                config,
                processors,
                params,
                stopped.as_mut(),
            )
            .await;
        let ending = self
            .messages
            .append(json!({"label": "moq-transport", "type": "session-ending"}));
        // Publish the marker before retaining the live tracks for the final audio.
        let drained = if ending.is_ok() && matches!(result, Ok(TrackExit::LocalEnd)) {
            self.drain_audio(stopped).await
        } else {
            Ok(())
        };
        let close = self.finish();
        // An explicit goodbye may close QUIC while the last tracks drain.
        if matches!(result?, TrackExit::PeerGoodbye) {
            return Ok(true);
        }
        ending?;
        drained?;
        close?;
        Ok(false)
    }

    async fn drive(
        &mut self,
        remote_origin: moq_net::origin::Consumer,
        config: MoqSessionParams,
        processors: Vec<Box<dyn Processor>>,
        params: SessionParams,
        stopped: impl Future<Output = Result<(), MoqError>>,
    ) -> Result<TrackExit, MoqError> {
        tokio::pin!(stopped);
        let pending_peer = remote_origin.routed_broadcast(config.request_path.as_str());
        let remote = tokio::select! {
            peer = timeout(config.connection_timeout, pending_peer) => peer??,
            closed = &mut stopped => { closed?; return Ok(TrackExit::Immediate); }
        };
        let peer_ending = AtomicBool::new(false);
        let audio_frames =
            media::incoming_audio(&remote_origin, &remote, params.pipeline_sample_rate);
        let mut received = ReceivedTranscript::default();
        let message_frames = transcript::incoming_messages(
            &remote,
            &config.transcript_track,
            &peer_ending,
            &mut received,
            None,
        );
        let mut remote_close = None;
        let frames = stream::select(audio_frames, message_frames).take_until(async {
            remote_close = Some(stopped.await);
        });
        let outgoing = sink::unfold(self, |tracks, frame| async move {
            tracks.send(frame).await?;
            Ok(tracks)
        });
        let exit =
            drive_pipeline(processors, params, config.rtvi_options, frames, outgoing).await?;
        if peer_ending.load(Ordering::Relaxed) {
            return Ok(TrackExit::PeerGoodbye);
        }
        if let Some(closed) = remote_close {
            closed?;
            return Ok(TrackExit::Immediate);
        }
        Ok(match exit {
            DriverExit::End => TrackExit::LocalEnd,
            DriverExit::Immediate => TrackExit::Immediate,
        })
    }

    async fn drain_audio(
        &mut self,
        stopped: impl Future<Output = Result<(), MoqError>>,
    ) -> Result<(), MoqError> {
        let drain = async {
            self.audio
                .flush_for_drain(tokio::time::Instant::now())
                .await?;
            if let Some(delay) = self.audio.drain_delay(tokio::time::Instant::now()) {
                tokio::time::sleep(delay).await;
            }
            Ok(())
        };
        tokio::select! {
            closed = stopped => closed,
            result = drain => result,
        }
    }

    fn finish(mut self) -> Result<(), MoqError> {
        let audio = self.audio.finish();
        let messages = self.messages.finish();
        self.broadcast.close();
        audio.and(messages)
    }

    async fn send(&mut self, frame: FrameEnum) -> Result<(), MoqError> {
        match frame {
            FrameEnum::OutputAudioRaw(f) => self.audio.write(&f.audio, f.interruptible).await?,
            FrameEnum::TTSAudioRaw(f) => self.audio.write(&f.audio, f.interruptible).await?,
            FrameEnum::Interruption(_) => self.audio.interrupt()?,
            FrameEnum::TTSStopped(_) => self.audio.flush().await?,
            FrameEnum::OutputTransportMessage(f) => self.messages.append(f.message)?,
            FrameEnum::OutputTransportMessageUrgent(f) => self.messages.append(f.message)?,
            _ => {}
        }
        Ok(())
    }
}

async fn drive_pipeline(
    processors: Vec<Box<dyn Processor>>,
    params: SessionParams,
    mut options: RtviOptions,
    frames: impl Stream<Item = Result<FrameEnum, MoqError>>,
    outgoing: impl Sink<FrameEnum, Error = MoqError>,
) -> Result<DriverExit, MoqError> {
    let caps = &mut options.capabilities;
    caps.audio_in.get_or_insert(true);
    caps.audio_out.get_or_insert(true);
    caps.video_in.get_or_insert(false);
    caps.video_out.get_or_insert(false);
    super::driver::run_with_outcome(
        processors,
        params,
        Some(options),
        (crate::frames::ClientConnectedFrame::new().into(), frames),
        Some,
        |value| Some(OutputTransportMessageUrgentFrame::new(value).into()),
        (outgoing, crate::session::packet_output::PacketOutput::new),
    )
    .await
}

async fn run_tracks(
    publish: &moq_net::origin::Producer,
    subscribe: &moq_net::origin::Producer,
    config: MoqSessionParams,
    processors: Vec<Box<dyn Processor>>,
    params: SessionParams,
    stopped: impl Future<Output = Result<(), MoqError>>,
) -> Result<bool, MoqError> {
    let tracks = SessionTracks::publish(publish, &config, params.pipeline_sample_rate)?;
    tracks
        .run(subscribe, config, processors, params, stopped)
        .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn dropping_an_origin_stops_its_timer_task() {
        let origin = Origin::new();
        let timers = origin.timers.abort_handle();
        // A connection keeps its own handle to the origin it was built with.
        let retained = origin.producer.clone();
        tokio::task::yield_now().await;
        assert!(!timers.is_finished());
        drop(origin);
        timeout(Duration::from_secs(2), async {
            while !timers.is_finished() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the timer task ends with its origin");
        drop(retained);
    }
}
