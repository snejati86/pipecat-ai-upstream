// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! Axum signalling routes for SmallWebRTC sessions.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use axum::extract::Query;
use axum::http::StatusCode;
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::Deserialize;
use serde_json::{json, Value};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::task::{JoinError, JoinSet};
use tokio_util::sync::CancellationToken;

use crate::processors::Processor;
use crate::session::smallwebrtc::{
    run_smallwebrtc_session, RTCConfiguration, RtviSessionOptions, SmallWebRtcError,
    SmallWebRtcIceCandidate, SmallWebRtcOptions, SmallWebRtcPeer, SmallWebRtcSignaling,
};
use crate::session::SessionParams;
use crate::utils::helpers::generate_unique_id;

/// Data provided to a SmallWebRTC application's per-connection factory.
pub struct SmallWebRtcSessionInfo {
    /// The initial peer id. A full peer restart returns a fresh id to the client.
    pub pc_id: String,
    pub session_id: String,
    pub request_data: Option<Value>,
}

#[derive(Deserialize)]
struct Offer {
    sdp: String,
    r#type: String,
    pc_id: Option<String>,
    restart_pc: Option<bool>,
    #[serde(alias = "requestData")]
    request_data: Option<Value>,
}

#[derive(Deserialize)]
struct SessionQuery {
    session_id: Option<String>,
}

#[derive(Deserialize)]
struct CandidatePatch {
    pc_id: String,
    candidates: Vec<SmallWebRtcIceCandidate>,
}

type HttpError = (StatusCode, Json<Value>);
type Peers = Arc<Mutex<HashMap<String, SmallWebRtcSignaling>>>;

/// Keep the peer registered while its session runs, including the interval
/// before ICE connects. A cancelled or panicking task also releases the slot.
struct Registration {
    signaling: SmallWebRtcSignaling,
    peers: Peers,
    _permit: OwnedSemaphorePermit,
}

impl Drop for Registration {
    fn drop(&mut self) {
        self.peers
            .lock()
            .unwrap()
            .retain(|_, peer| !self.signaling.same_session(peer));
    }
}

fn error(status: StatusCode, detail: impl Into<String>) -> HttpError {
    (status, Json(json!({ "detail": detail.into() })))
}

fn signaling_error(err: SmallWebRtcError) -> HttpError {
    if matches!(err, SmallWebRtcError::Closed) {
        error(StatusCode::NOT_FOUND, "Peer connection not found")
    } else {
        error(StatusCode::BAD_REQUEST, err.to_string())
    }
}

/// The pipelines started by a runner's routes. Dropping the last handle,
/// including those held by the routes, aborts the sessions still running.
#[derive(Default)]
struct Sessions {
    tasks: Mutex<JoinSet<()>>,
    shutdown: CancellationToken,
}

impl Sessions {
    fn report(ended: Result<(), JoinError>) {
        if let Err(err) = ended.as_ref().map_err(|err| err.is_panic().then_some(err)) {
            tracing::warn!(err = ?err, "SmallWebRTC session task panicked");
        }
    }

    fn spawn(&self, session: impl std::future::Future<Output = ()> + Send + 'static) {
        let mut tasks = self.tasks.lock().unwrap();
        while let Some(ended) = tasks.try_join_next() {
            Self::report(ended);
        }
        tasks.spawn(session);
    }
}

/// SmallWebRTC signalling routes together with the sessions they start.
///
/// ```no_run
/// # use pipecat::session::runner::SmallWebRtcRunner;
/// # async fn serve(listener: tokio::net::TcpListener) -> std::io::Result<()> {
/// let runner = SmallWebRtcRunner::new(Default::default(), 8);
/// let app = runner.router(|_info| (Vec::new(), Default::default()));
/// axum::serve(listener, app).await?;
/// runner.shutdown().await;
/// # Ok(())
/// # }
/// ```
pub struct SmallWebRtcRunner {
    rtc: RTCConfiguration,
    max_sessions: u16,
    rtvi: RtviSessionOptions,
    sessions: Arc<Sessions>,
}

impl SmallWebRtcRunner {
    /// A runner that admits `max_sessions` concurrent pipelines. The capacity
    /// includes offers gathering ICE and sessions waiting to connect.
    pub fn new(rtc: RTCConfiguration, max_sessions: u16) -> Self {
        Self {
            rtc,
            max_sessions,
            rtvi: SmallWebRtcOptions::default().rtvi,
            sessions: Arc::default(),
        }
    }

    /// Use an explicit RTVI configuration. It remains in force across an
    /// in-place peer restart.
    pub fn with_rtvi(mut self, rtvi: RtviSessionOptions) -> Self {
        self.rtvi = rtvi;
        self
    }

    /// End every running session, wait for each to close its peer and refuse
    /// further first offers.
    pub async fn shutdown(&self) {
        self.sessions.shutdown.cancel();
        let mut tasks = std::mem::take(&mut *self.sessions.tasks.lock().unwrap());
        while let Some(ended) = tasks.join_next().await {
            Sessions::report(ended);
        }
    }

    /// Build the Axum routes: `GET /status` and `POST`/`PATCH /api/offer`.
    /// A first offer starts a new pipeline. Reoffers and peer restarts with an
    /// existing `pc_id` retain its pipeline. A restart returns the replacement
    /// peer id for subsequent requests.
    pub fn router<F>(&self, factory: F) -> Router
    where
        F: Fn(SmallWebRtcSessionInfo) -> (Vec<Box<dyn Processor>>, SessionParams)
            + Send
            + Sync
            + 'static,
    {
        routes(
            self.rtc.clone(),
            self.max_sessions,
            self.rtvi.clone(),
            self.sessions.clone(),
            factory,
        )
    }
}

/// Build an Axum SmallWebRTC development router with `GET /status` and
/// `POST`/`PATCH /api/offer`. Its sessions are aborted when the router and
/// the requests it is serving are dropped. Use [`SmallWebRtcRunner`] to shut
/// them down and wait for them.
pub fn smallwebrtc_router<F>(rtc: RTCConfiguration, max_sessions: u16, factory: F) -> Router
where
    F: Fn(SmallWebRtcSessionInfo) -> (Vec<Box<dyn Processor>>, SessionParams)
        + Send
        + Sync
        + 'static,
{
    SmallWebRtcRunner::new(rtc, max_sessions).router(factory)
}

/// Build the SmallWebRTC router with an explicit RTVI configuration. The
/// same configuration remains in force across an in-place peer restart.
pub fn smallwebrtc_router_with_rtvi<F>(
    rtc: RTCConfiguration,
    max_sessions: u16,
    rtvi: RtviSessionOptions,
    factory: F,
) -> Router
where
    F: Fn(SmallWebRtcSessionInfo) -> (Vec<Box<dyn Processor>>, SessionParams)
        + Send
        + Sync
        + 'static,
{
    SmallWebRtcRunner::new(rtc, max_sessions)
        .with_rtvi(rtvi)
        .router(factory)
}

fn routes<F>(
    rtc: RTCConfiguration,
    max_sessions: u16,
    rtvi: RtviSessionOptions,
    sessions: Arc<Sessions>,
    factory: F,
) -> Router
where
    F: Fn(SmallWebRtcSessionInfo) -> (Vec<Box<dyn Processor>>, SessionParams)
        + Send
        + Sync
        + 'static,
{
    let peers: Peers = Arc::new(Mutex::new(HashMap::new()));
    let capacity = Arc::new(Semaphore::new(usize::from(max_sessions)));
    let factory = Arc::new(factory);
    let patch_peers = peers.clone();

    let offer = move |Query(query): Query<SessionQuery>, Json(req): Json<Offer>| {
        let peers = peers.clone();
        let capacity = capacity.clone();
        let config = rtc.clone();
        let factory = factory.clone();
        let rtvi = rtvi.clone();
        let sessions = sessions.clone();
        async move {
            if req.r#type != "offer" {
                return Err(error(StatusCode::BAD_REQUEST, "Expected an SDP offer"));
            }
            if let Some(id) = &req.pc_id {
                let peer = peers
                    .lock()
                    .unwrap()
                    .get(id)
                    .cloned()
                    .ok_or_else(|| error(StatusCode::NOT_FOUND, "Peer connection not found"))?;
                let answer = peer
                    .renegotiate(id, req.sdp, req.restart_pc.unwrap_or(false))
                    .await
                    .map_err(signaling_error)?;
                if answer.pc_id != *id {
                    let mut registry = peers.lock().unwrap();
                    // The application may have ended while ICE gathered. An
                    // already-removed session must never be registered again.
                    if registry.remove(id).is_none() {
                        return Err(error(StatusCode::NOT_FOUND, "Peer connection not found"));
                    }
                    registry.insert(answer.pc_id.clone(), peer);
                }
                return Ok(Json(answer));
            }
            if sessions.shutdown.is_cancelled() {
                return Err(error(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "Server is shutting down",
                ));
            }
            let permit = capacity
                .try_acquire_owned()
                .map_err(|_| error(StatusCode::SERVICE_UNAVAILABLE, "Session capacity reached"))?;
            let (peer, answer) = SmallWebRtcPeer::accept_offer(req.sdp, config)
                .await
                .map_err(|err| error(StatusCode::BAD_REQUEST, err.to_string()))?;
            let info = SmallWebRtcSessionInfo {
                pc_id: answer.pc_id.clone(),
                session_id: query
                    .session_id
                    .unwrap_or_else(|| generate_unique_id("session")),
                request_data: req.request_data,
            };
            let signaling = peer.signaling();
            peers
                .lock()
                .unwrap()
                .insert(info.pc_id.clone(), signaling.clone());
            let registration = Registration {
                signaling,
                peers,
                _permit: permit,
            };
            let options = SmallWebRtcOptions {
                rtvi,
                shutdown: sessions.shutdown.child_token(),
            };
            sessions.spawn(async move {
                let _registration = registration;
                let pc_id = info.pc_id.clone();
                let (processors, params) = factory(info);
                if let Err(err) = run_smallwebrtc_session(peer, processors, params, options).await {
                    tracing::warn!(%err, pc_id, "SmallWebRTC session ended with an error");
                }
            });
            Ok(Json(answer))
        }
    };
    let patch = move |Json(req): Json<CandidatePatch>| {
        let peers = patch_peers.clone();
        async move {
            let peer = peers
                .lock()
                .unwrap()
                .get(&req.pc_id)
                .cloned()
                .ok_or_else(|| error(StatusCode::NOT_FOUND, "Peer connection not found"))?;
            peer.add_ice_candidates(&req.pc_id, req.candidates)
                .await
                .map_err(signaling_error)?;
            Ok::<_, HttpError>(Json(json!({"status":"success"})))
        }
    };
    Router::new()
        .route(
            "/status",
            get(|| async { Json(json!({"status":"ready", "transports":["webrtc"]})) }),
        )
        .route("/api/offer", post(offer).patch(patch))
}
