// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use super::{now_iso8601, DeepgramSTTService, FrameEnum, Message};
use crate::frames::{
    EagerTranscriptionFrame, InterimTranscriptionFrame, TranscriptionFrame,
    UserStartedSpeakingFrame, UserStoppedSpeakingFrame, UserTurnResponseCancelFrame,
};
use crate::services::{endpoint_url, ServiceError, WsStream};
use crate::turns::eager::tag_stt_stream;
use futures_util::StreamExt;
use serde::Deserialize;
use serde_json::Value;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

/// How long the provider may take to confirm a new connection.
const CONFIRMATION_TIMEOUT: Duration = Duration::from_secs(10);

/// A message on the Flux (`/v2/listen`) stream.
#[derive(Debug, Deserialize)]
#[serde(tag = "type")]
enum FluxMessage {
    Connected,
    TurnInfo(TurnInfo),
    Error(ProviderError),
    #[serde(other)]
    Other,
}

#[derive(Debug, Deserialize)]
struct TurnInfo {
    event: TurnEvent,
    #[serde(default)]
    transcript: String,
    #[serde(default)]
    languages: Vec<String>,
}

#[derive(Debug, Deserialize)]
enum TurnEvent {
    StartOfTurn,
    Update,
    EagerEndOfTurn,
    TurnResumed,
    EndOfTurn,
    #[serde(other)]
    Other,
}

#[derive(Debug, Deserialize)]
struct ProviderError {
    code: Option<String>,
    description: Option<String>,
}

impl From<ProviderError> for ServiceError {
    fn from(error: ProviderError) -> Self {
        ServiceError::Provider(format!(
            "[{}] {}",
            error.code.as_deref().unwrap_or("unknown"),
            error.description.as_deref().unwrap_or("unknown error")
        ))
    }
}

pub(super) fn listen_url(
    service: &DeepgramSTTService,
    host: &str,
    eager: bool,
) -> Result<reqwest::Url, ServiceError> {
    if service.channels != 1 || service.encoding != "linear16" || service.sample_rate == 0 {
        return Err(ServiceError::Config(
            "Deepgram Flux requires mono linear16 PCM with a positive sample rate".into(),
        ));
    }
    let mut url = endpoint_url(host, &["v2", "listen"])?;
    {
        let mut query = url.query_pairs_mut();
        query
            .append_pair("model", &service.model)
            .append_pair("sample_rate", &service.sample_rate.to_string())
            .append_pair("encoding", "linear16");
        if eager {
            query.append_pair("eager_eot_threshold", "0.5");
        }
        if service.profanity_filter {
            query.append_pair("profanity_filter", "true");
        }
        if let Some(enabled) = service.redact_usage {
            query.append_pair("redact_usage", if enabled { "true" } else { "false" });
        }
        if service.model == "flux-general-multi" {
            let mut seen = std::collections::HashSet::new();
            for hint in &service.language_hints {
                let code = hint.split('-').next().unwrap_or_default();
                if matches!(
                    code,
                    "de" | "en" | "es" | "fr" | "hi" | "it" | "ja" | "nl" | "pt" | "ru"
                ) && seen.insert(code)
                {
                    query.append_pair("language_hint", code);
                }
            }
        }
    }
    Ok(url)
}

/// Wait for the provider to accept the stream's settings.
pub(super) async fn wait_for_connected(
    stream: &mut WsStream,
    cancelled: &CancellationToken,
) -> Result<(), ServiceError> {
    let read = async {
        while let Some(packet) = stream.next().await {
            let packet = packet.map_err(|error| ServiceError::Receive(Box::new(error)))?;
            let raw = match &packet {
                Message::Text(text) => text.as_bytes(),
                Message::Binary(bytes) => bytes,
                Message::Close(_) => break,
                _ => continue,
            };
            match serde_json::from_slice(raw) {
                Ok(FluxMessage::Connected) => return Ok(()),
                Ok(FluxMessage::Error(error)) => return Err(error.into()),
                Ok(FluxMessage::TurnInfo(_) | FluxMessage::Other) | Err(_) => {}
            }
        }
        Err(ServiceError::Handshake(
            "Flux closed before confirming the connection".into(),
        ))
    };
    tokio::select! {
        _ = cancelled.cancelled() => Err(ServiceError::Cancelled),
        result = tokio::time::timeout(CONFIRMATION_TIMEOUT, read) => result.unwrap_or_else(|_| {
            Err(ServiceError::Handshake(format!(
                "Flux did not send Connected within {}s",
                CONFIRMATION_TIMEOUT.as_secs()
            )))
        }),
    }
}

/// Owns the turn state for one confirmed provider connection.
pub(super) struct Turns {
    stream: u64,
    eager: bool,
    english_model: bool,
    active: bool,
    prediction: Option<u64>,
}

impl Turns {
    pub(super) fn new(eager: bool, model: &str) -> Self {
        Self {
            stream: crate::utils::id::obj_id(),
            eager,
            english_model: model == "flux-general-en",
            active: false,
            prediction: None,
        }
    }

    /// A provider packet produces at most a final transcript and a stop. An
    /// error reported by the provider ends the connection.
    pub(super) fn receive(
        &mut self,
        raw: &[u8],
        user_id: &str,
    ) -> Result<Vec<FrameEnum>, ServiceError> {
        // The raw packet travels with each transcript, so parse the bytes
        // once and read the typed view out of the parsed tree.
        let Ok(data) = serde_json::from_slice::<Value>(raw) else {
            tracing::warn!("Deepgram Flux: malformed response");
            return Ok(vec![]);
        };
        let info = match FluxMessage::deserialize(&data) {
            Ok(FluxMessage::TurnInfo(info)) => info,
            Ok(FluxMessage::Error(error)) => return Err(error.into()),
            Ok(FluxMessage::Connected | FluxMessage::Other) => return Ok(vec![]),
            Err(_) => {
                tracing::warn!("Deepgram Flux: malformed response");
                return Ok(vec![]);
            }
        };
        let text = info.transcript;
        let language = info
            .languages
            .into_iter()
            .next()
            .or_else(|| self.english_model.then(|| "en".to_owned()));
        let frames = match info.event {
            TurnEvent::StartOfTurn => {
                self.active = true;
                let mut start = UserStartedSpeakingFrame::new();
                if self.eager {
                    tag_stt_stream(&mut start.fields, self.stream);
                }
                vec![start.into()]
            }
            TurnEvent::Update if self.active && !text.is_empty() => {
                let mut frame = InterimTranscriptionFrame::new(text, user_id, now_iso8601());
                frame.language = language;
                frame.result = Some(data);
                vec![frame.into()]
            }
            TurnEvent::EagerEndOfTurn if self.active && self.eager => {
                let mut frame = EagerTranscriptionFrame::new(text, user_id, now_iso8601());
                tag_stt_stream(&mut frame.fields, self.stream);
                self.prediction = Some(frame.fields.id);
                frame.language = language;
                frame.result = Some(data);
                vec![frame.into()]
            }
            TurnEvent::TurnResumed => self.withdraw().into_iter().collect(),
            TurnEvent::EndOfTurn if self.active => {
                self.active = false;
                self.prediction = None;
                let mut frame = TranscriptionFrame::new(text, user_id, now_iso8601());
                frame.finalized = true;
                frame.language = language;
                frame.result = Some(data);
                vec![frame.into(), UserStoppedSpeakingFrame::new().into()]
            }
            TurnEvent::Update
            | TurnEvent::EagerEndOfTurn
            | TurnEvent::EndOfTurn
            | TurnEvent::Other => vec![],
        };
        Ok(frames)
    }

    pub(super) fn withdraw(&mut self) -> Option<FrameEnum> {
        self.prediction.take().map(|id| {
            let mut cancel = UserTurnResponseCancelFrame::for_prediction(id);
            tag_stt_stream(&mut cancel.fields, self.stream);
            cancel.into()
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        frames::StartFrame,
        processors::{processor::ProcessorContext, FrameDirection, Processor},
    };
    use futures_util::SinkExt;
    use serde_json::json;
    use tokio::{net::TcpListener, sync::mpsc};

    #[test]
    fn turn_events_match_pipecat_118_flux_handlers() {
        // Downstream frame records from the published handlers. Provider turn
        // proposals are represented by the effective turn signals Rust emits.
        let runs: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/pipecat_118_flux.json"
        ))
        .unwrap();
        for run in runs.as_array().unwrap() {
            let mut turns = Turns::new(
                run["eager"].as_bool().unwrap(),
                run["model"].as_str().unwrap(),
            );
            for event in run["events"].as_array().unwrap() {
                let input = &event[0];
                let frames = turns
                    .receive(&serde_json::to_vec(input).unwrap(), "")
                    .unwrap();
                let observed: Vec<_> = frames
                    .into_iter()
                    .map(|frame| {
                        let mut record = json!({"type": frame.name()});
                        let transcript = match frame {
                            FrameEnum::Transcription(f) => {
                                record["finalized"] = f.finalized.into();
                                Some((f.text, f.language, f.user_id, f.result))
                            }
                            FrameEnum::InterimTranscription(f) => {
                                Some((f.text, f.language, f.user_id, f.result))
                            }
                            FrameEnum::EagerTranscription(f) => {
                                Some((f.text, f.language, f.user_id, f.result))
                            }
                            _ => None,
                        };
                        if let Some((text, language, user, raw)) = transcript {
                            assert_eq!(raw.as_ref(), Some(input));
                            record["text"] = text.into();
                            record["language"] = language.into();
                            record["user_id"] = user.into();
                            record["result"] = "$input".into();
                        }
                        record
                    })
                    .collect();
                assert_eq!(json!(observed), event[1]);
            }
        }
    }

    #[test]
    fn query_only_applies_normalized_supported_hints_to_multilingual_flux() {
        let service = DeepgramSTTService::flux("key")
            .with_model("flux-general-multi")
            .with_language_hints(["en-GB", "fr", "en", "xx", "pt-BR"])
            .with_redact_usage(false);
        let url = service.build_ws_url().unwrap();
        let hints: Vec<_> = url
            .query_pairs()
            .filter(|p| p.0 == "language_hint")
            .map(|p| p.1)
            .collect();
        assert_eq!(hints, ["en", "fr", "pt"]);
        assert!(url
            .query_pairs()
            .any(|p| p.0 == "redact_usage" && p.1 == "false"));
        assert!(!url.query_pairs().any(|p| matches!(
            p.0.as_ref(),
            "eager_eot_threshold" | "channels" | "language" | "punctuate"
        )));
        assert!(DeepgramSTTService::flux("key")
            .with_channels(2)
            .build_ws_url()
            .is_err());
    }

    #[tokio::test]
    async fn flux_confirmation_refusal_and_established_drop_close_the_pending_turn() {
        for refused in [true, false] {
            let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
            let address = listener.local_addr().unwrap();
            let peer = tokio::spawn(async move {
                let (socket, _) = listener.accept().await.unwrap();
                let mut ws = tokio_tungstenite::accept_async(socket).await.unwrap();
                if refused {
                    ws.send(Message::Text(
                        json!({"type":"Error","code":"BAD_PARAMETERS","description":"unsupported"})
                            .to_string(),
                    ))
                    .await
                    .unwrap();
                } else {
                    for data in [
                        json!({"type":"Connected"}),
                        json!({"type":"TurnInfo","event":"StartOfTurn"}),
                        json!({"type":"TurnInfo","event":"EagerEndOfTurn","transcript":"draft"}),
                    ] {
                        ws.send(Message::Text(data.to_string())).await.unwrap();
                    }
                    ws.close(None).await.unwrap();
                }
            });
            let (down_tx, mut down) = mpsc::unbounded_channel();
            let (up_tx, mut up) = mpsc::unbounded_channel();
            let ctx = ProcessorContext::new(down_tx, up_tx, CancellationToken::new(), 0);
            let mut stt = DeepgramSTTService::flux("key")
                .with_eager_end_of_turn(true)
                .with_base_url(format!("ws://{address}"));
            tokio::time::timeout(Duration::from_secs(4), async {
                stt.process(StartFrame::default().into(), FrameDirection::Downstream, &ctx).await;
                let Some(FrameEnum::Error(error)) = up.recv().await else { panic!("missing Flux terminal error") };
                assert!(error.fatal);
                assert!(matches!(down.recv().await, Some(FrameEnum::Start(_))));
                if refused {
                    assert!(error.error.contains("BAD_PARAMETERS"));
                } else {
                    assert!(matches!(down.recv().await, Some(FrameEnum::UserStartedSpeaking(_))));
                    let Some(FrameEnum::EagerTranscription(eager)) = down.recv().await else { panic!("missing prediction") };
                    assert!(matches!(down.recv().await, Some(FrameEnum::UserTurnResponseCancel(f)) if f.prediction_id == Some(eager.fields.id)));
                }
                assert!(down.try_recv().is_err());
                stt.cleanup().await;
                peer.await.unwrap();
            }).await.unwrap();
        }
    }
}
