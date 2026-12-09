// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! Plivo Koyal text-to-speech via the HTTP Batch API.

use std::time::Duration;

use async_trait::async_trait;
use futures_util::StreamExt;
use serde::Serialize;

use crate::frames::{ErrorFrame, FrameEnum, OutputAudioRawFrame, TTSStartedFrame, TTSStoppedFrame};
use crate::processors::{FrameDirection, Processor, ProcessorContext, ProcessorWeight};
use crate::services::shared::tts_text::{PronunciationProvider, TtsTextTransforms};
use crate::services::{AIService, TTSService};
use crate::utils::base_object::obj_id;

#[derive(Debug, Clone, Serialize)]
pub struct PlivoTTSSettings {
    #[serde(rename = "model_id")]
    pub model: String,
    #[serde(rename = "voice_id")]
    pub voice: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub language: Option<String>,
    #[serde(rename = "pace", skip_serializing_if = "Option::is_none")]
    pub speed: Option<f32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub volume: Option<f32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pronunciation_dictionary_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub seed: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub text_normalization: Option<bool>,
}

impl Default for PlivoTTSSettings {
    fn default() -> Self {
        Self {
            model: "koyal-v1".into(),
            voice: "lC7qzMoRE7SSjaNCVeff".into(),
            language: None,
            speed: None,
            volume: None,
            pronunciation_dictionary_id: None,
            seed: None,
            text_normalization: None,
        }
    }
}

#[derive(Serialize)]
struct Request<'a> {
    text: &'a str,
    #[serde(flatten)]
    settings: &'a PlivoTTSSettings,
    output_format: OutputFormat,
}

#[derive(Serialize)]
struct OutputFormat {
    container: &'static str,
    encoding: &'static str,
    sample_rate: u32,
}

/// Stream raw PCM from Plivo's HTTPS endpoint into the Rust voice pipeline.
pub struct PlivoHttpTTSService {
    id: u64,
    name: &'static str,
    auth_id: String,
    auth_token: String,
    base_url: String,
    client: reqwest::Client,
    client_ref: Option<String>,
    sample_rate: Option<u32>,
    pipeline_sample_rate: u32,
    settings: PlivoTTSSettings,
    text_transforms: TtsTextTransforms,
}

crate::impl_processor!(PlivoHttpTTSService);

impl PlivoHttpTTSService {
    pub fn new(auth_id: impl Into<String>, auth_token: impl Into<String>) -> Self {
        Self {
            id: obj_id(),
            name: "PlivoHttpTTSService",
            auth_id: auth_id.into(),
            auth_token: auth_token.into(),
            base_url: "https://api.plivo.com".into(),
            client: reqwest::Client::builder()
                .connect_timeout(Duration::from_secs(10))
                .timeout(Duration::from_secs(90))
                .build()
                .expect("Plivo HTTP client"),
            client_ref: None,
            sample_rate: None,
            pipeline_sample_rate: 24_000,
            settings: PlivoTTSSettings::default(),
            text_transforms: TtsTextTransforms::for_provider(PronunciationProvider::Plivo, true),
        }
    }

    /// Configure transforms applied to the text sent to Plivo.
    pub fn text_transforms(&self) -> TtsTextTransforms {
        self.text_transforms.clone()
    }

    pub fn with_settings(mut self, settings: PlivoTTSSettings) -> Self {
        self.settings = settings;
        self
    }

    pub fn with_sample_rate(mut self, sample_rate: u32) -> Self {
        self.sample_rate = Some(sample_rate);
        self
    }

    pub fn with_base_url(mut self, base_url: impl Into<String>) -> Self {
        self.base_url = base_url.into();
        self
    }

    pub fn with_client_ref(mut self, client_ref: impl Into<String>) -> Self {
        self.client_ref = Some(client_ref.into());
        self
    }

    async fn stream_audio(
        &self,
        text: &str,
        mut emit: impl FnMut(FrameEnum) + Send,
    ) -> Result<(), String> {
        let mut url = reqwest::Url::parse(&self.base_url).map_err(|err| err.to_string())?;
        url.path_segments_mut()
            .map_err(|_| "invalid Plivo base URL")?
            .pop_if_empty()
            .extend(["v1", "Account", &self.auth_id, "TTS"]);
        let sample_rate = self.sample_rate.unwrap_or(self.pipeline_sample_rate);
        let output_format = OutputFormat {
            container: "raw",
            encoding: "pcm_s16le",
            sample_rate,
        };
        let mut request = self
            .client
            .post(url)
            .basic_auth(&self.auth_id, Some(&self.auth_token))
            .json(&Request {
                text,
                settings: &self.settings,
                output_format,
            });
        if let Some(client_ref) = &self.client_ref {
            request = request.header("client-ref", client_ref);
        }
        let response = request.send().await.map_err(|err| err.to_string())?;
        if !response.status().is_success() {
            let status = response.status();
            let api_id = response
                .headers()
                .get("api-id")
                .and_then(|value| value.to_str().ok())
                .unwrap_or("unknown")
                .to_owned();
            let reason = response.text().await.unwrap_or_default();
            return Err(format!(
                "Plivo returned {status} (request {api_id}): {reason}"
            ));
        }

        let mut chunks = response.bytes_stream();
        let mut trailing_byte = None;
        while let Some(chunk) = chunks.next().await {
            let chunk = chunk.map_err(|err| err.to_string())?;
            let mut audio = Vec::with_capacity(chunk.len() + 1);
            audio.extend(trailing_byte.take());
            audio.extend_from_slice(&chunk);
            if !audio.len().is_multiple_of(2) {
                trailing_byte = audio.pop();
            }
            if !audio.is_empty() {
                emit(OutputAudioRawFrame::new(audio, sample_rate, 1).into());
            }
        }
        if trailing_byte.is_some() {
            return Err("Plivo ended the PCM stream mid-sample".into());
        }
        Ok(())
    }
}

#[async_trait]
impl AIService for PlivoHttpTTSService {
    fn model(&self) -> Option<&str> {
        Some(&self.settings.model)
    }
}

#[async_trait]
impl TTSService for PlivoHttpTTSService {
    async fn run_tts(&mut self, text: &str) -> Vec<FrameEnum> {
        self.run_tts_with_text_type(text, "sentence").await
    }

    async fn run_tts_with_text_type(&mut self, source: &str, text_type: &str) -> Vec<FrameEnum> {
        let text = match self.text_transforms.prepare(source, text_type).await {
            Ok(Some(text)) => text,
            Ok(None) => return Vec::new(),
            Err(error) => return vec![error.into()],
        };
        let context_id = obj_id().to_string();
        let mut frames = vec![TTSStartedFrame::new(Some(context_id.clone())).into()];
        if let Err(err) = self.stream_audio(&text, |audio| frames.push(audio)).await {
            frames.push(ErrorFrame::new(err, false).into());
        }
        frames.push(TTSStoppedFrame::new(Some(context_id)).into());
        frames
    }
}

#[async_trait]
impl Processor for PlivoHttpTTSService {
    fn name(&self) -> &str {
        self.name
    }

    fn id(&self) -> u64 {
        self.id
    }

    fn weight(&self) -> ProcessorWeight {
        ProcessorWeight::Heavy
    }

    async fn process(
        &mut self,
        frame: FrameEnum,
        direction: FrameDirection,
        ctx: &ProcessorContext,
    ) {
        if direction != FrameDirection::Downstream {
            ctx.send(frame, direction);
            return;
        }
        let (text, text_type) = match frame {
            FrameEnum::TTSSpeak(frame) => (frame.text, "sentence"),
            FrameEnum::Text(frame) if frame.skip_tts != Some(true) => (frame.text, "sentence"),
            FrameEnum::LLMText(frame) if frame.skip_tts != Some(true) => (frame.text, "token"),
            FrameEnum::Start(start) => {
                if start.audio_out_sample_rate > 0 {
                    self.pipeline_sample_rate = start.audio_out_sample_rate;
                }
                ctx.send_downstream(start.into());
                return;
            }
            other => {
                ctx.send_downstream(other);
                return;
            }
        };
        if text.trim().is_empty() {
            return;
        }
        let Some(text) = self
            .text_transforms
            .prepare_pipeline(&text, text_type, ctx)
            .await
        else {
            return;
        };

        let context_id = obj_id().to_string();
        ctx.send_downstream(TTSStartedFrame::new(Some(context_id.clone())).into());
        let result = tokio::select! {
            biased;
            _ = ctx.interruption_token().cancelled() => return,
            _ = ctx.cancel_token().cancelled() => return,
            result = self.stream_audio(&text, |frame| ctx.send_downstream(frame)) => result,
        };
        if let Err(err) = result {
            ctx.send_upstream(ErrorFrame::new(err, false).into());
        }
        ctx.send_downstream(TTSStoppedFrame::new(Some(context_id)).into());
    }
}
