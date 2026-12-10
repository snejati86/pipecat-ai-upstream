// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! Optional user acknowledgment detection and synthesized bot backchannels.
//! The user gate belongs between STT and turn detection. Supply the decision
//! appropriate for the application (for example, a locale-specific phrase list).
//! A separate TTS service can voice bot acknowledgments without taking over
//! the LLM's response stream.

use std::mem::discriminant;

use async_trait::async_trait;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::frames::{
    AggregatedTextFrame, BotBackchannelFrame, FrameEnum, TranscriptionFrame, UserBackchannelFrame,
};
use crate::processors::{FrameDirection, Processor, ProcessorContext};
use crate::services::TTSService;
use crate::utils::id::obj_id;

/// While bot output overlaps user speech, hold the speech boundaries until a
/// transcript can distinguish an acknowledgment from a user interruption.
/// All ordinary non-overlapping user turns keep their usual timing.
pub struct UserBackchannelGate {
    id: u64,
    name: &'static str,
    acknowledges: Box<dyn Fn(&TranscriptionFrame) -> bool + Send + Sync>,
    bot_speaking: bool,
    holding: bool,
    acknowledged: bool,
    accepted: bool,
    ended: bool,
    boundaries: Vec<FrameEnum>,
}
crate::impl_processor!(UserBackchannelGate);

impl UserBackchannelGate {
    pub fn new(acknowledges: impl Fn(&TranscriptionFrame) -> bool + Send + Sync + 'static) -> Self {
        Self {
            id: obj_id(),
            name: "UserBackchannelGate",
            acknowledges: Box::new(acknowledges),
            bot_speaking: false,
            holding: false,
            acknowledged: false,
            accepted: false,
            ended: false,
            boundaries: vec![],
        }
    }

    fn reset(&mut self) {
        self.boundaries.clear();
        self.holding = false;
        self.acknowledged = false;
        self.accepted = false;
        self.ended = false;
    }
}

fn speech_began(frame: &FrameEnum) -> bool {
    matches!(
        frame,
        FrameEnum::VADUserStartedSpeaking(_) | FrameEnum::UserStartedSpeaking(_)
    )
}

fn speech_ended(frame: &FrameEnum) -> bool {
    matches!(
        frame,
        FrameEnum::VADUserStoppedSpeaking(_) | FrameEnum::UserStoppedSpeaking(_)
    )
}

#[async_trait]
impl Processor for UserBackchannelGate {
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
        match &frame {
            FrameEnum::BotStartedSpeaking(_) => self.bot_speaking = true,
            FrameEnum::BotStoppedSpeaking(_) => self.bot_speaking = false,
            FrameEnum::Start(_) | FrameEnum::End(_) | FrameEnum::Cancel(_) => {
                self.bot_speaking = false;
                self.reset();
            }
            _ => {}
        }
        if direction == FrameDirection::Upstream {
            ctx.send(frame, direction);
            return;
        }

        if speech_began(&frame) {
            if self.ended {
                self.reset();
            }
            self.acknowledged = false;
            self.holding |= self.bot_speaking && !self.accepted;
        }
        if speech_ended(&frame) {
            self.ended = true;
        }
        if speech_ended(&frame) && self.acknowledged {
            // STT finalization can still follow this stop. Suppress it too.
            return;
        }
        if (speech_began(&frame) || speech_ended(&frame)) && self.holding {
            if !self
                .boundaries
                .iter()
                .any(|f| discriminant(f) == discriminant(&frame))
            {
                self.boundaries.push(frame);
            }
            return;
        }
        if speech_began(&frame) {
            self.accepted = true;
        }

        match frame {
            FrameEnum::InterimTranscription(_) | FrameEnum::UserSpeaking(_)
                if self.holding || (self.bot_speaking && !self.accepted) => {}
            FrameEnum::TranscriptionFinalized(_) if self.acknowledged || self.holding => {
                self.reset()
            }
            FrameEnum::TranscriptionFinalized(_) => {
                self.reset();
                ctx.send(frame, direction);
            }
            FrameEnum::UserBackchannel(_) => {
                self.reset();
                self.acknowledged = true;
                ctx.send(frame, direction);
            }
            FrameEnum::Transcription(f)
                if self.holding || (self.bot_speaking && !self.accepted) =>
            {
                if f.text.trim().is_empty() {
                    return;
                }
                if (self.acknowledges)(&f) {
                    self.reset();
                    self.acknowledged = true;
                    ctx.send_downstream(
                        UserBackchannelFrame::new(f.text, f.user_id, f.timestamp).into(),
                    );
                } else {
                    let (ends, starts): (Vec<_>, Vec<_>) =
                        self.boundaries.drain(..).partition(speech_ended);
                    self.holding = false;
                    self.acknowledged = false;
                    self.accepted = ends.is_empty() && !f.finalized;
                    for boundary in starts {
                        ctx.send_downstream(boundary);
                    }
                    ctx.send_downstream(f.into());
                    for boundary in ends {
                        ctx.send_downstream(boundary);
                    }
                }
            }
            FrameEnum::Transcription(f) => {
                self.acknowledged = false;
                if f.finalized || self.ended {
                    self.accepted = false;
                }
                ctx.send_downstream(f.into());
            }
            other => ctx.send(other, direction),
        }
    }
}

struct SpeechJob {
    frame: BotBackchannelFrame,
    interruption: CancellationToken,
}

/// Synthesizes queued bot acknowledgments in order with a dedicated TTS
/// service. Put this upstream of the output transport and assistant context
/// aggregator. The tagged text is emitted alongside the first audio segment.
pub struct BotBackchannelTts {
    id: u64,
    name: &'static str,
    service: Option<Box<dyn TTSService>>,
    sender: Option<mpsc::UnboundedSender<SpeechJob>>,
    worker: Option<JoinHandle<Box<dyn TTSService>>>,
    shutdown: CancellationToken,
    interruption: CancellationToken,
}
crate::impl_processor!(BotBackchannelTts);

impl BotBackchannelTts {
    pub fn new(service: impl TTSService + 'static) -> Self {
        Self {
            id: obj_id(),
            name: "BotBackchannelTts",
            service: Some(Box::new(service)),
            sender: None,
            worker: None,
            shutdown: CancellationToken::new(),
            interruption: CancellationToken::new(),
        }
    }

    async fn stop(&mut self) {
        self.shutdown.cancel();
        self.sender = None;
        if let Some(worker) = self.worker.take() {
            self.service = worker.await.ok();
        }
        self.shutdown = CancellationToken::new();
        self.interruption = CancellationToken::new();
    }

    fn queue(&mut self, frame: BotBackchannelFrame, ctx: &ProcessorContext) {
        if self.sender.is_none() {
            let Some(mut service) = self.service.take() else {
                return;
            };
            let (sender, mut jobs) = mpsc::unbounded_channel::<SpeechJob>();
            self.sender = Some(sender);
            let shutdown = self.shutdown.clone();
            let downstream = ctx.downstream_sender();
            let upstream = ctx.upstream_sender();
            self.worker = Some(tokio::spawn(async move {
                service.start().await;
                loop {
                    let job = tokio::select! {
                        biased;
                        _=shutdown.cancelled()=> break,
                        Some(job)=jobs.recv()=>job,
                        else=>break,
                    };
                    let frames = tokio::select! {
                        biased;
                        _=shutdown.cancelled()=>break,
                        _=job.interruption.cancelled(), if job.frame.interruptible=>continue,
                        output=service.run_tts_with_text_type(&job.frame.text, "backchannel")=>output,
                    };
                    let frames = match frames {
                        Ok(frames) => frames,
                        Err(error) => {
                            let _ = upstream.send(error.error_frame().into());
                            continue;
                        }
                    };
                    let mut announce = true;
                    for mut f in frames {
                        let has_audio = match &mut f {
                            FrameEnum::OutputAudioRaw(a) => {
                                a.interruptible = job.frame.interruptible;
                                !a.audio.audio.is_empty()
                            }
                            FrameEnum::TTSAudioRaw(a) => {
                                a.interruptible = job.frame.interruptible;
                                !a.audio.audio.is_empty()
                            }
                            FrameEnum::TTSStarted(a) => {
                                a.interruptible = job.frame.interruptible;
                                false
                            }
                            FrameEnum::TTSStopped(a) => {
                                a.interruptible = job.frame.interruptible;
                                false
                            }
                            _ => false,
                        };
                        if announce && has_audio {
                            let mut text = AggregatedTextFrame::new(
                                job.frame.text.clone(),
                                "backchannel".into(),
                                true,
                            );
                            text.append_to_context = job.frame.append_to_context;
                            text.interruptible = job.frame.interruptible;
                            let _ = downstream.send(text.into());
                            announce = false;
                        }
                        let _ = downstream.send(f);
                    }
                }
                service.stop().await;
                service
            }));
        }
        if let Some(sender) = &self.sender {
            let _ = sender.send(SpeechJob {
                frame,
                interruption: self.interruption.clone(),
            });
        }
    }
}

#[async_trait]
impl Processor for BotBackchannelTts {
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
            FrameEnum::BotBackchannel(f) if direction == FrameDirection::Downstream => {
                if !f.text.trim().is_empty() {
                    self.queue(f, ctx);
                }
            }
            FrameEnum::Interruption(_) => {
                self.interruption.cancel();
                self.interruption = CancellationToken::new();
                ctx.send(frame, direction);
            }
            FrameEnum::End(_) | FrameEnum::Cancel(_) => {
                self.stop().await;
                ctx.send(frame, direction);
            }
            other => ctx.send(other, direction),
        }
    }
    async fn cleanup(&mut self) {
        self.stop().await;
    }
}

impl Drop for BotBackchannelTts {
    fn drop(&mut self) {
        self.shutdown.cancel();
    }
}
