// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use std::cmp::Reverse;
use std::collections::HashSet;
use std::time::Duration;

use super::{FramePushed, MeasuredFrom, ToolCallLatency, Turn};
use crate::frames::FrameType;

/// The party associated with a Pipecat latency contribution.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LatencyOwnerKind {
    Service,
    Setting,
    Bot,
    Pipeline,
}

/// A named stretch between two consecutive milestones on the pipeline's clock.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LatencyContribution {
    /// Stable Pipecat 1.18 stage key, e.g. `"llm_inference"`.
    pub key: &'static str,
    pub label: &'static str,
    pub owner: String,
    pub owner_kind: LatencyOwnerKind,
    /// Relative to the timeline anchor. The combined pipeline remainder has no single start.
    pub start_offset: Option<Duration>,
    pub duration: Duration,
}

/// A complete accounting from the turn boundary until the first bot playback notification.
///
/// The greeting starts at the later of client connection and the StartFrame reaching
/// the pipeline sink. End of speech is inferred from VAD confirmation minus its
/// configured silence duration. The LLM's first chunk is estimated from its response
/// start frame and matching TTFB, capped at the report time. A sentence boundary is
/// estimated from the first speakable text and the first aggregation duration. Other
/// boundaries are timed frame transfers. Concurrent tool calls count once. Unmatched
/// intervals and small frame hops are combined in the final `pipeline` contribution.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TurnLatencyTimeline {
    pub measured_from: MeasuredFrom,
    pub total: Duration,
    pub contributions: Vec<LatencyContribution>,
}

impl TurnLatencyTimeline {
    /// Format the contributions and total like upstream Pipecat. Set `by_cost`
    /// to order the stages by descending duration instead of arrival.
    pub fn turn_contribution_lines(&self, by_cost: bool) -> Vec<String> {
        if self.contributions.is_empty() {
            return Vec::new();
        }
        let total: f64 = self
            .contributions
            .iter()
            .map(|stage| stage.duration.as_secs_f64())
            .sum();
        let mut contributions: Vec<_> = self.contributions.iter().collect();
        if by_cost {
            contributions.sort_by_key(|stage| Reverse(stage.duration));
        }
        let mut lines = Vec::with_capacity(contributions.len() + 1);
        for stage in contributions {
            let seconds = stage.duration.as_secs_f64();
            lines.push(format!(
                "{seconds:6.3}s  {:20} [{}]",
                stage.label, stage.owner
            ));
        }
        let anchor = if self.measured_from == MeasuredFrom::ClientConnected {
            " (from client connected)"
        } else {
            ""
        };
        lines.push(format!("{total:6.3}s  TOTAL{anchor}"));
        lines
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Silence,
    Ready,
    Released,
    Vad,
    Transcript,
    Request,
    Chunk,
    Complete,
    Incomplete,
    HandlersStart,
    HandlersEnd,
    Text,
    Sentence,
    Audio,
    Playback,
}

#[derive(Clone)]
struct Moment {
    at: u64,
    kind: Kind,
    source: String,
}

impl Moment {
    fn new(at: u64, kind: Kind, source: &str) -> Self {
        Self {
            at,
            kind,
            source: source.into(),
        }
    }
    fn derived(&self) -> bool {
        matches!(
            self.kind,
            Kind::Chunk | Kind::Sentence | Kind::HandlersStart | Kind::HandlersEnd
        )
    }
}

#[derive(Default)]
pub(super) struct Timeline {
    moments: Vec<Moment>,
    // These frames can take several downstream hops, and multiple distinct
    // transcriptions and requests may belong to the same turn.
    frame_ids: HashSet<u64>,
}

impl Timeline {
    pub fn push(&mut self, frame: &FramePushed) {
        let kind = match frame.frame_type {
            FrameType::Transcription => Kind::Transcript,
            FrameType::LLMFullResponseStart => Kind::Request,
            FrameType::LLMText => Kind::Text,
            FrameType::TTSAudioRaw => Kind::Audio,
            _ => return,
        };
        if kind == Kind::Transcript && self.seen(Kind::Request) {
            return;
        }
        if matches!(kind, Kind::Text | Kind::Audio) {
            if self.seen(kind) {
                return;
            }
        } else if !self.frame_ids.insert(frame.frame_id) {
            return;
        }
        if kind == Kind::Transcript {
            self.moments.retain(|m| m.kind != Kind::Transcript);
        }
        self.moments
            .push(Moment::new(frame.timestamp, kind, frame.source.name()));
    }

    pub fn marker(&mut self, at: u64, incomplete: bool) {
        if incomplete || !self.seen(Kind::Complete) {
            self.moments.push(Moment::new(
                at,
                if incomplete {
                    Kind::Incomplete
                } else {
                    Kind::Complete
                },
                "",
            ));
        }
    }

    pub fn first_chunk(&mut self, processor: &str, elapsed: Duration, reported_at: u64) {
        if elapsed.is_zero() {
            return;
        }
        // Associate only with the latest request, including a follow-up after tools.
        let Some(request) = self
            .moments
            .iter()
            .rev()
            .find(|m| matches!(m.kind, Kind::Chunk | Kind::Request))
            .filter(|m| m.kind == Kind::Request && m.source == processor && m.at <= reported_at)
        else {
            return;
        };
        let at = request.at.saturating_add(nanos(elapsed)).min(reported_at);
        self.moments.push(Moment::new(at, Kind::Chunk, processor));
    }

    fn seen(&self, kind: Kind) -> bool {
        self.moments.iter().any(|m| m.kind == kind)
    }

    fn handlers(&mut self, calls: &[(u64, ToolCallLatency)]) {
        let mut calls: Vec<_> = calls.iter().map(|(start, call)| (*start, call)).collect();
        calls.sort_by_key(|(at, _)| *at);
        let mut calls = calls.into_iter().peekable();
        while let Some((start, first)) = calls.next() {
            let mut end = start.saturating_add(nanos(first.duration));
            let mut longest = first;
            let mut count = 1;
            while let Some((next, call)) = calls.next_if(|(next, _)| *next <= end) {
                end = end.max(next.saturating_add(nanos(call.duration)));
                if call.duration > longest.duration {
                    longest = call;
                }
                count += 1;
            }
            let owner = if count == 1 {
                longest.name.clone()
            } else {
                format!("{} +{}", longest.name, count - 1)
            };
            self.moments
                .push(Moment::new(start, Kind::HandlersStart, ""));
            self.moments
                .push(Moment::new(end, Kind::HandlersEnd, &owner));
        }
    }

    pub fn finish(
        mut self,
        turn: &Turn,
        start: u64,
        end: &FramePushed,
        markers_seen: bool,
        minimum: Duration,
    ) -> TurnLatencyTimeline {
        let total = Duration::from_nanos(end.timestamp.saturating_sub(start));
        let anchor = match turn.from {
            MeasuredFrom::ClientConnected => Kind::Ready,
            MeasuredFrom::EndOfSpeech => Kind::Silence,
            MeasuredFrom::UserTurnEnd => Kind::Released,
        };
        if let Some(at) = turn.vad_confirmed {
            self.moments.push(Moment::new(at, Kind::Vad, ""));
        }
        let aggregation = turn
            .contributions
            .text_aggregation
            .first()
            .map(|(_, record)| record.duration);
        if let (Some(first), Some(duration)) = (
            self.moments.iter().find(|m| m.kind == Kind::Text),
            aggregation,
        ) {
            if !duration.is_zero() {
                self.moments.push(Moment::new(
                    first.at.saturating_add(nanos(duration)),
                    Kind::Sentence,
                    "",
                ));
            }
        }
        self.handlers(&turn.contributions.tool_calls);
        self.moments
            .retain(|m| m.at >= start && m.at <= end.timestamp);
        self.moments.insert(0, Moment::new(start, anchor, ""));
        self.moments.push(Moment::new(
            end.timestamp,
            Kind::Playback,
            end.source.name(),
        ));
        self.moments.sort_by_key(|m| (m.at, !m.derived()));
        let mut contributions = Vec::<LatencyContribution>::new();
        for pair in self.moments.windows(2) {
            let (a, b) = (&pair[0], &pair[1]);
            let Some((key, label, owner, owner_kind)) = stage(a, b, markers_seen) else {
                continue;
            };
            if b.at == a.at {
                continue;
            }
            let offset = Duration::from_nanos(a.at - start);
            let duration = Duration::from_nanos(b.at - a.at);
            if let Some(previous) = contributions.last_mut() {
                if previous.key == key
                    && previous.owner == owner
                    && previous.start_offset.map(|o| o + previous.duration) == Some(offset)
                {
                    previous.duration += duration;
                    continue;
                }
            }
            contributions.push(LatencyContribution {
                key,
                label,
                owner: owner.into(),
                owner_kind,
                start_offset: Some(offset),
                duration,
            });
        }
        const CORE_FLOOR: Duration = Duration::from_micros(500);
        contributions.retain(|c| {
            c.duration >= minimum
                || (matches!(
                    c.key,
                    "endpointing_wait"
                        | "first_request"
                        | "transcription"
                        | "turn_detection"
                        | "llm_inference"
                        | "speech_synthesis"
                ) && c.duration >= CORE_FLOOR)
        });
        let covered: Duration = contributions.iter().map(|c| c.duration).sum();
        if total > covered {
            contributions.push(LatencyContribution {
                key: "pipeline",
                label: "pipeline",
                owner: "pipecat".into(),
                owner_kind: LatencyOwnerKind::Pipeline,
                start_offset: None,
                duration: total - covered,
            });
        }
        TurnLatencyTimeline {
            measured_from: turn.from,
            total,
            contributions,
        }
    }
}

fn nanos(duration: Duration) -> u64 {
    duration.as_nanos().try_into().unwrap_or(u64::MAX)
}

fn stage<'a>(
    a: &'a Moment,
    b: &'a Moment,
    markers: bool,
) -> Option<(&'static str, &'static str, &'a str, LatencyOwnerKind)> {
    use Kind::*;
    use LatencyOwnerKind::{Bot, Service, Setting};
    let stage = match (a.kind, b.kind) {
        (Silence, Vad) => (
            "endpointing_wait",
            "endpointing wait",
            "config: VAD stop_secs",
            Setting,
        ),
        (Ready, Request) => ("first_request", "first request", "bot", Bot),
        (Vad, Transcript) => ("transcription", "transcription", b.source.as_str(), Service),
        (Transcript, Request) => (
            "turn_detection",
            "turn detection",
            "config: user turn strategies",
            Setting,
        ),
        (Request, Chunk) => ("llm_inference", "LLM inference", a.source.as_str(), Service),
        (Chunk, Text) if markers => (
            "awaiting_speakable_text",
            "awaiting speakable text",
            b.source.as_str(),
            Service,
        ),
        (Chunk, Text) => ("llm_inference", "LLM inference", a.source.as_str(), Service),
        (Chunk, Complete | Incomplete) | (Complete, Text) => (
            "turn_completion",
            "turn completion",
            "config: filter_incomplete_user_turns",
            Setting,
        ),
        (Incomplete, Request) => (
            "waiting_for_user",
            "waiting for user",
            "config: filter_incomplete_user_turns",
            Setting,
        ),
        (Chunk, HandlersStart) => ("llm_tool_call", "LLM tool call", a.source.as_str(), Service),
        (HandlersStart, HandlersEnd) => (
            "function_handler",
            "function handler",
            b.source.as_str(),
            Service,
        ),
        (Text, Sentence) => (
            "sentence_aggregation",
            "sentence aggregation",
            "config: text_aggregation_mode",
            Setting,
        ),
        (Text | Sentence, Audio) => (
            "speech_synthesis",
            "speech synthesis",
            b.source.as_str(),
            Service,
        ),
        (Audio, Playback) => (
            "output_transport",
            "output transport",
            b.source.as_str(),
            Service,
        ),
        _ => return None,
    };
    Some(stage)
}
