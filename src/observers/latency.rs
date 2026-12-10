// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::Duration;

use async_trait::async_trait;
use tokio::sync::broadcast;

use super::{FramePushed, FrameSignal, Observer, SpeechEvent, ToolCallEvent, ToolCallPhase};
use crate::frames::FrameType;
use crate::metrics::MetricRecord;
use crate::processors::FrameDirection;

mod timeline;
use timeline::Timeline;
pub use timeline::{LatencyContribution, LatencyOwnerKind, TurnLatencyTimeline};

/// The reference point for a user-to-bot latency measurement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MeasuredFrom {
    ClientConnected,
    UserTurnEnd,
    EndOfSpeech,
}

/// Time from a turn boundary to the bot starting playback, with observed milestones.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TurnLatency {
    pub measured_from: MeasuredFrom,
    pub total: Duration,
    pub first_transcription: Option<Duration>,
    pub llm_started: Option<Duration>,
    pub first_llm_text: Option<Duration>,
    pub first_audio: Option<Duration>,
}

/// A service-reported timing observed within a turn.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServiceLatency {
    pub processor: String,
    pub model: Option<String>,
    /// Approximate start relative to the turn boundary, inferred from the report time.
    pub start_offset: Duration,
    pub duration: Duration,
}

/// Timing from a tool entering progress until its final result or cancellation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ToolCallLatency {
    pub id: String,
    pub name: String,
    pub start_offset: Duration,
    pub duration: Duration,
    pub cancelled: bool,
}

/// Observed and service-reported contributions to one user-to-bot measurement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TurnLatencyBreakdown {
    pub latency: TurnLatency,
    pub vad_confirmed: Option<Duration>,
    pub user_turn_released: Option<Duration>,
    pub time_to_first_byte: Vec<ServiceLatency>,
    pub text_aggregation: Vec<ServiceLatency>,
    pub tool_calls: Vec<ToolCallLatency>,
}

#[derive(Default)]
struct Contributions {
    time_to_first_byte: Vec<(u64, ServiceLatency)>,
    text_aggregation: Vec<(u64, ServiceLatency)>,
    tool_starts: HashMap<String, (String, u64)>,
    tool_calls: Vec<(u64, ToolCallLatency)>,
}

struct Turn {
    from: MeasuredFrom,
    start: u64,
    vad_confirmed: Option<u64>,
    user_turn_released: Option<u64>,
    transcription: Option<u64>,
    llm_started: Option<u64>,
    llm_text: Option<u64>,
    audio: Option<u64>,
    last_interruption: Option<u64>,
    contributions: Contributions,
    timeline: Timeline,
}

impl Turn {
    fn new(from: MeasuredFrom, start: u64) -> Self {
        Self {
            from,
            start,
            vad_confirmed: None,
            user_turn_released: None,
            transcription: None,
            llm_started: None,
            llm_text: None,
            audio: None,
            last_interruption: None,
            contributions: Contributions::default(),
            timeline: Timeline::default(),
        }
    }

    fn record_metrics(&mut self, records: &[MetricRecord], at: u64) {
        for metric in records {
            let (seconds, timings) = match metric {
                MetricRecord::Ttfb(metric) => {
                    (metric.value, &mut self.contributions.time_to_first_byte)
                }
                MetricRecord::TextAggregation(metric) => {
                    (metric.value, &mut self.contributions.text_aggregation)
                }
                _ => continue,
            };
            let Ok(duration) = Duration::try_from_secs_f64(seconds) else {
                continue;
            };
            let (processor, model) = metric.identity();
            if matches!(metric, MetricRecord::Ttfb(_)) {
                self.timeline.first_chunk(processor, duration, at);
            }
            timings.push((
                at,
                ServiceLatency {
                    processor: processor.to_owned(),
                    model: model.map(str::to_owned),
                    start_offset: Duration::ZERO,
                    duration,
                },
            ));
        }
    }

    fn record_tool_calls(&mut self, calls: &[ToolCallEvent], at: u64) {
        for call in calls {
            match call.phase {
                ToolCallPhase::InProgress => {
                    self.contributions
                        .tool_starts
                        .entry(call.id.clone())
                        .or_insert_with(|| (call.name.clone(), at));
                }
                ToolCallPhase::Completed | ToolCallPhase::Cancelled => {
                    if let Some((name, started)) = self.contributions.tool_starts.remove(&call.id) {
                        self.contributions.tool_calls.push((
                            started,
                            ToolCallLatency {
                                id: call.id.clone(),
                                name,
                                start_offset: Duration::ZERO,
                                duration: Duration::from_nanos(at.saturating_sub(started)),
                                cancelled: call.phase == ToolCallPhase::Cancelled,
                            },
                        ));
                    }
                }
                ToolCallPhase::Scheduled | ToolCallPhase::Intermediate => {}
            }
        }
    }

    fn finish(self, at: u64) -> TurnLatencyBreakdown {
        let elapsed = |time: u64| Duration::from_nanos(time.saturating_sub(self.start));
        let service_timings = |values: Vec<(u64, ServiceLatency)>| {
            values
                .into_iter()
                .map(|(observed_at, mut timing)| {
                    timing.start_offset = elapsed(observed_at).saturating_sub(timing.duration);
                    timing
                })
                .collect()
        };
        TurnLatencyBreakdown {
            latency: TurnLatency {
                measured_from: self.from,
                total: elapsed(at),
                first_transcription: self.transcription.map(elapsed),
                llm_started: self.llm_started.map(elapsed),
                first_llm_text: self.llm_text.map(elapsed),
                first_audio: self.audio.map(elapsed),
            },
            vad_confirmed: self.vad_confirmed.map(elapsed),
            user_turn_released: self.user_turn_released.map(elapsed),
            time_to_first_byte: service_timings(self.contributions.time_to_first_byte),
            text_aggregation: service_timings(self.contributions.text_aggregation),
            tool_calls: self
                .contributions
                .tool_calls
                .into_iter()
                .map(|(started_at, mut timing)| {
                    timing.start_offset = elapsed(started_at);
                    timing
                })
                .collect(),
        }
    }
}

#[derive(Default)]
struct State {
    turn: Option<Turn>,
    greeting_started_or_superseded: bool,
    pipeline_ready: Option<u64>,
    markers_seen: bool,
}

/// Broadcast turn latency once the bot starts speaking. Use one observer per pipeline.
pub struct UserBotLatencyObserver {
    state: Mutex<State>,
    events: broadcast::Sender<TurnLatency>,
    breakdowns: broadcast::Sender<TurnLatencyBreakdown>,
    timelines: broadcast::Sender<TurnLatencyTimeline>,
    min_contribution_duration: Duration,
}

impl UserBotLatencyObserver {
    pub fn new() -> Self {
        Self::with_min_contribution_duration(Duration::from_millis(5))
    }

    /// Set the shortest named contribution. Core stages remain visible down to
    /// 500 microseconds. Use zero to retain every positive measured span.
    pub fn with_min_contribution_duration(minimum: Duration) -> Self {
        Self {
            state: Mutex::new(State::default()),
            events: broadcast::channel(32).0,
            breakdowns: broadcast::channel(32).0,
            timelines: broadcast::channel(32).0,
            min_contribution_duration: minimum,
        }
    }

    pub fn subscribe(&self) -> broadcast::Receiver<TurnLatency> {
        self.events.subscribe()
    }

    /// Subscribe to latency details. Services must emit metrics for service timings to appear.
    pub fn subscribe_breakdowns(&self) -> broadcast::Receiver<TurnLatencyBreakdown> {
        self.breakdowns.subscribe()
    }

    /// Subscribe to chronological stage attribution and the combined pipeline remainder.
    pub fn subscribe_timelines(&self) -> broadcast::Receiver<TurnLatencyTimeline> {
        self.timelines.subscribe()
    }
}

impl Default for UserBotLatencyObserver {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl Observer for UserBotLatencyObserver {
    async fn on_push_frame(&self, frame: &FramePushed) {
        if frame.direction != FrameDirection::Downstream {
            return;
        }
        let mut state = self.state.lock().unwrap();
        if frame.frame_type == FrameType::Start && frame.destination.is_sink() {
            state.pipeline_ready.get_or_insert(frame.timestamp);
        }
        if frame.frame_type == FrameType::ClientConnected && !state.greeting_started_or_superseded {
            state.greeting_started_or_superseded = true;
            state.turn = Some(Turn::new(MeasuredFrom::ClientConnected, frame.timestamp));
        }
        let Some(turn) = state.turn.as_mut() else {
            return;
        };
        turn.timeline.push(frame);
        let target = match frame.frame_type {
            FrameType::Transcription => &mut turn.transcription,
            FrameType::LLMFullResponseStart => &mut turn.llm_started,
            FrameType::LLMText => &mut turn.llm_text,
            FrameType::TTSAudioRaw | FrameType::OutputAudioRaw => &mut turn.audio,
            FrameType::Interruption => {
                if turn.last_interruption != Some(frame.frame_id) {
                    turn.last_interruption = Some(frame.frame_id);
                    turn.contributions = Contributions::default();
                    turn.timeline = Timeline::default();
                    turn.llm_started = None;
                    turn.llm_text = None;
                    turn.audio = None;
                }
                return;
            }
            _ => return,
        };
        target.get_or_insert(frame.timestamp);
    }

    async fn on_signal(&self, transfer: &FramePushed, signal: &FrameSignal) {
        let mut state = self.state.lock().unwrap();
        match signal {
            FrameSignal::Speech(SpeechEvent::UserStarted | SpeechEvent::VadStarted { .. }) => {
                state.turn = None;
                state.greeting_started_or_superseded = true;
            }
            FrameSignal::Speech(SpeechEvent::UserStopped) => {
                state.greeting_started_or_superseded = true;
                if state
                    .turn
                    .as_ref()
                    .is_some_and(|turn| turn.from == MeasuredFrom::ClientConnected)
                {
                    state.turn = None;
                }
                let turn = state.turn.get_or_insert_with(|| {
                    Turn::new(MeasuredFrom::UserTurnEnd, transfer.timestamp)
                });
                turn.user_turn_released.get_or_insert(transfer.timestamp);
            }
            FrameSignal::Speech(SpeechEvent::VadStopped { confirmation_secs }) => {
                let confirmation = Duration::try_from_secs_f64(*confirmation_secs)
                    .unwrap_or_default()
                    .as_nanos()
                    .try_into()
                    .unwrap_or(u64::MAX);
                let start = transfer.timestamp.saturating_sub(confirmation);
                state.greeting_started_or_superseded = true;
                let mut turn = state
                    .turn
                    .take()
                    .filter(|turn| turn.from == MeasuredFrom::UserTurnEnd)
                    .unwrap_or_else(|| Turn::new(MeasuredFrom::EndOfSpeech, start));
                turn.from = MeasuredFrom::EndOfSpeech;
                turn.start = start;
                turn.vad_confirmed = Some(transfer.timestamp);
                state.turn = Some(turn);
            }
            FrameSignal::Speech(SpeechEvent::BotStarted) => {
                if let Some(mut turn) = state.turn.take() {
                    if self.timelines.receiver_count() != 0 {
                        let mut start = turn.start;
                        if turn.from == MeasuredFrom::ClientConnected {
                            start = start.max(state.pipeline_ready.unwrap_or_default());
                        }
                        let timeline = std::mem::take(&mut turn.timeline).finish(
                            &turn,
                            start,
                            transfer,
                            state.markers_seen,
                            self.min_contribution_duration,
                        );
                        let _ = self.timelines.send(timeline);
                    }
                    let report = turn.finish(transfer.timestamp);
                    let _ = self.events.send(report.latency.clone());
                    let _ = self.breakdowns.send(report);
                }
            }
            FrameSignal::Metrics(records) => {
                if let Some(turn) = state.turn.as_mut() {
                    turn.record_metrics(records, transfer.timestamp);
                }
            }
            FrameSignal::ToolCalls(calls) => {
                if let Some(turn) = state.turn.as_mut() {
                    turn.record_tool_calls(calls, transfer.timestamp);
                }
            }
            FrameSignal::LlmMarker { incomplete }
                if transfer.direction == FrameDirection::Downstream =>
            {
                state.markers_seen = true;
                if let Some(turn) = state.turn.as_mut() {
                    turn.timeline.marker(transfer.timestamp, *incomplete);
                }
            }
            _ => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::frames::FrameKind;
    use crate::metrics::{TTFBMetricsData, TextAggregationMetricsData};
    use crate::observers::Endpoint;

    #[test]
    fn formats_upstream_contribution_lines_in_timeline_and_cost_order() {
        let stages = [
            ("first", "transcription", "STT#1", 125),
            ("second", "LLM inference", "LLM#1", 336),
        ];
        let mut timeline = TurnLatencyTimeline {
            measured_from: MeasuredFrom::ClientConnected,
            total: Duration::from_millis(461),
            contributions: stages
                .into_iter()
                .map(|(key, label, owner, ms)| LatencyContribution {
                    key,
                    label,
                    owner: owner.into(),
                    owner_kind: LatencyOwnerKind::Service,
                    start_offset: None,
                    duration: Duration::from_millis(ms),
                })
                .collect(),
        };
        let stt = " 0.125s  transcription        [STT#1]";
        let llm = " 0.336s  LLM inference        [LLM#1]";
        let total = " 0.461s  TOTAL (from client connected)";
        assert_eq!(timeline.turn_contribution_lines(false), [stt, llm, total]);
        assert_eq!(timeline.turn_contribution_lines(true), [llm, stt, total]);
        timeline.contributions.clear();
        assert!(timeline.turn_contribution_lines(false).is_empty());
    }

    fn transfer(frame_type: FrameType, millis: u64) -> FramePushed {
        FramePushed {
            source: Endpoint::Processor {
                id: 1,
                name: "source".into(),
            },
            destination: Endpoint::Processor {
                id: 2,
                name: "destination".into(),
            },
            frame_id: millis,
            frame_type,
            frame_name: frame_type.name(),
            direction: FrameDirection::Downstream,
            timestamp: millis * 1_000_000,
            frame_kind: FrameKind::System,
        }
    }

    #[tokio::test]
    async fn reports_services_and_final_tool_results_against_vad_boundary() {
        let observer = UserBotLatencyObserver::new();
        let mut latencies = observer.subscribe();
        let mut breakdowns = observer.subscribe_breakdowns();
        observer
            .on_signal(
                &transfer(FrameType::UserStoppedSpeaking, 220),
                &FrameSignal::Speech(SpeechEvent::UserStopped),
            )
            .await;
        observer
            .on_signal(
                &transfer(FrameType::Metrics, 240),
                &FrameSignal::Metrics(vec![MetricRecord::Ttfb(TTFBMetricsData {
                    processor: "STT".into(),
                    model: Some("streaming".into()),
                    value: 0.04,
                })]),
            )
            .await;
        observer
            .on_signal(
                &transfer(FrameType::VADUserStoppedSpeaking, 200),
                &FrameSignal::Speech(SpeechEvent::VadStopped {
                    confirmation_secs: 0.05,
                }),
            )
            .await;
        for (phase, millis) in [
            (ToolCallPhase::InProgress, 300),
            (ToolCallPhase::Intermediate, 330),
            (ToolCallPhase::Completed, 380),
        ] {
            observer
                .on_signal(
                    &transfer(FrameType::FunctionCallResult, millis),
                    &FrameSignal::ToolCalls(vec![ToolCallEvent {
                        phase,
                        name: "lookup".into(),
                        id: "tool_1".into(),
                        result: None,
                    }]),
                )
                .await;
        }
        observer
            .on_signal(
                &transfer(FrameType::Metrics, 450),
                &FrameSignal::Metrics(vec![MetricRecord::TextAggregation(
                    TextAggregationMetricsData {
                        processor: "TTS".into(),
                        model: None,
                        value: 0.015,
                    },
                )]),
            )
            .await;
        observer
            .on_push_frame(&transfer(FrameType::TTSAudioRaw, 470))
            .await;
        let mut bot = transfer(FrameType::BotStartedSpeaking, 480);
        bot.direction = FrameDirection::Upstream;
        observer
            .on_signal(&bot, &FrameSignal::Speech(SpeechEvent::BotStarted))
            .await;

        let report = breakdowns.try_recv().unwrap();
        assert_eq!(latencies.try_recv().unwrap(), report.latency);
        assert_eq!(report.latency.measured_from, MeasuredFrom::EndOfSpeech);
        assert_eq!(report.latency.total, Duration::from_millis(330));
        assert_eq!(report.vad_confirmed, Some(Duration::from_millis(50)));
        assert_eq!(report.user_turn_released, Some(Duration::from_millis(70)));
        assert_eq!(report.latency.first_audio, Some(Duration::from_millis(320)));
        assert_eq!(
            report.time_to_first_byte[0].start_offset,
            Duration::from_millis(50)
        );
        assert_eq!(
            report.time_to_first_byte[0].duration,
            Duration::from_millis(40)
        );
        assert_eq!(
            report.text_aggregation[0].duration,
            Duration::from_millis(15)
        );
        assert_eq!(report.tool_calls.len(), 1);
        assert_eq!(report.tool_calls[0].duration, Duration::from_millis(80));
    }

    #[tokio::test]
    async fn later_connections_do_not_restart_the_greeting_measurement() {
        let observer = UserBotLatencyObserver::new();
        let mut latencies = observer.subscribe();
        for millis in [10, 30] {
            observer
                .on_push_frame(&transfer(FrameType::ClientConnected, millis))
                .await;
            observer
                .on_signal(
                    &transfer(FrameType::BotStartedSpeaking, millis + 10),
                    &FrameSignal::Speech(SpeechEvent::BotStarted),
                )
                .await;
        }
        assert_eq!(
            latencies.try_recv().unwrap().total,
            Duration::from_millis(10)
        );
        assert!(matches!(
            latencies.try_recv(),
            Err(broadcast::error::TryRecvError::Empty)
        ));
    }
}

#[cfg(test)]
mod timeline_tests {
    use super::*;
    use crate::frames::FrameKind;
    use crate::metrics::{TTFBMetricsData, TextAggregationMetricsData};
    use crate::observers::Endpoint;

    fn transfer(frame_type: FrameType, source: &str, ms: u64) -> FramePushed {
        FramePushed {
            source: Endpoint::Processor {
                id: 7,
                name: source.into(),
            },
            destination: Endpoint::Processor {
                id: 8,
                name: "next".into(),
            },
            frame_id: ms,
            frame_type,
            frame_name: frame_type.name(),
            direction: FrameDirection::Downstream,
            timestamp: ms * 1_000_000,
            frame_kind: FrameKind::Data,
        }
    }

    async fn push(observer: &UserBotLatencyObserver, frame: FrameType, source: &str, ms: u64) {
        observer.on_push_frame(&transfer(frame, source, ms)).await;
    }

    async fn ttfb(observer: &UserBotLatencyObserver, source: &str, reported: u64, seconds: f64) {
        observer
            .on_signal(
                &transfer(FrameType::Metrics, source, reported),
                &FrameSignal::Metrics(vec![MetricRecord::Ttfb(TTFBMetricsData {
                    processor: source.into(),
                    model: None,
                    value: seconds,
                })]),
            )
            .await;
    }

    async fn playback(observer: &UserBotLatencyObserver, ms: u64) {
        // Native transport sessions queue this actual playback notification upstream.
        let mut frame = transfer(FrameType::BotStartedSpeaking, "OUT", ms);
        frame.direction = FrameDirection::Upstream;
        observer
            .on_signal(&frame, &FrameSignal::Speech(SpeechEvent::BotStarted))
            .await;
    }

    fn stages(timeline: &TurnLatencyTimeline) -> Vec<(&str, &str, u128)> {
        assert_eq!(
            timeline.total,
            timeline
                .contributions
                .iter()
                .map(|c| c.duration)
                .sum::<Duration>()
        );
        timeline
            .contributions
            .iter()
            .map(|c| (c.key, c.owner.as_str(), c.duration.as_millis()))
            .collect()
    }

    #[tokio::test]
    async fn attributes_vad_turn_against_matching_service_metrics_and_last_transcript() {
        let observer = UserBotLatencyObserver::new();
        let mut timelines = observer.subscribe_timelines();
        observer
            .on_signal(
                &transfer(FrameType::VADUserStoppedSpeaking, "vad", 150),
                &FrameSignal::Speech(SpeechEvent::VadStopped {
                    confirmation_secs: 0.05,
                }),
            )
            .await;
        push(&observer, FrameType::Transcription, "STT", 165).await;
        push(&observer, FrameType::Transcription, "STT", 180).await;
        push(&observer, FrameType::LLMFullResponseStart, "LLM", 200).await;
        let mut forwarded = transfer(FrameType::LLMFullResponseStart, "next", 203);
        forwarded.frame_id = 200;
        observer.on_push_frame(&forwarded).await;
        ttfb(&observer, "STT", 230, 0.02).await;
        ttfb(&observer, "LLM", 245, 0.04).await;
        push(&observer, FrameType::LLMText, "LLM", 250).await;
        observer
            .on_signal(
                &transfer(FrameType::Metrics, "TTS", 280),
                &FrameSignal::Metrics(vec![MetricRecord::TextAggregation(
                    TextAggregationMetricsData {
                        processor: "TTS".into(),
                        model: None,
                        value: 0.02,
                    },
                )]),
            )
            .await;
        push(&observer, FrameType::TTSAudioRaw, "TTS", 300).await;
        playback(&observer, 310).await;
        let timeline = timelines.try_recv().unwrap();
        assert_eq!(timeline.measured_from, MeasuredFrom::EndOfSpeech);
        assert_eq!(timeline.total, Duration::from_millis(210));
        assert_eq!(
            stages(&timeline),
            [
                ("endpointing_wait", "config: VAD stop_secs", 50),
                ("transcription", "STT", 30),
                ("turn_detection", "config: user turn strategies", 20),
                ("llm_inference", "LLM", 50),
                ("sentence_aggregation", "config: text_aggregation_mode", 20),
                ("speech_synthesis", "TTS", 30),
                ("output_transport", "OUT", 10),
            ]
        );
        assert_eq!(
            timeline.contributions[3].start_offset,
            Some(Duration::from_millis(100))
        );
    }

    #[tokio::test]
    async fn attributes_marker_retries_and_overlapping_tools_once_each() {
        let observer = UserBotLatencyObserver::new();
        let mut timelines = observer.subscribe_timelines();
        let mut legacy = observer.subscribe();
        push(&observer, FrameType::ClientConnected, "client", 10).await;
        let mut ready = transfer(FrameType::Start, "startup", 20);
        ready.destination = Endpoint::PipelineSink;
        observer.on_push_frame(&ready).await;
        for at in [40, 90, 160] {
            push(&observer, FrameType::LLMFullResponseStart, "LLM", at).await;
            ttfb(&observer, "LLM", at + 10, 0.01).await;
            if at != 90 {
                observer
                    .on_signal(
                        &transfer(FrameType::LLMMarker, "LLM", at + 20),
                        &FrameSignal::LlmMarker {
                            incomplete: at == 40,
                        },
                    )
                    .await;
            }
            if at == 90 {
                for (ms, id, phase) in [
                    (110, "first", ToolCallPhase::InProgress),
                    (115, "second", ToolCallPhase::InProgress),
                    (145, "first", ToolCallPhase::Completed),
                    (150, "second", ToolCallPhase::Completed),
                ] {
                    observer
                        .on_signal(
                            &transfer(FrameType::FunctionCallResult, "LLM", ms),
                            &FrameSignal::ToolCalls(vec![ToolCallEvent {
                                phase,
                                id: id.into(),
                                name: id.into(),
                                result: None,
                            }]),
                        )
                        .await;
                }
            }
        }
        push(&observer, FrameType::LLMText, "LLM", 190).await;
        push(&observer, FrameType::TTSAudioRaw, "TTS", 200).await;
        playback(&observer, 210).await;
        let timeline = timelines.try_recv().unwrap();
        assert_eq!(legacy.try_recv().unwrap().total, Duration::from_millis(200));
        assert_eq!(timeline.total, Duration::from_millis(190));
        assert_eq!(
            stages(&timeline),
            [
                ("first_request", "bot", 20),
                ("llm_inference", "LLM", 10),
                (
                    "turn_completion",
                    "config: filter_incomplete_user_turns",
                    10
                ),
                (
                    "waiting_for_user",
                    "config: filter_incomplete_user_turns",
                    30
                ),
                ("llm_inference", "LLM", 10),
                ("llm_tool_call", "LLM", 10),
                ("function_handler", "first +1", 40),
                ("llm_inference", "LLM", 10),
                (
                    "turn_completion",
                    "config: filter_incomplete_user_turns",
                    20
                ),
                ("speech_synthesis", "TTS", 10),
                ("output_transport", "OUT", 10),
                ("pipeline", "pipecat", 10),
            ]
        );
        assert_eq!(timeline.contributions.last().unwrap().start_offset, None);
    }

    #[tokio::test]
    async fn interruption_and_missing_metrics_leave_unattributed_pipeline_time() {
        let observer = UserBotLatencyObserver::new();
        let mut timelines = observer.subscribe_timelines();
        push(&observer, FrameType::ClientConnected, "client", 10).await;
        push(&observer, FrameType::LLMFullResponseStart, "old", 20).await;
        ttfb(&observer, "old", 40, 0.02).await;
        push(&observer, FrameType::Interruption, "user", 50).await;
        // No TTFB for the replacement request. Its first text cannot by itself
        // establish how much of the preceding interval was spent on model inference.
        push(&observer, FrameType::LLMFullResponseStart, "LLM", 55).await;
        push(&observer, FrameType::LLMText, "LLM", 65).await;
        push(&observer, FrameType::TTSAudioRaw, "TTS", 66).await;
        playback(&observer, 68).await;
        let timeline = timelines.try_recv().unwrap();
        assert_eq!(
            stages(&timeline),
            [
                ("first_request", "bot", 45),
                ("speech_synthesis", "TTS", 1),
                ("pipeline", "pipecat", 12)
            ]
        );
    }
}
