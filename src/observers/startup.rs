// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::Duration;

use async_trait::async_trait;
use tokio::sync::watch;

use super::{FrameProcessed, FramePushed, FrameSignal, Observer};
use crate::frames::FrameType;
use crate::pipeline::PipelineSetup;
use crate::processors::FrameDirection;

/// Setup and StartFrame handling time for one processor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProcessorStartupTiming {
    pub processor_id: u64,
    pub processor_name: String,
    /// Time from the first processor receiving StartFrame to this processor receiving it.
    pub start_offset: Duration,
    pub setup_duration: Duration,
    pub start_duration: Duration,
}

impl ProcessorStartupTiming {
    /// Total time spent initializing this processor across both phases.
    pub fn duration(&self) -> Duration {
        self.setup_duration + self.start_duration
    }
}

/// Connection milestones available when the first downstream client connection is observed.
/// LiveKit supplies elapsed time from session entry, including room negotiation.
/// Frames without an explicit elapsed time use the pipeline-relative transfer timestamp.
/// Processor setup and StartFrame handling are measured separately in [`StartupTimingReport`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TransportTimingReport {
    /// The bot's first connection if it preceded the client connection.
    pub bot_connected: Option<Duration>,
    pub client_connected: Duration,
}

/// Startup timing from pipeline creation until the first StartFrame reaches the output.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StartupTimingReport {
    pub total_duration: Duration,
    /// Wall-clock duration of concurrent processor setup.
    pub setup_phase: Duration,
    /// Time from setup completion until StartFrame reaches the pipeline output.
    pub start_phase: Duration,
    pub processor_timings: Vec<ProcessorStartupTiming>,
}

#[derive(Default)]
struct StartupProgress {
    setup: Option<PipelineSetup>,
    start_id: Option<u64>,
    arrivals: HashMap<u64, Duration>,
    departures: HashMap<u64, Duration>,
    reached_output: Option<Duration>,
}

impl StartupProgress {
    fn report(&self) -> Option<StartupTimingReport> {
        let setup = self.setup.as_ref()?;
        let total_duration = self.reached_output?;
        let first_arrival = self
            .arrivals
            .values()
            .copied()
            .min()
            .unwrap_or(total_duration);
        let mut processor_timings = Vec::with_capacity(setup.processors.len());
        for processor in &setup.processors {
            let arrival = self.arrivals.get(&processor.processor_id)?;
            let departure = self.departures.get(&processor.processor_id)?;
            processor_timings.push(ProcessorStartupTiming {
                processor_id: processor.processor_id,
                processor_name: processor.processor_name.clone(),
                start_offset: arrival.saturating_sub(first_arrival),
                setup_duration: processor.finished_at.saturating_sub(processor.started_at),
                start_duration: departure.saturating_sub(*arrival),
            });
        }
        processor_timings.sort_by_key(|timing| timing.start_offset);
        let setup_phase = setup.elapsed.min(total_duration);
        Some(StartupTimingReport {
            total_duration,
            setup_phase,
            start_phase: total_duration - setup_phase,
            processor_timings,
        })
    }
}

/// Observe startup for a single pipeline. Reports are retained for late subscribers.
pub struct StartupTimingObserver {
    progress: Mutex<Option<StartupProgress>>,
    report: watch::Sender<Option<StartupTimingReport>>,
    client_connection: watch::Sender<Option<Duration>>,
    bot_connection: watch::Sender<Option<Duration>>,
    transport_timing: watch::Sender<Option<TransportTimingReport>>,
}

impl StartupTimingObserver {
    pub fn new() -> Self {
        Self {
            progress: Mutex::new(Some(StartupProgress::default())),
            report: watch::channel(None).0,
            client_connection: watch::channel(None).0,
            bot_connection: watch::channel(None).0,
            transport_timing: watch::channel(None).0,
        }
    }

    pub fn subscribe(&self) -> watch::Receiver<Option<StartupTimingReport>> {
        self.report.subscribe()
    }

    /// The first downstream bot connection milestone, retained for late subscribers.
    pub fn subscribe_bot_connection(&self) -> watch::Receiver<Option<Duration>> {
        self.bot_connection.subscribe()
    }

    /// The connection report published once upon the first downstream client connection.
    pub fn subscribe_transport_timing(&self) -> watch::Receiver<Option<TransportTimingReport>> {
        self.transport_timing.subscribe()
    }

    /// Elapsed time at the first downstream client connection. See [`TransportTimingReport`].
    pub fn subscribe_client_connection(&self) -> watch::Receiver<Option<Duration>> {
        self.client_connection.subscribe()
    }
}

impl Default for StartupTimingObserver {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl Observer for StartupTimingObserver {
    async fn on_pipeline_setup(&self, data: &PipelineSetup) {
        if let Some(progress) = self.progress.lock().unwrap().as_mut() {
            progress.setup = Some(data.clone());
        }
    }

    async fn on_process_frame(&self, data: &FrameProcessed) {
        if data.direction != FrameDirection::Downstream || data.frame_type != FrameType::Start {
            return;
        }
        let mut pending = self.progress.lock().unwrap();
        let Some(progress) = pending.as_mut() else {
            return;
        };
        if *progress.start_id.get_or_insert(data.frame_id) == data.frame_id {
            progress
                .arrivals
                .entry(data.processor_id)
                .or_insert_with(|| Duration::from_nanos(data.timestamp));
        }
    }

    async fn on_signal(&self, data: &FramePushed, signal: &FrameSignal) {
        let FrameSignal::TransportConnected { bot, elapsed } = signal else {
            return;
        };
        if data.direction != FrameDirection::Downstream {
            return;
        }
        let at = elapsed.unwrap_or_else(|| Duration::from_nanos(data.timestamp));
        if *bot {
            self.bot_connection.send_if_modified(|current| {
                if current.is_some() {
                    return false;
                }
                *current = Some(at);
                true
            });
        } else if self.transport_timing.send_if_modified(|report| {
            if report.is_some() {
                return false;
            }
            *report = Some(TransportTimingReport {
                bot_connected: *self.bot_connection.borrow(),
                client_connected: at,
            });
            true
        }) {
            self.client_connection.send_replace(Some(at));
        }
    }

    async fn on_push_frame(&self, data: &FramePushed) {
        if data.direction != FrameDirection::Downstream {
            return;
        }
        let at = Duration::from_nanos(data.timestamp);
        if data.frame_type != FrameType::Start {
            return;
        }
        let mut pending = self.progress.lock().unwrap();
        let Some(progress) = pending.as_mut() else {
            return;
        };
        if *progress.start_id.get_or_insert(data.frame_id) != data.frame_id {
            return;
        }
        if let Some(source) = data.source.processor_id() {
            progress.departures.entry(source).or_insert(at);
        }
        if data.destination.is_sink() {
            progress.reached_output.get_or_insert(at);
        }
        // Two processor tasks can enqueue adjacent transfer observations in reverse order.
        // Wait for each processor's departure as well as the observation at the sink.
        if let Some(report) = progress.report() {
            *pending = None;
            self.report.send_replace(Some(report));
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::frames::{ClientConnectedFrame, FrameEnum, StartFrame};
    use crate::pipeline::{ChannelPipeline, PipelineOptions};
    use crate::processors::{Processor, ProcessorContext};

    struct StartupProcessor {
        id: u64,
        name: &'static str,
    }

    crate::impl_processor!(StartupProcessor);

    #[async_trait]
    impl Processor for StartupProcessor {
        fn id(&self) -> u64 {
            self.id
        }

        fn name(&self) -> &str {
            self.name
        }

        async fn setup(&mut self) {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }

        async fn process(
            &mut self,
            frame: FrameEnum,
            direction: FrameDirection,
            ctx: &ProcessorContext,
        ) {
            if matches!(frame, FrameEnum::Start(_)) {
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
            ctx.send(frame, direction);
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn reports_setup_start_and_first_client_connection() {
        let observer = Arc::new(StartupTimingObserver::new());
        let mut startup = observer.subscribe();
        let mut client = observer.subscribe_client_connection();
        let pipeline = ChannelPipeline::with_options(
            vec![
                Box::new(StartupProcessor {
                    id: 1,
                    name: "first",
                }),
                Box::new(StartupProcessor {
                    id: 2,
                    name: "second",
                }),
            ],
            PipelineOptions {
                observers: vec![observer.clone()],
                ..Default::default()
            },
        );
        pipeline.send(StartFrame::default().into()).await;
        let report =
            tokio::time::timeout(Duration::from_secs(2), startup.wait_for(Option::is_some))
                .await
                .expect("startup timing was not reported")
                .unwrap()
                .clone()
                .unwrap();
        assert_eq!(
            report.total_duration,
            report.setup_phase + report.start_phase
        );
        assert_eq!(report.processor_timings.len(), 2);
        for (index, timing) in report.processor_timings.iter().enumerate() {
            assert_eq!(timing.processor_id, index as u64 + 1);
            assert!(timing.setup_duration >= Duration::from_millis(2));
            assert!(timing.start_duration >= Duration::from_millis(2));
        }
        assert_eq!(report.processor_timings[0].start_offset, Duration::ZERO);
        assert!(report.processor_timings[1].start_offset > Duration::ZERO);
        assert_eq!(*observer.subscribe().borrow(), Some(report));

        pipeline.send(ClientConnectedFrame::default().into()).await;
        let connected =
            *tokio::time::timeout(Duration::from_secs(2), client.wait_for(Option::is_some))
                .await
                .expect("client connection was not reported")
                .unwrap();
        pipeline.send(ClientConnectedFrame::default().into()).await;
        assert!(
            tokio::time::timeout(Duration::from_millis(20), client.changed())
                .await
                .is_err()
        );
        assert_eq!(*observer.subscribe_client_connection().borrow(), connected);
        pipeline.shutdown().await;
    }
}

#[cfg(test)]
mod connection_tests {
    use super::*;
    use crate::frames::{BotConnectedFrame, ClientConnectedFrame, FrameEnum, FrameKind};
    use crate::observers::Endpoint;

    async fn deliver(
        observer: &StartupTimingObserver,
        frame: FrameEnum,
        direction: FrameDirection,
        timestamp: u64,
    ) {
        let transfer = FramePushed {
            source: Endpoint::Processor {
                id: 1,
                name: "input".into(),
            },
            destination: Endpoint::Processor {
                id: 2,
                name: "next".into(),
            },
            frame_id: frame.id(),
            frame_type: frame.frame_type(),
            frame_name: frame.name(),
            frame_kind: frame.kind(),
            timestamp,
            direction,
        };
        assert_eq!(frame.kind(), FrameKind::System);
        observer.on_push_frame(&transfer).await;
        observer
            .on_signal(&transfer, &FrameSignal::from_frame(&frame).unwrap())
            .await;
    }

    #[tokio::test]
    async fn retains_first_downstream_transport_times_and_explicit_session_clock() {
        use FrameDirection::{Downstream, Upstream};
        let observer = StartupTimingObserver::new();
        let mut watch = observer.subscribe_transport_timing();
        let bot = Duration::from_millis(30);
        let client = Duration::from_millis(45);
        deliver(&observer, ClientConnectedFrame::new().into(), Upstream, 1).await;
        deliver(&observer, BotConnectedFrame::new().into(), Upstream, 2).await;
        assert_eq!(*observer.subscribe_bot_connection().borrow(), None);
        assert_eq!(*watch.borrow(), None);
        deliver(
            &observer,
            BotConnectedFrame::with_elapsed(bot).into(),
            Downstream,
            3,
        )
        .await;
        deliver(&observer, BotConnectedFrame::new().into(), Downstream, 4).await;
        assert_eq!(*observer.subscribe_bot_connection().borrow(), Some(bot));
        assert_eq!(*watch.borrow(), None);
        deliver(
            &observer,
            ClientConnectedFrame::with_elapsed(client).into(),
            Downstream,
            5,
        )
        .await;
        let expected = Some(TransportTimingReport {
            bot_connected: Some(bot),
            client_connected: client,
        });
        assert_eq!(*watch.borrow_and_update(), expected);
        deliver(&observer, ClientConnectedFrame::new().into(), Downstream, 6).await;
        assert!(!watch.has_changed().unwrap());
        assert_eq!(*observer.subscribe_transport_timing().borrow(), expected);
        assert_eq!(
            *observer.subscribe_client_connection().borrow(),
            Some(client)
        );
    }

    #[tokio::test]
    async fn client_before_bot_publishes_once_with_pipeline_fallback() {
        let observer = StartupTimingObserver::new();
        deliver(
            &observer,
            ClientConnectedFrame::default().into(),
            FrameDirection::Downstream,
            90,
        )
        .await;
        deliver(
            &observer,
            BotConnectedFrame::new().into(),
            FrameDirection::Downstream,
            100,
        )
        .await;
        assert_eq!(
            *observer.subscribe_transport_timing().borrow(),
            Some(TransportTimingReport {
                bot_connected: None,
                client_connected: Duration::from_nanos(90)
            })
        );
        assert_eq!(
            *observer.subscribe_bot_connection().borrow(),
            Some(Duration::from_nanos(100))
        );
    }
}
