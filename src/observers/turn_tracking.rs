// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use tokio::sync::broadcast;
use tokio::task::AbortHandle;

use super::turn_trace::TracingContext;
use super::{FramePushed, FrameSignal, Observer, SpeechEvent};
use crate::frames::FrameType;

/// Start and end events for numbered conversation turns.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TurnTrackingEvent {
    Started {
        number: u64,
    },
    Ended {
        number: u64,
        duration: Duration,
        interrupted: bool,
    },
}

#[derive(Default)]
struct State {
    number: u64,
    started_at: Option<u64>,
    bot_speaking: bool,
    bot_has_spoken: bool,
    ended: bool,
    timer: Option<AbortHandle>,
    timer_generation: u64,
    trace: Option<TracingContext>,
}

impl State {
    fn start(&mut self, at: u64, events: &broadcast::Sender<TurnTrackingEvent>) {
        self.number += 1;
        self.started_at = Some(at);
        self.bot_has_spoken = false;
        if let Some(trace) = &self.trace {
            trace.start_turn(self.number);
        }
        let _ = events.send(TurnTrackingEvent::Started {
            number: self.number,
        });
    }

    fn finish(
        &mut self,
        at: u64,
        interrupted: bool,
        events: &broadcast::Sender<TurnTrackingEvent>,
    ) {
        if let Some(start) = self.started_at.take() {
            let duration = Duration::from_nanos(at.saturating_sub(start));
            if let Some(trace) = &self.trace {
                trace.finish_turn(duration, interrupted, self.ended);
            }
            let _ = events.send(TurnTrackingEvent::Ended {
                number: self.number,
                duration,
                interrupted,
            });
        }
    }

    fn cancel_timer(&mut self) {
        if let Some(timer) = self.timer.take() {
            self.timer_generation += 1;
            timer.abort();
        }
    }
}

/// Track one pipeline's turns, including pauses between segments of bot speech.
pub struct TurnTrackingObserver {
    state: Arc<Mutex<State>>,
    events: broadcast::Sender<TurnTrackingEvent>,
    end_grace: Duration,
}

impl TurnTrackingObserver {
    pub fn new(end_grace: Duration) -> Self {
        Self {
            state: Arc::new(Mutex::new(State::default())),
            events: broadcast::channel(32).0,
            end_grace,
        }
    }

    pub fn subscribe(&self) -> broadcast::Receiver<TurnTrackingEvent> {
        self.events.subscribe()
    }

    pub(super) fn with_trace(end_grace: Duration, trace: TracingContext) -> Self {
        let observer = Self::new(end_grace);
        observer.state.lock().unwrap().trace = Some(trace);
        observer
    }

    fn schedule_end(&self, state: &mut State, at: u64) {
        state.cancel_timer();
        let Some(deadline) = tokio::time::Instant::now().checked_add(self.end_grace) else {
            return;
        };
        let generation = state.timer_generation;
        let shared = Arc::downgrade(&self.state);
        let events = self.events.clone();
        state.timer = Some(
            tokio::spawn(async move {
                tokio::time::sleep_until(deadline).await;
                if let Some(shared) = shared.upgrade() {
                    let mut state = shared.lock().unwrap();
                    if state.timer_generation == generation {
                        state.timer = None;
                        state.finish(at, false, &events);
                    }
                }
            })
            .abort_handle(),
        );
    }
}

impl Default for TurnTrackingObserver {
    fn default() -> Self {
        Self::new(Duration::from_millis(2500))
    }
}

#[async_trait]
impl Observer for TurnTrackingObserver {
    async fn on_push_frame(&self, frame: &FramePushed) {
        match frame.frame_type {
            FrameType::Start => {
                let mut state = self.state.lock().unwrap();
                if state.number == 0 && !state.ended {
                    state.start(frame.timestamp, &self.events);
                }
            }
            FrameType::End | FrameType::Cancel => {
                let mut state = self.state.lock().unwrap();
                state.ended = true;
                state.cancel_timer();
                state.finish(frame.timestamp, true, &self.events);
                if let Some(trace) = &state.trace {
                    trace.finish_conversation();
                }
            }
            _ => {}
        }
    }

    async fn on_signal(&self, frame: &FramePushed, signal: &FrameSignal) {
        let FrameSignal::Speech(event) = signal else {
            return;
        };
        let mut state = self.state.lock().unwrap();
        if state.ended {
            return;
        }
        match event {
            SpeechEvent::UserStarted => {
                if state.bot_speaking || state.bot_has_spoken {
                    state.cancel_timer();
                    let interrupted = state.bot_speaking;
                    state.bot_speaking = false;
                    state.finish(frame.timestamp, interrupted, &self.events);
                }
                if state.started_at.is_none() {
                    state.start(frame.timestamp, &self.events);
                }
            }
            SpeechEvent::BotStarted => {
                state.cancel_timer();
                state.bot_speaking = true;
                state.bot_has_spoken = true;
            }
            SpeechEvent::BotStopped if state.bot_speaking => {
                state.bot_speaking = false;
                if state.started_at.is_some() {
                    self.schedule_end(&mut state, frame.timestamp);
                }
            }
            _ => {}
        }
    }

    fn on_pipeline_shutdown(&self) {
        let mut state = self.state.lock().unwrap();
        state.ended = true;
        state.cancel_timer();
        if let Some(trace) = &state.trace {
            trace.finish_conversation();
        }
    }
}

impl Drop for TurnTrackingObserver {
    fn drop(&mut self) {
        self.on_pipeline_shutdown();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::frames::{
        BotStartedSpeakingFrame, BotStoppedSpeakingFrame, StartFrame, UserStartedSpeakingFrame,
    };
    use crate::pipeline::{ChannelPipeline, PipelineOptions};

    async fn event(events: &mut broadcast::Receiver<TurnTrackingEvent>) -> TurnTrackingEvent {
        tokio::time::timeout(Duration::from_secs(2), events.recv())
            .await
            .expect("turn event was not reported")
            .unwrap()
    }

    #[tokio::test]
    async fn tracks_interruption_and_ends_a_turn_after_the_final_bot_segment() {
        let observer = Arc::new(TurnTrackingObserver::new(Duration::from_millis(40)));
        let mut events = observer.subscribe();
        let pipeline = ChannelPipeline::with_options(
            Vec::new(),
            PipelineOptions {
                observers: vec![observer],
                ..Default::default()
            },
        );
        pipeline
            .send(StartFrame::new(16000, 24000, true, true).into())
            .await;
        assert_eq!(
            event(&mut events).await,
            TurnTrackingEvent::Started { number: 1 }
        );

        pipeline.send(BotStartedSpeakingFrame::new().into()).await;
        pipeline.send(UserStartedSpeakingFrame::new().into()).await;
        pipeline.send(BotStoppedSpeakingFrame::new().into()).await;
        assert!(matches!(
            event(&mut events).await,
            TurnTrackingEvent::Ended {
                number: 1,
                interrupted: true,
                ..
            }
        ));
        assert_eq!(
            event(&mut events).await,
            TurnTrackingEvent::Started { number: 2 }
        );

        pipeline.send(BotStartedSpeakingFrame::new().into()).await;
        pipeline.send(BotStoppedSpeakingFrame::new().into()).await;
        pipeline.send(BotStartedSpeakingFrame::new().into()).await;
        pipeline.send(BotStoppedSpeakingFrame::new().into()).await;
        assert!(matches!(
            event(&mut events).await,
            TurnTrackingEvent::Ended {
                number: 2,
                interrupted: false,
                ..
            }
        ));
        pipeline.shutdown().await;
        assert!(events.try_recv().is_err());
    }
}
