// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use async_trait::async_trait;
use tokio::sync::broadcast;
use tracing::{field::Empty, info_span, Span};

use super::{FramePushed, FrameSignal, Observer, TurnLatency, TurnTrackingObserver};
use super::{SpeechEvent, UserBotLatencyObserver};
use crate::utils::helpers::generate_unique_id;

struct Spans {
    turn: Option<Span>,
    // Taken at shutdown. Initialization can race between a service and the
    // observer task. Subscriber callbacks run outside the lifecycle lock.
    conversation: Option<Arc<OnceLock<Span>>>,
}

impl Default for Spans {
    fn default() -> Self {
        Self {
            turn: None,
            conversation: Some(Arc::default()),
        }
    }
}

/// The active tracing spans for one pipeline. Clone this handle into a service
/// to give its instrumentation an explicit parent across asynchronous tasks.
#[derive(Clone)]
pub struct TracingContext {
    conversation_id: Arc<str>,
    spans: Arc<Mutex<Spans>>,
    dispatcher: Option<tracing::Dispatch>,
}

impl TracingContext {
    pub fn conversation_id(&self) -> &str {
        &self.conversation_id
    }

    pub fn conversation_span(&self) -> Option<Span> {
        self.spans
            .lock()
            .unwrap()
            .conversation
            .as_ref()?
            .get()
            .cloned()
    }

    pub fn turn_span(&self) -> Option<Span> {
        self.spans.lock().unwrap().turn.clone()
    }

    /// Use the active turn as a parent, falling back to the conversation
    /// between turns. Release the returned span when the operation ends.
    pub fn parent_span(&self) -> Option<Span> {
        let spans = self.spans.lock().unwrap();
        spans
            .turn
            .clone()
            .or_else(|| spans.conversation.as_ref()?.get().cloned())
    }

    pub(crate) fn with_current_dispatcher(mut self) -> Self {
        self.dispatcher = Some(tracing::dispatcher::get_default(Clone::clone));
        self
    }

    fn conversation_for_operation(&self) -> Option<Span> {
        let slot = self.spans.lock().unwrap().conversation.clone()?;
        let conversation = slot.get_or_init(|| {
            let open = || {
                info_span!(
                    parent: None,
                    "conversation",
                    conversation.id = self.conversation_id(),
                    conversation.type = "voice",
                )
            };
            match &self.dispatcher {
                Some(dispatch) => tracing::dispatcher::with_default(dispatch, open),
                None => open(),
            }
        });
        Some(conversation.clone())
    }

    pub(crate) fn llm_request(&self, service: &str, model: &str) -> Option<RequestSpan> {
        let parent = self.conversation_for_operation()?;
        parent.with_subscriber(|(_, dispatch)| {
            let span = tracing::dispatcher::with_default(dispatch, || {
                info_span!(
                    parent: &parent,
                    "llm",
                    service.name = service,
                    gen_ai.request.model = model,
                )
            });
            RequestSpan(Some(span))
        })
    }

    pub(super) fn start_turn(&self, number: u64) {
        let id = self.conversation_id();
        let Some(conversation) = self.conversation_for_operation() else {
            return;
        };
        let turn = info_span!(
            parent: &conversation,
            "turn",
            conversation.id = id,
            turn.number = number,
            turn.type = "conversation",
            turn.duration_seconds = Empty,
            turn.was_interrupted = Empty,
            turn.ended_by_conversation_end = Empty,
            turn.user_bot_latency_seconds = Empty,
        );
        let mut spans = self.spans.lock().unwrap();
        spans.turn = Some(turn);
    }

    pub(super) fn finish_turn(
        &self,
        duration: Duration,
        interrupted: bool,
        conversation_ended: bool,
    ) {
        let turn = self.spans.lock().unwrap().turn.take();
        if let Some(turn) = turn {
            turn.record("turn.duration_seconds", duration.as_secs_f64());
            turn.record("turn.was_interrupted", interrupted);
            turn.record("turn.ended_by_conversation_end", conversation_ended);
            close_span(turn);
        }
    }

    pub(super) fn finish_conversation(&self) {
        let (turn, _conversation) = {
            let mut spans = self.spans.lock().unwrap();
            (spans.turn.take(), spans.conversation.take())
        };
        if let Some(turn) = turn {
            turn.record("turn.was_interrupted", true);
            turn.record("turn.ended_by_conversation_end", true);
            close_span(turn);
        }
    }
}

// Measure the lifetime of the request future without placing provider logs
// (which can contain response bodies) inside the service span.
pub(crate) struct RequestSpan(Option<Span>);

impl Drop for RequestSpan {
    fn drop(&mut self) {
        if let Some(span) = self.0.take() {
            close_span(span);
        }
    }
}

fn close_span(span: Span) {
    // The subscriber may need its thread-local dispatcher to release a
    // child's reference to its parent, even during cancellation.
    if let Some(dispatch) = span.with_subscriber(|(_, dispatch)| dispatch.clone()) {
        tracing::dispatcher::with_default(&dispatch, || drop(span));
    }
}

/// Emit conversation and turn spans through the application's `tracing`
/// subscriber. Add one observer per pipeline through `PipelineOptions`.
/// The spans include timings and lifecycle metadata. Shared streaming LLM
/// services emit a conversation-scoped `llm` span per inference with the
/// service and requested model names. Turn changes arrive asynchronously.
pub struct TurnTraceObserver {
    context: TracingContext,
    turns: TurnTrackingObserver,
    latency: UserBotLatencyObserver,
    measurements: Mutex<broadcast::Receiver<TurnLatency>>,
}

impl TurnTraceObserver {
    pub fn new(conversation_id: impl Into<String>) -> Self {
        Self::with_end_grace(conversation_id, Duration::from_millis(2500))
    }

    pub fn with_end_grace(conversation_id: impl Into<String>, end_grace: Duration) -> Self {
        let context = TracingContext {
            conversation_id: Arc::from(conversation_id.into()),
            spans: Arc::default(),
            dispatcher: None,
        };
        let turns = TurnTrackingObserver::with_trace(end_grace, context.clone());
        let latency = UserBotLatencyObserver::new();
        let measurements = Mutex::new(latency.subscribe());
        Self {
            context,
            turns,
            latency,
            measurements,
        }
    }

    pub fn context(&self) -> TracingContext {
        self.context.clone()
    }
}

impl Default for TurnTraceObserver {
    fn default() -> Self {
        Self::new(generate_unique_id("conversation"))
    }
}

#[async_trait]
impl Observer for TurnTraceObserver {
    fn tracing_context(&self) -> Option<TracingContext> {
        Some(self.context())
    }

    async fn on_push_frame(&self, transfer: &FramePushed) {
        self.turns.on_push_frame(transfer).await;
        self.latency.on_push_frame(transfer).await;
    }

    async fn on_signal(&self, transfer: &FramePushed, signal: &FrameSignal) {
        self.turns.on_signal(transfer, signal).await;
        self.latency.on_signal(transfer, signal).await;
        if matches!(signal, FrameSignal::Speech(SpeechEvent::BotStarted)) {
            let measured = self.measurements.lock().unwrap().try_recv();
            if let (Ok(latency), Some(turn)) = (measured, self.context.turn_span()) {
                turn.record("turn.user_bot_latency_seconds", latency.total.as_secs_f64());
            }
        }
    }

    fn on_pipeline_shutdown(&self) {
        self.turns.on_pipeline_shutdown();
    }
}

#[cfg(test)]
mod tests {
    mod service;

    use super::*;
    use crate::frames::{
        BotStartedSpeakingFrame, BotStoppedSpeakingFrame, EndFrame, UserStartedSpeakingFrame,
        UserStoppedSpeakingFrame,
    };
    use crate::pipeline::PipelineOptions;
    use crate::session::{prepare_session, SessionParams};
    use std::{collections::HashMap, fmt::Debug};
    use tracing::{field, instrument::WithSubscriber, span, Subscriber};
    use tracing_subscriber::{layer::Context, prelude::*, registry::LookupSpan, Layer, Registry};

    #[derive(Default)]
    struct Fields(HashMap<String, String>);

    impl field::Visit for Fields {
        fn record_debug(&mut self, field: &field::Field, value: &dyn Debug) {
            self.0.insert(field.name().into(), format!("{value:?}"));
        }
    }

    #[derive(Clone, Default)]
    struct Captured(Arc<Mutex<HashMap<span::Id, SpanRecord>>>);

    struct SpanRecord {
        name: &'static str,
        parent: Option<span::Id>,
        fields: Fields,
        closed: bool,
    }

    impl<S: Subscriber + for<'lookup> LookupSpan<'lookup>> Layer<S> for Captured {
        fn on_new_span(&self, attrs: &span::Attributes<'_>, id: &span::Id, _: Context<'_, S>) {
            let mut fields = Fields::default();
            attrs.record(&mut fields);
            self.0.lock().unwrap().insert(
                id.clone(),
                SpanRecord {
                    name: attrs.metadata().name(),
                    parent: attrs.parent().cloned(),
                    fields,
                    closed: false,
                },
            );
        }

        fn on_record(&self, id: &span::Id, record: &span::Record<'_>, _: Context<'_, S>) {
            record.record(&mut self.0.lock().unwrap().get_mut(id).unwrap().fields);
        }

        fn on_close(&self, id: span::Id, _: Context<'_, S>) {
            self.0.lock().unwrap().get_mut(&id).unwrap().closed = true;
        }
    }

    async fn wait_for(check: impl Fn() -> bool) {
        tokio::time::timeout(Duration::from_secs(2), async {
            while !check() {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("missing observer event");
    }

    #[tokio::test]
    async fn session_traces_interrupted_completed_and_terminal_turns() {
        let captured = Captured::default();
        let subscriber = Registry::default().with(captured.clone());
        async {
            let observer = Arc::new(TurnTraceObserver::with_end_grace(
                "call-42",
                Duration::from_millis(25),
            ));
            let context = observer.context();
            let (pipeline, _output, _) = prepare_session(
                Vec::new(),
                &SessionParams {
                    pipeline_options: PipelineOptions {
                        observers: vec![observer],
                        ..Default::default()
                    },
                    ..Default::default()
                },
            )
            .await;
            wait_for(|| context.turn_span().is_some()).await;
            let conversation = context.conversation_span().unwrap().id().unwrap();
            let first = context.turn_span().unwrap().id().unwrap();

            pipeline.send(BotStartedSpeakingFrame::new().into()).await;
            pipeline.send(UserStartedSpeakingFrame::new().into()).await;
            pipeline.send(UserStoppedSpeakingFrame::new().into()).await;
            pipeline.send(BotStartedSpeakingFrame::new().into()).await;
            pipeline.send(BotStoppedSpeakingFrame::new().into()).await;
            wait_for(|| context.turn_span().is_none()).await;
            assert_eq!(
                context.parent_span().unwrap().id(),
                Some(conversation.clone())
            );

            pipeline.send(UserStartedSpeakingFrame::new().into()).await;
            wait_for(|| context.turn_span().is_some()).await;
            pipeline.send(EndFrame::new().into()).await;
            wait_for(|| context.conversation_span().is_none()).await;
            pipeline.shutdown().await;

            let spans = captured.0.lock().unwrap();
            assert_eq!(spans[&conversation].name, "conversation");
            assert_eq!(
                spans[&conversation].fields.0["conversation.id"],
                "\"call-42\""
            );
            let turns: Vec<_> = spans.values().filter(|span| span.name == "turn").collect();
            assert_eq!(turns.len(), 3);
            assert!(turns
                .iter()
                .all(|turn| turn.closed && turn.parent.as_ref() == Some(&conversation)));
            assert!(spans[&conversation].closed);
            assert_eq!(spans[&first].fields.0["turn.was_interrupted"], "true");
            let second = turns
                .iter()
                .find(|turn| turn.fields.0["turn.number"] == "2")
                .unwrap();
            assert_eq!(second.fields.0["turn.was_interrupted"], "false");
            assert!(
                second.fields.0["turn.user_bot_latency_seconds"]
                    .parse::<f64>()
                    .unwrap()
                    >= 0.0
            );
            let terminal = turns
                .iter()
                .find(|turn| turn.fields.0["turn.number"] == "3")
                .unwrap();
            assert_eq!(terminal.fields.0["turn.ended_by_conversation_end"], "true");
            assert!(terminal.fields.0.contains_key("turn.duration_seconds"));
        }
        .with_subscriber(subscriber)
        .await;
    }
}
