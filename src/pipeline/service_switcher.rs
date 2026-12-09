// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! Route a pipeline through one service while keeping configured backups ready.

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use futures_util::future::join_all;
use tokio::task::JoinSet;

use crate::frames::{ErrorFrame, FrameEnum, FrameFields, ServiceSwitchedFrame};
use crate::processors::{FrameDirection, Processor, ProcessorContext, ProcessorWeight};
use crate::utils::base_object::obj_id;

use super::{
    output_pump::{OutputPump, StartupOutput},
    ChannelPipeline, DirectedFrame,
};

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub enum ServiceSwitcherStrategy {
    #[default]
    Manual,
    Failover,
}

struct Route {
    ids: Vec<u64>,
    names: Vec<String>,
    usable: Vec<bool>,
    metadata: Vec<Option<FrameEnum>>,
    active: Option<usize>,
    strategy: ServiceSwitcherStrategy,
}

impl Route {
    fn select(&mut self, index: usize) -> Vec<FrameEnum> {
        let Some(previous) = self
            .active
            .replace(index)
            .filter(|previous| *previous != index)
        else {
            return Vec::new();
        };
        let mut updates =
            vec![ServiceSwitchedFrame::new(self.ids[previous], self.ids[index]).into()];
        if let Some(mut metadata) = self.metadata[index].as_ref().and_then(FrameEnum::try_clone) {
            *metadata.fields_mut() = FrameFields::new();
            updates.push(metadata);
        }
        updates
    }
}

/// Inspect current routing and mark a recovered service usable again.
#[derive(Clone)]
pub struct ServiceSwitcherHandle(Arc<Mutex<Route>>);

impl ServiceSwitcherHandle {
    fn route(&self) -> std::sync::MutexGuard<'_, Route> {
        self.0.lock().unwrap_or_else(|error| error.into_inner())
    }

    pub fn active_service_id(&self) -> Option<u64> {
        let route = self.route();
        route.active.map(|index| route.ids[index])
    }

    /// Set health information for a service. To select a recovered standby,
    /// send a `ManuallySwitchServiceFrame` through the switcher.
    pub fn set_usable(&self, service_id: u64, usable: bool) -> bool {
        let mut route = self.route();
        let Some(index) = route.ids.iter().position(|&id| id == service_id) else {
            return false;
        };
        route.usable[index] = usable;
        true
    }
}

enum Target {
    Active,
    All,
    Service(u64),
}

/// An active service with optional automatic failover.
///
/// Permanent provider errors mark the failing service unusable.
/// Failover selects the next usable service for subsequent input. Output
/// already streamed by the failed service remains in the conversation.
pub struct ServiceSwitcher {
    id: u64,
    name: &'static str,
    routing: ServiceSwitcherHandle,
    pending: Vec<Box<dyn Processor>>,
    services: Vec<ChannelPipeline>,
    pumps: Vec<OutputPump>,
    pump_tasks: JoinSet<()>,
    startup: StartupOutput,
}

crate::impl_processor!(ServiceSwitcher);

impl ServiceSwitcher {
    pub fn new(services: Vec<Box<dyn Processor>>, strategy: ServiceSwitcherStrategy) -> Self {
        let ids: Vec<_> = services.iter().map(|service| service.id()).collect();
        let route = Route {
            names: services
                .iter()
                .map(|service| service.name().to_owned())
                .collect(),
            usable: vec![true; ids.len()],
            metadata: std::iter::repeat_with(|| None).take(ids.len()).collect(),
            active: (!ids.is_empty()).then_some(0),
            ids,
            strategy,
        };
        Self {
            id: obj_id(),
            name: "ServiceSwitcher",
            routing: ServiceSwitcherHandle(Arc::new(Mutex::new(route))),
            pending: services,
            services: Vec::new(),
            pumps: Vec::new(),
            pump_tasks: JoinSet::new(),
            startup: StartupOutput::default(),
        }
    }

    pub fn handle(&self) -> ServiceSwitcherHandle {
        self.routing.clone()
    }

    fn start_pumps(&mut self, ctx: &ProcessorContext) {
        if !self.pumps.is_empty() {
            return;
        }
        for (index, service) in self.services.iter_mut().enumerate() {
            let routing = self.routing.clone();
            let forward = self.startup.forwarder(ctx);
            let cancel = ctx.cancel_token().clone();

            let pump = OutputPump::start(&mut self.pump_tasks, service, cancel, move |frame| {
                let mut route = routing.route();
                let metadata_source = match &frame.frame {
                    FrameEnum::ServiceMetadata(metadata) => Some(&metadata.service_name),
                    FrameEnum::STTMetadata(metadata) => Some(&metadata.service_name),
                    _ => None,
                };
                if metadata_source == Some(&route.names[index]) {
                    route.metadata[index] = frame.frame.try_clone();
                }
                let failed = match &frame.frame {
                    FrameEnum::Error(error) => {
                        !error.fatal && (error.category.is_permanent() || !route.usable[index])
                    }
                    _ => false,
                };
                if failed {
                    route.usable[index] = false;
                    if route.active != Some(index) {
                        return;
                    }
                    if route.strategy == ServiceSwitcherStrategy::Failover {
                        if let Some(next) = (1..route.ids.len())
                            .map(|offset| (index + offset) % route.ids.len())
                            .find(|&candidate| route.usable[candidate])
                        {
                            for update in route.select(next) {
                                forward(DirectedFrame {
                                    frame: update,
                                    direction: FrameDirection::Downstream,
                                });
                            }
                            return;
                        }
                    }
                    if let FrameEnum::Error(error) = &frame.frame {
                        forward(DirectedFrame {
                            frame: ErrorFrame::non_fatal(format!(
                                "{} can no longer do its job: {}",
                                route.names[index], error.error
                            ))
                            .into(),
                            direction: frame.direction,
                        });
                    }
                    return;
                }
                if route.active == Some(index) && !lifecycle_frame(&frame.frame) {
                    forward(frame);
                }
            });
            self.pumps.push(pump);
        }
    }

    fn activate(&self, service_id: u64) -> Result<Vec<FrameEnum>, ErrorFrame> {
        let mut route = self.routing.route();
        let Some(index) = route
            .ids
            .iter()
            .zip(&route.usable)
            .position(|(&id, &usable)| id == service_id && usable)
        else {
            return Err(ErrorFrame::non_fatal(format!(
                "Service {service_id} is unavailable"
            )));
        };
        Ok(route.select(index))
    }
}

fn target(frame: &FrameEnum) -> Target {
    let (id, include_standby) = match frame {
        FrameEnum::LLMUpdateSettings(update) => (update.service_id, update.reach_inactive_services),
        FrameEnum::TTSUpdateSettings(update) => (update.service_id, update.reach_inactive_services),
        FrameEnum::STTUpdateSettings(update) => (update.service_id, update.reach_inactive_services),
        FrameEnum::Start(_)
        | FrameEnum::End(_)
        | FrameEnum::Stop(_)
        | FrameEnum::Cancel(_)
        | FrameEnum::Interruption(_)
        | FrameEnum::ServiceMetadata(_)
        | FrameEnum::STTMetadata(_)
        | FrameEnum::LLMSetTools(_)
        | FrameEnum::LLMSetToolChoice(_)
        | FrameEnum::LLMConfigureOutput(_) => return Target::All,
        _ => return Target::Active,
    };
    match id {
        Some(id) => Target::Service(id),
        None if include_standby => Target::All,
        None => Target::Active,
    }
}

fn lifecycle_frame(frame: &FrameEnum) -> bool {
    matches!(
        frame,
        FrameEnum::Start(_) | FrameEnum::End(_) | FrameEnum::Stop(_) | FrameEnum::Cancel(_)
    )
}

#[async_trait]
impl Processor for ServiceSwitcher {
    fn name(&self) -> &str {
        self.name
    }
    fn id(&self) -> u64 {
        self.id
    }
    fn weight(&self) -> ProcessorWeight {
        ProcessorWeight::Heavy
    }

    async fn setup(&mut self) {
        self.services = self
            .pending
            .drain(..)
            .map(|processor| ChannelPipeline::new(vec![processor]))
            .collect();
    }

    async fn process(
        &mut self,
        frame: FrameEnum,
        direction: FrameDirection,
        ctx: &ProcessorContext,
    ) {
        if self.services.is_empty() {
            ctx.send(frame, direction);
            return;
        }
        let is_start = matches!(frame, FrameEnum::Start(_));
        if is_start {
            self.startup.hold();
        }
        self.start_pumps(ctx);
        if let FrameEnum::ManuallySwitchService(request) = &frame {
            match self.activate(request.service_id) {
                Ok(updates) => {
                    for update in updates {
                        ctx.send_downstream(update);
                    }
                }
                Err(error) => ctx.send_upstream(error.into()),
            }
            return;
        }

        // Keep standby LLM contexts current without starting duplicate inference.
        let standby_update = match &frame {
            FrameEnum::LLMMessagesAppend(append) => {
                let mut append = append.clone();
                append.run_llm = Some(false);
                Some(FrameEnum::from(append))
            }
            FrameEnum::LLMMessagesUpdate(update) => {
                let mut update = update.clone();
                update.run_llm = Some(false);
                Some(FrameEnum::from(update))
            }
            _ => None,
        };
        let flush = matches!(frame, FrameEnum::PipelineFlush(_));
        let lifecycle = lifecycle_frame(&frame);
        if matches!(target(&frame), Target::All) || flush {
            let dispatch = self
                .services
                .iter()
                .zip(&self.pumps)
                .map(|(service, pump)| {
                    let input = frame.try_clone();
                    async move {
                        if let Some(input) = input {
                            service.queue_frame(input, direction).await;
                        }
                        if lifecycle || flush {
                            pump.flush(service).await
                        } else {
                            Ok(())
                        }
                    }
                });
            let results = tokio::select! {
                _ = ctx.cancel_token().cancelled() => None,
                _ = ctx.interruption_token().cancelled() => None,
                results = join_all(dispatch) => Some(results),
            };
            if results
                .is_some_and(|results| lifecycle || (flush && results.iter().all(Result::is_ok)))
            {
                ctx.send(frame, direction);
            }
            if is_start {
                self.startup.release(ctx);
            }
            return;
        }

        let selected = {
            let route = self.routing.route();
            match target(&frame) {
                Target::Active => route.active,
                Target::Service(id) => route.ids.iter().position(|&service| service == id),
                Target::All => unreachable!("broadcast targets were dispatched above"),
            }
        };
        if let Some(index) = selected {
            if let Some(update) = standby_update {
                join_all(
                    self.services
                        .iter()
                        .enumerate()
                        .filter(|(standby, _)| *standby != index)
                        .filter_map(|(_, service)| update.try_clone().map(|copy| (service, copy)))
                        .map(|(service, copy)| service.queue_frame(copy, direction)),
                )
                .await;
            }
            self.services[index].queue_frame(frame, direction).await;
        } else {
            ctx.send_upstream(ErrorFrame::non_fatal("No matching service is available").into());
        }
    }

    async fn cleanup(&mut self) {
        self.pump_tasks.shutdown().await;
        self.pumps.clear();
        join_all(self.services.drain(..).map(ChannelPipeline::shutdown)).await;
    }
}
