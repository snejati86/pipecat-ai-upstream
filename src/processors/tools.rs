// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! Execute registered native tool handlers and return their results to an LLM.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use futures_util::FutureExt;
use serde_json::{json, Value};
use tokio::task::{AbortHandle, JoinSet};

use crate::frames::{
    FrameEnum, FunctionCallCancelFrame, FunctionCallFromLLM, FunctionCallInProgressFrame,
    FunctionCallResultFrame, FunctionCallResultProperties,
};
use crate::utils::base_object::obj_id;

use super::{FrameDirection, Processor, ProcessorContext};

type ToolFuture = Pin<Box<dyn Future<Output = Result<Value, String>> + Send>>;
type Handler = Arc<dyn Fn(FunctionCallFromLLM, ToolProgress) -> ToolFuture + Send + Sync>;

#[derive(Clone)]
struct ToolOutputs {
    upstream: tokio::sync::mpsc::UnboundedSender<FrameEnum>,
    downstream: tokio::sync::mpsc::UnboundedSender<FrameEnum>,
}

impl ToolOutputs {
    fn new(ctx: &ProcessorContext) -> Self {
        Self {
            upstream: ctx.upstream_sender(),
            downstream: ctx.downstream_sender(),
        }
    }

    fn broadcast(&self, frame: impl Into<FrameEnum> + Clone) -> bool {
        let mut downstream = frame.clone().into();
        let mut upstream = frame.into();
        upstream.fields_mut().id = obj_id();
        downstream.fields_mut().broadcast_sibling_id = Some(upstream.fields().id);
        upstream.fields_mut().broadcast_sibling_id = Some(downstream.fields().id);
        let _ = self.downstream.send(downstream);
        self.upstream.send(upstream).is_ok()
    }
}

/// Callback for reporting an intermediate result while an asynchronous tool keeps running.
#[derive(Clone)]
pub struct ToolProgress {
    function_name: String,
    tool_call_id: String,
    arguments: Value,
    outputs: ToolOutputs,
    settled: Arc<Mutex<bool>>,
    enabled: bool,
}

impl ToolProgress {
    /// Returns false after completion/cancellation, for a null update, or when
    /// the handler is configured to cancel on interruption (a synchronous tool).
    pub fn report(&self, result: Value, run_llm: Option<bool>) -> bool {
        let settled = self.settled.lock().unwrap();
        if !self.enabled || *settled || result.is_null() {
            return false;
        }
        let mut frame = FunctionCallResultFrame::new(
            self.function_name.clone(),
            self.tool_call_id.clone(),
            self.arguments.clone(),
            result,
        );
        frame.properties = Some(FunctionCallResultProperties {
            run_llm,
            is_final: false,
        });
        self.outputs.broadcast(frame)
    }
}

/// Lifecycle options for a registered tool handler.
#[derive(Debug, Clone, Copy)]
pub struct ToolOptions {
    pub cancel_on_interruption: bool,
    pub timeout: Option<Duration>,
}

impl Default for ToolOptions {
    fn default() -> Self {
        Self {
            cancel_on_interruption: true,
            timeout: None,
        }
    }
}

struct RegisteredTool {
    handler: Handler,
    options: ToolOptions,
    cancellable_by_llm: bool,
}

struct RunningTool {
    name: String,
    arguments: Value,
    task: AbortHandle,
    settled: Arc<Mutex<bool>>,
    cancel_on_interruption: bool,
}

struct AsyncToolExtension {
    schemas: Vec<Value>,
    instructions: String,
}

impl crate::services::shared::llm_extension::LlmExtension for AsyncToolExtension {
    fn order(&self) -> i32 {
        1
    }
    fn system_instruction(&self) -> Option<&str> {
        Some(&self.instructions)
    }
    fn builtin_tools(&self) -> &[Value] {
        &self.schemas
    }
}

/// A pipeline processor for asynchronous tool execution.
///
/// Place it downstream of the LLM. Register a handler for each function this
/// processor owns and advertise the corresponding tool schemas to the LLM
/// with an `LLMSetToolsFrame`. Unknown functions stay available to other
/// processors. Results flow upstream to the LLM that emitted the call.
pub struct ToolExecutor {
    id: u64,
    name: &'static str,
    tools: HashMap<String, RegisteredTool>,
    running: HashMap<String, RunningTool>,
    tasks: JoinSet<()>,
}

crate::impl_processor!(ToolExecutor);

impl ToolExecutor {
    pub fn new() -> Self {
        Self {
            id: obj_id(),
            name: "ToolExecutor",
            tools: HashMap::new(),
            running: HashMap::new(),
            tasks: JoinSet::new(),
        }
    }

    pub fn register_function<F, Fut>(
        &mut self,
        name: impl Into<String>,
        handler: F,
        options: ToolOptions,
    ) where
        F: Fn(FunctionCallFromLLM) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Value, String>> + Send + 'static,
    {
        self.register_function_with_progress(name, move |call, _| handler(call), options);
    }

    /// Register a handler that can send intermediate results before returning its final value.
    pub fn register_function_with_progress<F, Fut>(
        &mut self,
        name: impl Into<String>,
        handler: F,
        options: ToolOptions,
    ) where
        F: Fn(FunctionCallFromLLM, ToolProgress) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Value, String>> + Send + 'static,
    {
        self.tools.insert(
            name.into(),
            RegisteredTool {
                handler: Arc::new(move |call, reporter| Box::pin(handler(call, reporter))),
                options,
                cancellable_by_llm: false,
            },
        );
    }

    /// Allow the model to cancel this asynchronous tool using `cancel_<name>`.
    pub fn set_cancellable_by_llm(&mut self, name: &str, enabled: bool) -> bool {
        let Some(tool) = self.tools.get_mut(name) else {
            return false;
        };
        if enabled && tool.options.cancel_on_interruption {
            return false;
        }
        tool.cancellable_by_llm = enabled;
        true
    }

    /// Attach this extension to the LLM after registering the handlers. It supplies
    /// the release's async-tool instructions and the schemas for opted-in cancel tools.
    pub fn llm_extension(&self) -> impl crate::services::shared::llm_extension::LlmExtension {
        let mut schemas = vec![];
        let mut names: Vec<_> = self.tools.keys().collect();
        names.sort();
        for name in names {
            let cancel = format!("cancel_{name}");
            if self.tools[name].cancellable_by_llm && !self.tools.contains_key(&cancel) {
                schemas.push(json!({"type":"function","function":{
                    "name":cancel,
                    "description":format!("Stop one running {name} call. Supply tool_call_id only when more than one call is running."),
                    "parameters":{"type":"object","properties":{"tool_call_id":{"type":"string","description":format!("ID of the running {name} call to stop.")}},"required":[]}
                }}));
            }
        }
        let mut instructions = Vec::new();
        if !schemas.is_empty() {
            instructions.push(CANCEL_INSTRUCTIONS);
        }
        if self
            .tools
            .values()
            .any(|tool| !tool.options.cancel_on_interruption)
        {
            instructions.push(crate::services::shared::tool_context::ASYNC_INSTRUCTIONS);
        }
        AsyncToolExtension {
            schemas,
            instructions: instructions.join("\n\n"),
        }
    }

    fn run_cancel_tool(&mut self, call: &FunctionCallFromLLM, ctx: &ProcessorContext) -> bool {
        let Some(name) = call.function_name.strip_prefix("cancel_") else {
            return false;
        };
        if self.tools.contains_key(&call.function_name)
            || !self.tools.get(name).is_some_and(|t| t.cancellable_by_llm)
        {
            return false;
        }
        let mut running: Vec<_> = self
            .running
            .iter()
            .filter(|(_, t)| t.name == name && !*t.settled.lock().unwrap())
            .collect();
        running.sort_by_key(|(id, _)| *id);
        let requested = call.arguments["tool_call_id"]
            .as_str()
            .filter(|id| !id.is_empty());
        let selected = match requested {
            Some(id) => running
                .iter()
                .find(|(candidate, _)| candidate.as_str() == id)
                .map(|(id, _)| (*id).clone()),
            None if running.len() == 1 => Some(running[0].0.clone()),
            _ => None,
        };
        let value = if let Some(id) = selected {
            if self.cancel_tool(&id, ctx) {
                json!({"cancelled":id, "function_name":name})
            } else {
                json!({"cancelled":null,"reason":format!("no running {name} call has that tool_call_id")})
            }
        } else if running.len() > 1 && requested.is_none() {
            json!({"cancelled":null,"reason":format!("Several {name} calls are running. Supply a tool_call_id."),
                "running":running.iter().map(|(id,t)| json!({"tool_call_id":id,"arguments":t.arguments})).collect::<Vec<_>>()})
        } else {
            json!({"cancelled":null,"reason":format!("no matching {name} call is running")})
        };
        let mut result = FunctionCallResultFrame::new(
            call.function_name.clone(),
            call.tool_call_id.clone(),
            call.arguments.clone(),
            value,
        );
        result.run_llm = Some(true);
        ToolOutputs::new(ctx).broadcast(result);
        true
    }

    fn start_call(
        &mut self,
        call: FunctionCallFromLLM,
        group_id: Option<String>,
        ctx: &ProcessorContext,
    ) {
        if self.run_cancel_tool(&call, ctx) {
            return;
        }
        let Some(tool) = self.tools.get(&call.function_name) else {
            return;
        };
        if self.running.contains_key(&call.tool_call_id) {
            return;
        }

        let mut progress = FunctionCallInProgressFrame::new(
            call.function_name.clone(),
            call.tool_call_id.clone(),
            call.arguments.clone(),
        );
        progress.group_id = group_id;
        progress.cancel_on_interruption = tool.options.cancel_on_interruption;
        let outputs = ToolOutputs::new(ctx);
        if progress.cancel_on_interruption {
            ctx.send_downstream(progress.into());
        } else {
            outputs.broadcast(progress);
            outputs.broadcast(crate::frames::BackgroundWorkStartedFrame::new(
                call.tool_call_id.clone(),
            ));
        }

        let handler = tool.handler.clone();
        let options = tool.options;
        let settled = Arc::new(Mutex::new(false));
        let tool_settled = settled.clone();
        let id = call.tool_call_id.clone();
        let name = call.function_name.clone();
        let arguments = call.arguments.clone();
        let reporter = ToolProgress {
            function_name: name.clone(),
            tool_call_id: id.clone(),
            arguments: arguments.clone(),
            outputs: outputs.clone(),
            settled: settled.clone(),
            enabled: !options.cancel_on_interruption,
        };
        let task = self.tasks.spawn(async move {
            let run = std::panic::AssertUnwindSafe(async { handler(call, reporter.clone()).await })
                .catch_unwind();
            let result = match options.timeout {
                Some(timeout) => tokio::time::timeout(timeout, run).await.ok(),
                None => Some(run.await),
            };
            if !std::mem::replace(&mut *tool_settled.lock().unwrap(), true) {
                let work_id = reporter.tool_call_id.clone();
                match result {
                    None => {
                        let mut cancel = FunctionCallCancelFrame::new(
                            reporter.function_name,
                            reporter.tool_call_id,
                        );
                        cancel.run_llm = true;
                        outputs.broadcast(cancel);
                    }
                    Some(result) => {
                        let content = match result {
                            Ok(Ok(value)) => value,
                            Ok(Err(message)) => json!({"error": message}),
                            Err(_) => json!({"error": "Tool handler panicked"}),
                        };
                        let frame = FunctionCallResultFrame::new(
                            reporter.function_name,
                            reporter.tool_call_id,
                            reporter.arguments,
                            content,
                        );
                        outputs.broadcast(frame);
                    }
                }
                if !options.cancel_on_interruption {
                    outputs.broadcast(crate::frames::BackgroundWorkFinishedFrame::new(work_id));
                }
            }
        });
        self.running.insert(
            id,
            RunningTool {
                name,
                arguments,
                task,
                settled,
                cancel_on_interruption: options.cancel_on_interruption,
            },
        );
    }

    fn cancel_tool(&self, id: &str, ctx: &ProcessorContext) -> bool {
        if let Some(tool) = self.running.get(id) {
            if !std::mem::replace(&mut *tool.settled.lock().unwrap(), true) {
                tool.task.abort();
                let frame = FunctionCallCancelFrame::new(tool.name.clone(), id.to_owned());
                let outputs = ToolOutputs::new(ctx);
                outputs.broadcast(frame);
                if !tool.cancel_on_interruption {
                    outputs.broadcast(crate::frames::BackgroundWorkFinishedFrame::new(
                        id.to_owned(),
                    ));
                }
                return true;
            }
        }
        false
    }
}

impl Default for ToolExecutor {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl Processor for ToolExecutor {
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
        while self.tasks.try_join_next().is_some() {}
        self.running.retain(|_, tool| !tool.task.is_finished());

        match &frame {
            FrameEnum::FunctionCallsStarted(batch) if direction == FrameDirection::Downstream => {
                ctx.send_downstream(batch.clone().into());
                for call in &batch.function_calls {
                    self.start_call(call.clone(), batch.group_id.clone(), ctx);
                }
                return;
            }
            FrameEnum::Interruption(_) => {
                let interrupted: Vec<_> = self
                    .running
                    .iter()
                    .filter(|(_, tool)| tool.cancel_on_interruption)
                    .map(|(id, _)| id.clone())
                    .collect();
                for id in interrupted {
                    self.cancel_tool(&id, ctx);
                }
            }
            FrameEnum::FunctionCallCancel(cancelled)
                if direction == FrameDirection::Downstream
                    && self.running.contains_key(&cancelled.tool_call_id) =>
            {
                self.cancel_tool(&cancelled.tool_call_id, ctx);
                return;
            }
            FrameEnum::Cancel(_) | FrameEnum::End(_) => {
                for id in self.running.keys() {
                    self.cancel_tool(id, ctx);
                }
            }
            _ => {}
        }

        ctx.send(frame, direction);
    }

    async fn cleanup(&mut self) {
        for tool in self.running.values() {
            *tool.settled.lock().unwrap() = true;
        }
        self.tasks.shutdown().await;
        self.running.clear();
    }
}

const CANCEL_INSTRUCTIONS: &str = r#"ASYNC TOOL CANCELLATION:
Some of your tools keep running in the background after you have replied, and some of those can be stopped early.

Work that can be stopped early has its own cancel tool, named for it: a running write_report call is stopped by cancel_write_report. Work with no such tool cannot be stopped and will finish on its own.

When the user no longer wants a result you are still waiting on, call the corresponding cancel tool. Only the call stops the work: saying you cancelled it, or that you'll skip it, leaves it running and its result will still arrive and contradict you. So when the same turn also asks for something else, make the call and answer — don't just answer.

Call the cancel tool with no arguments and it stops the one call that is running. If several calls of that same tool are running, it needs a tool_call_id to say which. Each call's id is already in the conversation: find the tool message that reported it running, which carries "status": "running", its "tool_call_id", and the arguments that call was given. Copy that id exactly as written; never invent or guess one."#;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::frames::{FunctionCallsStartedFrame, InterruptionFrame};
    use crate::pipeline::ChannelPipeline;
    use tokio::sync::Notify;

    #[tokio::test]
    async fn cancel_tool_is_opt_in_refuses_ambiguity_and_settles_target() {
        use crate::services::shared::llm_extension::LlmExtension;
        use tokio::sync::mpsc;
        use tokio_util::sync::CancellationToken;
        let mut executor = ToolExecutor::new();
        let options = ToolOptions {
            cancel_on_interruption: false,
            timeout: None,
        };
        executor.register_function("lookup", |_| std::future::pending(), options);
        assert!(executor.llm_extension().builtin_tools().is_empty());
        assert!(executor.set_cancellable_by_llm("lookup", true));
        let extension = executor.llm_extension();
        assert_eq!(
            extension.builtin_tools()[0]["function"]["name"],
            "cancel_lookup"
        );
        assert!(extension
            .system_instruction()
            .unwrap()
            .contains("ASYNC TOOL CANCELLATION"));
        let (down, _) = mpsc::unbounded_channel();
        let (up, mut received) = mpsc::unbounded_channel();
        let ctx = ProcessorContext::new(down, up, CancellationToken::new(), 1);
        let call = |name: &str, id: &str, args: Value| FunctionCallFromLLM {
            function_name: name.into(),
            tool_call_id: id.into(),
            arguments: args,
            context: Value::Null,
        };
        executor.start_call(call("lookup", "one", json!({"x":1})), None, &ctx);
        executor.start_call(call("lookup", "two", json!({"x":2})), None, &ctx);
        executor.start_call(call("cancel_lookup", "cancel1", json!({})), None, &ctx);
        executor.start_call(
            call("cancel_lookup", "cancel2", json!({"tool_call_id":"two"})),
            None,
            &ctx,
        );
        let mut results = vec![];
        let mut cancelled = vec![];
        while let Ok(frame) = received.try_recv() {
            match frame {
                FrameEnum::FunctionCallResult(r) => results.push(r.result),
                FrameEnum::FunctionCallCancel(c) => cancelled.push(c.tool_call_id),
                _ => {}
            }
        }
        assert_eq!(results[0]["cancelled"], Value::Null);
        assert_eq!(results[0]["running"].as_array().unwrap().len(), 2);
        assert_eq!(
            results[1],
            json!({"cancelled":"two", "function_name":"lookup"})
        );
        assert_eq!(cancelled, ["two"]);
        executor.cleanup().await;
    }

    #[tokio::test]
    async fn interrupting_a_running_tool_returns_its_cancellation_upstream() {
        let mut executor = ToolExecutor::new();
        let running = Arc::new(Notify::new());
        let tool_started = running.clone();
        executor.register_function(
            "wait",
            move |_| {
                let tool_started = tool_started.clone();
                async move {
                    tool_started.notify_one();
                    std::future::pending().await
                }
            },
            ToolOptions::default(),
        );
        let mut pipeline = ChannelPipeline::new(vec![Box::new(executor)]);
        let mut upstream = pipeline.take_upstream().unwrap();
        pipeline
            .send(
                FunctionCallsStartedFrame::new(vec![FunctionCallFromLLM {
                    function_name: "wait".into(),
                    tool_call_id: "test-call".into(),
                    arguments: Value::Null,
                    context: Value::Null,
                }])
                .into(),
            )
            .await;

        tokio::time::timeout(Duration::from_secs(1), async {
            running.notified().await;
            pipeline.send(InterruptionFrame::new().into()).await;
            let frame = upstream.recv().await.unwrap().frame;
            assert!(matches!(frame, FrameEnum::FunctionCallCancel(cancel) if cancel.tool_call_id == "test-call"));
        }).await.unwrap();
        pipeline.shutdown().await;
    }
}
