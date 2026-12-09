// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! Context protocol used by Pipecat's asynchronous tool callbacks.

use std::collections::HashMap;

use serde_json::{json, Value};

use crate::frames::{FunctionCallFromLLM, FunctionCallResultFrame};

use super::llm_protocol::LlmProtocol;

struct PendingCall {
    group: Option<String>,
    asynchronous: bool,
}

#[derive(Default)]
pub(crate) struct ToolContext {
    pending: HashMap<String, PendingCall>,
}

impl ToolContext {
    /// Insert every call and its placeholder together so a new user turn can
    /// never produce an incomplete tool-call list in a request.
    pub fn announce(
        &mut self,
        messages: &mut Vec<Value>,
        calls: &[FunctionCallFromLLM],
        group: Option<String>,
    ) {
        let mut tools = Vec::new();
        let mut placeholders = Vec::new();
        for call in calls {
            let id = &call.tool_call_id;
            self.pending.insert(
                id.clone(),
                PendingCall {
                    group: group.clone(),
                    asynchronous: false,
                },
            );
            tools.push(json!({"id":id,"type":"function","function":{"name":call.function_name,"arguments":call.arguments.to_string()}}));
            placeholders.push(json!({"role":"tool","tool_call_id":id,"content":"IN_PROGRESS"}));
        }
        messages.push(json!({"role":"assistant", "tool_calls":tools}));
        messages.extend(placeholders);
    }

    pub fn mark_async(&mut self, messages: &mut [Value], id: &str) {
        if let Some(call) = self.pending.get_mut(id) {
            call.asynchronous = true;
            if let Some(index) = placeholder(messages, id) {
                messages[index]["content"] = Value::String(payload(id, "running", STARTED, None));
            }
        }
    }

    pub fn cancel(&mut self, messages: &mut Vec<Value>, id: &str, run_llm: bool) -> bool {
        let Some(call) = self.pending.remove(id) else {
            return false;
        };
        if call.asynchronous {
            messages.push(json!({"role":"developer", "content":payload(id, "finished", CANCELLED, Some(CANCELLED_RESULT.to_owned()))}));
        } else if let Some(index) = placeholder(messages, id) {
            messages[index]["content"] = Value::String("CANCELLED".to_owned());
        }
        self.should_run(call.group, run_llm)
    }

    pub fn result(
        &mut self,
        protocol: &impl LlmProtocol,
        messages: &mut Vec<Value>,
        result: FunctionCallResultFrame,
    ) -> bool {
        let id = &result.tool_call_id;
        let is_final = result.properties.as_ref().is_none_or(|p| p.is_final);
        let explicit_run = result
            .properties
            .as_ref()
            .and_then(|p| p.run_llm)
            .or(result.run_llm);
        let run_llm = !result.result.is_null() && explicit_run.unwrap_or(true);
        let content = if result.result.is_null() {
            "COMPLETED".to_owned()
        } else {
            result.result.to_string()
        };
        let index = placeholder(messages, id);

        let Some(call) = self.pending.get(id) else {
            // Results can also arrive from a caller supplying its own tool invocation.
            if index.is_some() || !is_final {
                return false;
            }
            messages.push(protocol.format_tool_call_message(
                id,
                &result.function_name,
                &result.arguments.to_string(),
            ));
            messages.push(protocol.format_tool_result_message(id, &content));
            return run_llm;
        };

        if !is_final {
            if !call.asynchronous || result.result.is_null() {
                return false;
            }
            messages.push(json!({"role":"developer","content":payload(id, "running", INTERMEDIATE, Some(content))}));
            if let Some(run) = explicit_run {
                return run;
            }
            return call.group.as_ref().is_none_or(|group| {
                !self
                    .pending
                    .iter()
                    .any(|(other, c)| other != id && c.group.as_ref() == Some(group))
            });
        }
        let call = self.pending.remove(id).expect("found above");
        let deferred = call.asynchronous
            && index.is_none_or(|index| {
                messages[index + 1..]
                    .iter()
                    .any(|m| advanced_conversation(m, id))
            });
        if deferred {
            messages.push(
                json!({"role":"developer","content":payload(id, "finished", FINAL, Some(content))}),
            );
        } else if let Some(index) = index {
            messages[index]["content"] = Value::String(content);
        } else {
            // A context replacement may have removed a synchronous call's placeholder.
            messages.push(protocol.format_tool_call_message(
                id,
                &result.function_name,
                &result.arguments.to_string(),
            ));
            messages.push(protocol.format_tool_result_message(id, &content));
        }
        let grouped_run = self.should_run(call.group, run_llm);
        grouped_run || (explicit_run == Some(true) && !result.result.is_null())
    }

    fn should_run(&self, group: Option<String>, requested: bool) -> bool {
        requested
            && group.is_none_or(|group| {
                !self
                    .pending
                    .values()
                    .any(|call| call.group.as_ref() == Some(&group))
            })
    }
}

fn placeholder(messages: &[Value], id: &str) -> Option<usize> {
    messages
        .iter()
        .rposition(|m| m["role"] == "tool" && m["tool_call_id"] == id)
}

fn advanced_conversation(message: &Value, id: &str) -> bool {
    match message["role"].as_str() {
        Some("tool" | "assistant") => false,
        Some("developer") => {
            let payload = message["content"]
                .as_str()
                .and_then(|s| serde_json::from_str::<Value>(s).ok());
            !payload.is_some_and(|p| {
                p["type"] == "async_tool"
                    && p["tool_call_id"].as_str().is_some_and(|other| other != id)
            })
        }
        _ => true,
    }
}

fn payload(id: &str, status: &str, description: &str, result: Option<String>) -> String {
    let mut value =
        json!({"type":"async_tool","tool_call_id":id,"status":status,"description":description});
    if let Some(result) = result {
        value["result"] = Value::String(result);
    }
    value.to_string()
}
const STARTED: &str = r#"This tool is still running. You will be given its result later. Do not call it again and do not invent a result in the meantime."#;
const INTERMEDIATE: &str = r#"This is a partial result and the task is still running. More may follow. Do not call this tool again and do not treat this as the final answer."#;
const CANCELLED_RESULT: &str =
    r#"CANCELLED: this tool call was cancelled before it returned a result"#;
const CANCELLED: &str = r#"The asynchronous task associated with this tool_call_id was cancelled before it produced a result, either because it ran past its deadline or because cancellation was requested. No further results will arrive for this tool_call_id. If the user is still waiting on it, tell them it did not complete rather than leaving it unanswered."#;
pub(crate) const ASYNC_INSTRUCTIONS: &str = r#"ASYNC TOOLS:
Some of your tools keep running after you have replied. Their results arrive later as messages in the conversation, on whatever turn happens to be in progress by then.

A result that has arrived is owed to the user, whatever the conversation has moved on to. If the user has said something you have not answered yet, answer that first, then add the result at the end of that same reply — never before your answer. If you have already answered everything the user said, deliver just the result — do not repeat or rephrase your earlier reply. State a short result outright; for a long one, say what came back and offer the details. Say it once, and do not repeat it in later replies."#;
const FINAL: &str = r#"This is the final result for the asynchronous task associated with this tool_call_id. The task has completed. No further results will arrive for this tool_call_id. You must convey this result to the user, even if the conversation has moved on. Never leave it unsaid. If the user has said something you have not answered yet, first finish responding to that, then deliver the result at the end of your response; if you have already answered, deliver just the result and do not repeat your earlier reply. How you deliver it depends on its size: if the result is short, simply state it; if it is long or complex, name what has come back and offer the details. Convey it once; do not repeat it in later responses."#;
