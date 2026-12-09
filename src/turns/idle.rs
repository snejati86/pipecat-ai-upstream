// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! One-shot silence events for prompting an idle user or reassuring a user
//! waiting for background work. Put this processor where it sees the actual
//! bot speaking notifications, user turn boundaries, and tool lifecycle.

use std::collections::HashSet;
use std::time::Duration;

use async_trait::async_trait;
use tokio::task::JoinHandle;

use crate::frames::{ExtensionFrame, FrameEnum, UserTurnIdleFrame, UserWaitingFrame};
use crate::processors::{FrameDirection, Processor, ProcessorContext};
use crate::utils::base_object::obj_id;

/// Downstream notification emitted once per uninterrupted timer window.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UserSilence {
    Idle,
    Waiting,
}

/// Rearm silence detection for a turn that ended without a bot reply.
pub struct WaitForUser;

impl From<WaitForUser> for FrameEnum {
    fn from(request: WaitForUser) -> Self {
        ExtensionFrame::new(Box::new(request), "WaitForUser").into()
    }
}

impl UserSilence {
    pub fn from_frame(frame: &FrameEnum) -> Option<Self> {
        match frame {
            FrameEnum::UserTurnIdle(_) => Some(Self::Idle),
            FrameEnum::UserWaiting(_) => Some(Self::Waiting),
            _ => None,
        }
    }
}

pub struct UserIdleProcessor {
    id: u64,
    name: &'static str,
    idle: Duration,
    waiting: Duration,
    user_speaking: bool,
    bot_speaking: bool,
    quiet_since: Option<tokio::time::Instant>,
    waiting_for_user: bool,
    tools: HashSet<String>,
    background: HashSet<String>,
    timer: Option<JoinHandle<()>>,
}

crate::impl_processor!(UserIdleProcessor);

impl UserIdleProcessor {
    /// Zero disables the corresponding timer. A UserIdleTimeoutUpdateFrame or
    /// UserWaitingTimeoutUpdateFrame changes the timeout during the session.
    pub fn new(idle: Duration, waiting: Duration) -> Self {
        Self {
            id: obj_id(),
            name: "UserIdleProcessor",
            idle,
            waiting,
            user_speaking: false,
            bot_speaking: false,
            quiet_since: None,
            waiting_for_user: false,
            tools: HashSet::new(),
            background: HashSet::new(),
            timer: None,
        }
    }

    async fn cancel(&mut self) {
        if let Some(timer) = self.timer.take() {
            timer.abort();
            let _ = timer.await;
        }
    }

    async fn arm(&mut self, ctx: &ProcessorContext) {
        self.cancel().await;
        if self.bot_speaking || self.user_speaking {
            return;
        }
        let (event, timeout) = if !self.background.is_empty() {
            (UserSilence::Waiting, self.waiting)
        } else if self.waiting_for_user && self.tools.is_empty() {
            (UserSilence::Idle, self.idle)
        } else {
            return;
        };
        if !timeout.is_zero() {
            let downstream = ctx.downstream_sender();
            let upstream = ctx.upstream_sender();
            let since = *self
                .quiet_since
                .get_or_insert_with(tokio::time::Instant::now);
            self.timer = Some(tokio::spawn(async move {
                tokio::time::sleep(timeout).await;
                let quiet_secs = since.elapsed().as_secs_f64();
                let frame = || match event {
                    UserSilence::Idle => UserTurnIdleFrame::new(quiet_secs).into(),
                    UserSilence::Waiting => UserWaitingFrame::new(quiet_secs).into(),
                };
                let _ = downstream.send(frame());
                let _ = upstream.send(frame());
            }));
        }
    }

    async fn settle_tool(&mut self, id: &str, ctx: &ProcessorContext) {
        if self.tools.remove(id) && self.tools.is_empty() && !self.background.is_empty() {
            self.arm(ctx).await;
        }
    }
}

#[async_trait]
impl Processor for UserIdleProcessor {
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
            FrameEnum::Start(_) | FrameEnum::End(_) | FrameEnum::Cancel(_) => {
                self.cancel().await;
                self.bot_speaking = false;
                self.user_speaking = false;
                self.quiet_since = None;
                self.waiting_for_user = false;
                self.tools.clear();
                self.background.clear();
            }
            FrameEnum::UserStartedSpeaking(_) | FrameEnum::BotStartedSpeaking(_) => {
                if matches!(frame, FrameEnum::UserStartedSpeaking(_)) {
                    self.user_speaking = true;
                } else {
                    self.bot_speaking = true;
                }
                self.waiting_for_user = false;
                self.quiet_since = None;
                self.cancel().await;
            }
            FrameEnum::UserStoppedSpeaking(_) => {
                self.user_speaking = false;
                if !self.bot_speaking {
                    self.quiet_since = Some(tokio::time::Instant::now());
                }
            }
            FrameEnum::BotStoppedSpeaking(_) => {
                self.bot_speaking = false;
                if !self.user_speaking {
                    self.quiet_since = Some(tokio::time::Instant::now());
                    self.waiting_for_user = self.tools.is_empty();
                    self.arm(ctx).await;
                }
            }
            FrameEnum::LLMMarkerResponse(f) if f.kind.as_deref() == Some("silent") => {
                if !self.bot_speaking && !self.user_speaking {
                    self.waiting_for_user = self.tools.is_empty();
                    self.arm(ctx).await;
                }
            }
            FrameEnum::Extension(ext) if ext.data.is::<WaitForUser>() => {
                if !self.bot_speaking && !self.user_speaking {
                    self.waiting_for_user = self.tools.is_empty();
                    self.arm(ctx).await;
                }
            }
            FrameEnum::FunctionCallsStarted(f) => {
                self.tools.extend(
                    f.function_calls
                        .iter()
                        .map(|call| call.tool_call_id.clone()),
                );
                self.waiting_for_user = false;
                self.cancel().await;
            }
            FrameEnum::FunctionCallResult(f)
                if f.properties.as_ref().is_none_or(|p| p.is_final) =>
            {
                self.settle_tool(&f.tool_call_id, ctx).await;
            }
            FrameEnum::FunctionCallCancel(f) => self.settle_tool(&f.tool_call_id, ctx).await,
            FrameEnum::BackgroundWorkStarted(f) => {
                let first = self.background.is_empty();
                self.background.insert(f.work_id.clone());
                if first {
                    self.arm(ctx).await;
                }
            }
            FrameEnum::BackgroundWorkFinished(f) => {
                if self.background.remove(&f.work_id)
                    && self.background.is_empty()
                    && !self.user_speaking
                    && !self.bot_speaking
                {
                    self.waiting_for_user = self.tools.is_empty();
                    self.arm(ctx).await;
                }
            }
            FrameEnum::UserIdleTimeoutUpdate(f) => {
                self.idle = f.timeout;
                if self.background.is_empty() {
                    self.arm(ctx).await;
                }
            }
            FrameEnum::UserWaitingTimeoutUpdate(f) => {
                self.waiting = f.timeout;
                if !self.background.is_empty() {
                    self.arm(ctx).await;
                }
            }
            _ => {}
        }
        ctx.send(frame, direction);
    }

    async fn cleanup(&mut self) {
        self.cancel().await;
    }
}
