// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! Read the upstream turn-completion markers in a streaming LLM reply.
//! Register this extension on a service with `add_extension`. Verdicts go
//! upstream; the spoken content of a complete response goes downstream.

use async_trait::async_trait;

use crate::frames::{FrameEnum, LLMTextFrame, UserTurnCompletionFrame, UserTurnCompletionKind};
use crate::frames::{LLMMarkerFrame, LLMMarkerResponseFrame};
use crate::processors::{FrameDirection, ProcessorContext};
use crate::services::shared::llm_extension::LlmExtension;

#[derive(Default)]
pub struct TurnCompletionExtension {
    context_id: Option<u64>,
    reported: bool,
    raw: String,
    kind: Option<UserTurnCompletionKind>,
    buffered: Option<LLMTextFrame>,
}

impl TurnCompletionExtension {
    fn report(
        &mut self,
        kind: Option<UserTurnCompletionKind>,
        marker: Option<char>,
        ctx: &ProcessorContext,
    ) {
        if !self.reported {
            ctx.send_upstream(
                UserTurnCompletionFrame::new(kind, marker.map(|c| c.to_string()), self.context_id)
                    .into(),
            );
            self.reported = true;
        }
    }

    fn remaining(&mut self, frame: FrameEnum) -> Vec<FrameEnum> {
        let mut output = Vec::new();
        if let Some(text) = self.buffered.take() {
            output.push(text.into());
        }
        self.kind = None;
        output.push(frame);
        output
    }

    fn text(&mut self, mut text: LLMTextFrame, ctx: &ProcessorContext) -> Vec<FrameEnum> {
        self.raw.push_str(&text.text);
        match self.kind {
            Some(UserTurnCompletionKind::Complete) => return vec![text.into()],
            Some(_) => return vec![],
            None => {}
        }
        // Each marker is a single Unicode scalar, so it lies within one
        // decoded chunk even if the transport split its UTF-8 bytes.
        let mark = [
            ('◐', UserTurnCompletionKind::Short),
            ('○', UserTurnCompletionKind::Long),
            ('●', UserTurnCompletionKind::Complete),
        ]
        .into_iter()
        .find_map(|(marker, kind)| {
            text.text
                .find(marker)
                .map(|position| (marker, kind, position))
        });
        let Some((marker, kind, position)) = mark else {
            if let Some(buffer) = &mut self.buffered {
                buffer.text.push_str(&text.text);
            } else {
                self.buffered = Some(text);
            }
            return vec![];
        };
        self.buffered = None;
        self.kind = Some(kind);
        self.report(Some(kind), Some(marker), ctx);
        let marker_frame: FrameEnum =
            LLMMarkerFrame::new(marker.to_string(), kind != UserTurnCompletionKind::Complete)
                .into();
        if kind == UserTurnCompletionKind::Complete {
            let after = &text.text[position + marker.len_utf8()..];
            text.text = after.strip_prefix(' ').unwrap_or(after).to_owned();
            if !text.text.is_empty() {
                return vec![marker_frame, text.into()];
            }
        }
        vec![marker_frame]
    }
}

#[async_trait]
impl LlmExtension for TurnCompletionExtension {
    fn system_instruction(&self) -> Option<&str> {
        Some("Start every reply with ● when the user has finished, followed by your answer. If the user has paused mid-thought, respond only ◐. If the user needs more time, respond only ○.")
    }

    async fn process_frame(&mut self, frame: &FrameEnum, _direction: FrameDirection) {
        match frame {
            FrameEnum::LLMMessagesAppend(f) => self.context_id = Some(f.fields.id),
            FrameEnum::LLMMessagesUpdate(f) => self.context_id = Some(f.fields.id),
            _ => {}
        }
    }

    async fn filter_push_frame(
        &mut self,
        frame: FrameEnum,
        direction: FrameDirection,
        ctx: &ProcessorContext,
    ) -> Vec<FrameEnum> {
        if direction != FrameDirection::Downstream {
            return vec![frame];
        }
        match frame {
            FrameEnum::LLMFullResponseStart(_) => {
                self.raw.clear();
                self.reported = false;
                self.kind = None;
                self.buffered = None;
            }
            FrameEnum::LLMText(text) => return self.text(text, ctx),
            FrameEnum::FunctionCallsStarted(_) => {
                self.report(Some(UserTurnCompletionKind::Complete), None, ctx)
            }
            FrameEnum::LLMFullResponseEnd(_) => {
                self.report(None, None, ctx);
                let mark = self.kind.map(|k| match k {
                    UserTurnCompletionKind::Complete => ("●", "complete"),
                    UserTurnCompletionKind::Short => ("◐", "short"),
                    UserTurnCompletionKind::Long => ("○", "long"),
                });
                let mut output = vec![];
                if !self.raw.is_empty() {
                    output.push(
                        LLMMarkerResponseFrame::new(
                            std::mem::take(&mut self.raw),
                            mark.map(|(m, _)| m.into()),
                            mark.map(|(_, k)| k.into()),
                            ["●", "◐", "○"].map(str::to_owned).into(),
                        )
                        .into(),
                    );
                }
                output.extend(self.remaining(frame));
                return output;
            }
            FrameEnum::Interruption(_) => return self.remaining(frame),
            _ => {}
        }
        vec![frame]
    }
}
