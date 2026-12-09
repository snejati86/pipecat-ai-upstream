// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! Turn management for user/bot speaking turns.
//!
//! Place an optional [`backchannel::UserBackchannelGate`] after STT and before
//! [`controller::UserTurnController`]. Raw VAD notifications and final text
//! then reach one turn decision before interruption or context insertion.
//! [`idle::UserIdleProcessor`] observes the accepted turns, bot speech and
//! background-work IDs. Add [`prompts::TurnPromptProcessor`] before the user
//! context aggregator to request a reassurance or a continuation prompt.
//! The LLM's [`prompts::WaitReassuranceExtension`] filters silent replies.
//!
//! For bot acknowledgments, send a [`crate::frames::BotBackchannelFrame`] to a
//! [`backchannel::BotBackchannelTts`] with its own voice service. It marks the
//! produced text and audio for the native interruption queues. Whether queued
//! audio already delivered to a client can survive a remote playback clear
//! depends on that transport.

pub mod backchannel;
pub(crate) mod eager;
pub use eager::{EagerMatchPolicy, EagerTurnConfig};
pub mod completion_extension;
pub mod controller;
pub mod idle;
pub mod prompts;
pub mod user_mute;
pub mod user_start;

#[cfg(test)]
mod tests;
