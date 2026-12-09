// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! The UDP-only SIP stack forwards upstream tracing events. The TLS feature
//! selects redacted diagnostics, which emit only static call-site metadata.

#![no_std]

#[cfg(not(feature = "redacted"))]
pub use tracing_backend::{debug, info, trace, warn};

#[cfg(feature = "redacted")]
#[doc(hidden)]
#[track_caller]
pub fn trace_site() {
    let site = core::panic::Location::caller();
    tracing_backend::trace!(target: "rsipstack", file = site.file(), line = site.line(), "SIP stack event");
}

#[cfg(feature = "redacted")]
#[macro_export]
macro_rules! trace {
    ($($discarded:tt)*) => {
        $crate::trace_site()
    };
}

#[cfg(feature = "redacted")]
#[doc(hidden)]
#[track_caller]
pub fn debug_site() {
    let site = core::panic::Location::caller();
    tracing_backend::debug!(target: "rsipstack", file = site.file(), line = site.line(), "SIP stack event");
}

#[cfg(feature = "redacted")]
#[macro_export]
macro_rules! debug {
    ($($discarded:tt)*) => {
        $crate::debug_site()
    };
}

#[cfg(feature = "redacted")]
#[doc(hidden)]
#[track_caller]
pub fn info_site() {
    let site = core::panic::Location::caller();
    tracing_backend::info!(target: "rsipstack", file = site.file(), line = site.line(), "SIP stack event");
}

#[cfg(feature = "redacted")]
#[macro_export]
macro_rules! info {
    ($($discarded:tt)*) => {
        $crate::info_site()
    };
}

#[cfg(feature = "redacted")]
#[doc(hidden)]
#[track_caller]
pub fn warn_site() {
    let site = core::panic::Location::caller();
    tracing_backend::warn!(target: "rsipstack", file = site.file(), line = site.line(), "SIP stack event");
}

#[cfg(feature = "redacted")]
#[macro_export]
macro_rules! warn {
    ($($discarded:tt)*) => {
        $crate::warn_site()
    };
}
