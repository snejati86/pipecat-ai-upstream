// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

#![cfg(feature = "redacted")]

#[test]
fn diagnostic_tokens_are_never_evaluated() {
    // These tokens would panic or fail to type-check if a future facade passed
    // them to Display, Debug, the tracing backend, or the tracing/log bridge.
    pipecat_sip_diagnostics::trace!(body = %unavailable(), "parse {}", unbound);
    pipecat_sip_diagnostics::debug!(packet = ?unavailable(), "transmit");
    pipecat_sip_diagnostics::info!(payload = ?panic!("evaluated"));
    pipecat_sip_diagnostics::warn!(error = %unavailable(), "decoder failed");
}
