// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

#![cfg(not(feature = "redacted"))]

use std::fmt;
use std::sync::{Arc, Mutex};
use tracing_backend::{
    field::{Field, Visit},
    span::{Attributes, Id, Record},
    Event, Metadata, Subscriber,
};

#[derive(Default)]
struct Fields(Vec<(String, String)>);

impl Visit for Fields {
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        self.0.push((field.name().to_owned(), format!("{value:?}")));
    }
}

struct Capture(Arc<Mutex<Fields>>);

impl Subscriber for Capture {
    fn enabled(&self, _: &Metadata<'_>) -> bool {
        true
    }

    fn event(&self, event: &Event<'_>) {
        event.record(&mut *self.0.lock().unwrap());
    }

    fn new_span(&self, _: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }

    fn record(&self, _: &Id, _: &Record<'_>) {}
    fn record_follows_from(&self, _: &Id, _: &Id) {}
    fn enter(&self, _: &Id) {}
    fn exit(&self, _: &Id) {}
}

#[test]
fn ordinary_diagnostics_preserve_formatted_locals_and_fields() {
    // This standalone test binary installs one process-wide subscriber. The
    // facade's tracing backend also supports builds without its std feature.
    let fields = Arc::new(Mutex::new(Fields::default()));
    tracing_backend::subscriber::set_global_default(Capture(fields.clone())).unwrap();
    let sequence = 41;
    let peer = "ordinary peer";
    pipecat_sip_diagnostics::warn!(sequence, peer = %peer, "dialog {sequence}");

    let fields = &fields.lock().unwrap().0;
    for (name, expected) in [
        ("message", "dialog 41"),
        ("sequence", "41"),
        ("peer", "ordinary peer"),
    ] {
        assert!(
            fields.contains(&(name.to_string(), expected.to_string())),
            "missing {name} in {fields:?}"
        );
    }
}
