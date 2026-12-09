// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! Schedule context-relative word cues on the clock of PCM accepted by a transport.

use std::collections::{BTreeMap, HashMap};
use std::time::Duration;

use tokio::time::Instant;

use crate::frames::{AggregatedTextProgressFrame, AudioRawData};

#[derive(Default)]
pub(super) struct PlaybackProgress {
    contexts: HashMap<String, Context>,
    deadlines: BTreeMap<Instant, Vec<AggregatedTextProgressFrame>>,
    audio_end: Option<Instant>,
}

#[derive(Default)]
struct Context {
    // A separate span is needed if the sender stalls or interleaves contexts.
    spans: Vec<Span>,
    pending: Vec<AggregatedTextProgressFrame>,
}

struct Span {
    offset: Duration,
    end_offset: Duration,
    start: Instant,
}

impl Context {
    fn deadline(&self, pts: u64) -> Option<Instant> {
        let offset = Duration::from_nanos(pts);
        let i = self.spans.partition_point(|s| s.end_offset <= offset);
        let span = self.spans.get(i)?;
        span.start.checked_add(offset.checked_sub(span.offset)?)
    }
}

pub(super) fn pcm_duration(pcm: &AudioRawData) -> Option<Duration> {
    let stride = usize::try_from(pcm.num_channels).ok()?.checked_mul(2)?;
    if stride == 0
        || pcm.sample_rate == 0
        || pcm.audio.is_empty()
        || !pcm.audio.len().is_multiple_of(stride)
    {
        return None;
    }
    let nanos = u128::try_from(pcm.audio.len() / stride).ok()? * 1_000_000_000
        / u128::from(pcm.sample_rate);
    Some(Duration::from_nanos(nanos.try_into().ok()?))
}

impl PlaybackProgress {
    pub(super) fn start(&mut self, id: &str) {
        // Reused IDs start a fresh media clock.
        self.deadlines.retain(|_, cues| {
            cues.retain(|cue| cue.context_id.as_deref() != Some(id));
            !cues.is_empty()
        });
        self.contexts.insert(id.into(), Context::default());
    }

    pub(super) fn stop(&mut self, id: &str) {
        // Drop cues for offsets the transport never received. Accepted PCM
        // already on the output timeline continues to play after synthesis stops.
        self.contexts.remove(id);
    }

    pub(super) fn interrupt(&mut self) {
        *self = Self::default();
    }

    pub(super) fn cue(&mut self, f: AggregatedTextProgressFrame) {
        let Some(ctx) = f
            .context_id
            .as_ref()
            .and_then(|id| self.contexts.get_mut(id))
        else {
            return;
        };
        if let Some(at) = f.fields.pts.and_then(|pts| ctx.deadline(pts)) {
            self.deadlines.entry(at).or_default().push(f);
        } else {
            ctx.pending.push(f);
        }
    }

    pub(super) fn written(&mut self, id: Option<&str>, len: Duration, now: Instant) {
        let start = self.audio_end.unwrap_or(now).max(now);
        self.audio_end = start.checked_add(len);
        let Some(ctx) = id.and_then(|id| self.contexts.get_mut(id)) else {
            return;
        };
        let offset = ctx.spans.last().map_or(Duration::ZERO, |s| s.end_offset);
        let Some(end_offset) = offset.checked_add(len) else {
            return;
        };
        match ctx.spans.last_mut() {
            Some(span) if span.start.checked_add(offset - span.offset) == Some(start) => {
                span.end_offset = end_offset
            }
            _ => ctx.spans.push(Span {
                offset,
                end_offset,
                start,
            }),
        }
        for cue in std::mem::take(&mut ctx.pending) {
            if let Some(at) = cue.fields.pts.and_then(|pts| ctx.deadline(pts)) {
                self.deadlines.entry(at).or_default().push(cue);
            } else {
                ctx.pending.push(cue);
            }
        }
    }

    pub(super) fn next(&self) -> Option<Instant> {
        self.deadlines.first_key_value().map(|(at, _)| *at)
    }

    pub(super) fn pop(&mut self) -> Vec<AggregatedTextProgressFrame> {
        self.deadlines
            .pop_first()
            .map(|(_, batch)| batch)
            .unwrap_or_default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::frames::AggregatedTextFrame;

    fn cue(id: &str, ms: u64) -> AggregatedTextProgressFrame {
        let segment = AggregatedTextFrame::new("a".into(), "sentence".into(), true);
        let mut cue = AggregatedTextProgressFrame::new(&segment, "a", "");
        cue.context_id = Some(id.into());
        cue.fields.pts = Some(ms * 1_000_000);
        cue
    }

    #[test]
    fn only_written_matching_audio_releases_a_context_relative_cue() {
        let start = Instant::now();
        let ms = Duration::from_millis;
        let mut clock = PlaybackProgress::default();
        clock.start("a");
        clock.start("b");
        clock.cue(cue("a", 0));
        clock.cue(cue("b", 10));
        clock.cue(cue("a", 120));
        // Unrelated output consumes transport time but confirms no TTS cue.
        clock.written(None, ms(30), start);
        assert_eq!(clock.next(), None);
        clock.written(Some("a"), ms(100), start);
        assert_eq!(clock.next(), Some(start + ms(30)));
        assert_eq!(clock.pop()[0].context_id.as_deref(), Some("a"));
        clock.written(Some("b"), ms(40), start);
        assert_eq!(clock.next(), Some(start + ms(140)));
        assert_eq!(clock.pop()[0].context_id.as_deref(), Some("b"));
        // This cue is still beyond the available audio in context a.
        assert_eq!(clock.next(), None);
        clock.written(Some("a"), ms(30), start + ms(250));
        assert_eq!(clock.next(), Some(start + ms(270)));
        clock.interrupt();
        assert_eq!(clock.next(), None);
        clock.cue(cue("b", 0));
        assert_eq!(clock.next(), None);
        clock.start("a");
        clock.cue(cue("a", 0));
        clock.stop("a");
        clock.written(Some("a"), ms(30), start);
        assert_eq!(clock.next(), None);
    }
}
