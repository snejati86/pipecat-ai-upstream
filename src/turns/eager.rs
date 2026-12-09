// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use crate::frames::{FrameEnum, UserTurnResponseCancelFrame};
use crate::processors::ProcessorContext;
use fancy_regex::Regex;
use std::{
    sync::{
        atomic::{AtomicU8, Ordering},
        Arc, LazyLock,
    },
    time::Duration,
};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use unicode_normalization::UnicodeNormalization;

/// How a committed transcript is compared with a provisional one.
#[derive(Clone, Copy, Debug, Default)]
pub enum EagerMatchPolicy {
    Exact,
    #[default]
    Normalized,
}

impl EagerMatchPolicy {
    pub(crate) fn matches(self, eager: &str, committed: &str) -> bool {
        match self {
            Self::Exact => eager == committed,
            Self::Normalized => normalize(eager) == normalize(committed),
        }
    }
}

fn normalize(text: &str) -> String {
    static SEPARATOR: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"[^\p{L}\p{N}_]+").unwrap());
    let mut folded = String::new();
    for c in text.nfkc() {
        match c {
            '\'' | '’' | 'ʼ' => {}
            'ı' => folded.push(c),
            'ẞ' => folded.push_str("ss"),
            c => {
                for upper in c.to_uppercase() {
                    folded.extend(upper.to_lowercase());
                }
            }
        }
    }
    SEPARATOR.replace_all(&folded, " ").trim().to_owned()
}

/// Start a provisional streaming request while a user turn remains open.
/// Buffered provider bytes and unresolved prediction time are bounded separately.
#[derive(Clone, Copy, Debug)]
pub struct EagerTurnConfig {
    pub match_policy: EagerMatchPolicy,
    pub timeout: Duration,
    pub max_buffer_bytes: usize,
}

impl Default for EagerTurnConfig {
    fn default() -> Self {
        Self {
            match_policy: EagerMatchPolicy::Normalized,
            timeout: Duration::from_secs(5),
            max_buffer_bytes: 256 * 1024,
        }
    }
}

const OPEN: u8 = 0;
const WITHDRAWN: u8 = 1;
const CONFIRMED: u8 = 2;
pub(crate) const META: &str = "pipecat.eager_turn_id";

// Native STT connections can identify predictions withdrawn before their
// data frames reached a busy user aggregator. Public cancellation remains
// usable without connection metadata after a prediction has been observed.
const STT_STREAM: &str = "pipecat.eager_stt_stream";
pub(crate) fn tag_stt_stream(fields: &mut crate::frames::FrameFields, stream: u64) {
    fields
        .metadata
        .get_or_insert_with(Default::default)
        .insert(STT_STREAM.into(), stream.into());
}
pub(crate) fn stt_stream(fields: &crate::frames::FrameFields) -> Option<u64> {
    fields.metadata.as_ref()?.get(STT_STREAM)?.as_u64()
}

#[derive(Clone, Debug)]
pub(crate) struct Prediction {
    pub id: u64,
    pub text: Arc<str>,
    pub config: EagerTurnConfig,
    pub deadline: Instant,
    state: Arc<AtomicU8>,
    changed: CancellationToken,
}
impl Prediction {
    pub fn new(id: u64, text: String, config: EagerTurnConfig) -> Self {
        Self {
            id,
            text: text.into(),
            config,
            deadline: tokio::time::sleep(config.timeout).deadline(),
            state: Arc::default(),
            changed: CancellationToken::new(),
        }
    }
    pub fn confirmed(&self) -> bool {
        self.state.load(Ordering::Acquire) == CONFIRMED
    }
    pub fn open(&self) -> bool {
        self.state.load(Ordering::Acquire) == OPEN
    }
    pub async fn resolved(&self) {
        self.changed.cancelled().await
    }
    pub fn confirm(&self) -> bool {
        let ok = self
            .state
            .compare_exchange(OPEN, CONFIRMED, Ordering::AcqRel, Ordering::Acquire)
            .is_ok();
        if ok {
            self.changed.cancel();
        }
        ok
    }
    pub fn withdraw(&self) -> bool {
        let ok = self
            .state
            .compare_exchange(OPEN, WITHDRAWN, Ordering::AcqRel, Ordering::Acquire)
            .is_ok();
        if ok {
            self.changed.cancel();
        }
        ok
    }
    pub fn cancel_and_notify(&self, ctx: &ProcessorContext) {
        if self.withdraw() {
            ctx.send_downstream(UserTurnResponseCancelFrame::for_prediction(self.id).into());
            ctx.send_upstream(UserTurnResponseCancelFrame::for_prediction(self.id).into());
        }
    }
    pub fn from_frame(frame: &FrameEnum) -> Option<&Self> {
        match frame {
            FrameEnum::Extension(f) => f.data.downcast_ref::<Self>(),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn match_policies_agree_with_official_pipecat_118() {
        let cases: Vec<(String, String, bool, bool)> = serde_json::from_str(include_str!(
            "../../tests/fixtures/pipecat_118_eager_match.json"
        ))
        .unwrap();
        for (eager, committed, exact, normalized) in cases {
            assert_eq!(EagerMatchPolicy::Exact.matches(&eager, &committed), exact);
            assert_eq!(
                EagerMatchPolicy::Normalized.matches(&eager, &committed),
                normalized
            );
        }
    }
}
