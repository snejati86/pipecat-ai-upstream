// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use std::{
    num::NonZeroU32,
    time::{Duration, Instant},
};

/// A participant's video source, named as in
/// [`UserImageRequestFrame::video_source`](crate::frames::UserImageRequestFrame)
/// and an image frame's transport source.
#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
pub enum VideoSource {
    /// The participant's camera track.
    Camera,
    /// The participant's screen sharing track.
    Screen,
}

impl VideoSource {
    /// The Pipecat name of this source: `camera` or `screenVideo`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Camera => "camera",
            Self::Screen => "screenVideo",
        }
    }
}

/// A video source name other than `camera` and `screenVideo`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("unknown video source")]
pub struct UnknownVideoSource;

impl std::str::FromStr for VideoSource {
    type Err = UnknownVideoSource;

    fn from_str(name: &str) -> Result<Self, Self::Err> {
        match name {
            "camera" => Ok(Self::Camera),
            "screenVideo" => Ok(Self::Screen),
            _ => Err(UnknownVideoSource),
        }
    }
}

/// Select which decoded frames from one remote video source reach the pipeline.
/// A queued image request always receives the next deliverable frame.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum VideoInputMode {
    /// Forward every available frame.
    #[default]
    Continuous,
    /// Forward frames only in response to an image request.
    OnRequest,
    /// Forward up to the requested frames per second, allowing for arrival jitter.
    Sampled(NonZeroU32),
}

#[derive(Default)]
pub(super) struct FrameSchedule {
    next: Option<Instant>,
}

impl FrameSchedule {
    pub(super) fn due(&mut self, mode: VideoInputMode, requested: bool, now: Instant) -> bool {
        let rate = match mode {
            VideoInputMode::Continuous => return true,
            VideoInputMode::OnRequest => return requested,
            VideoInputMode::Sampled(rate) => rate,
        };
        let interval = Duration::from_nanos(1_000_000_000u64.div_ceil(u64::from(rate.get())));
        let tolerance = (interval / 2).min(Duration::from_millis(50));
        let next = self.next.unwrap_or(now);
        if !requested && next.saturating_duration_since(now) > tolerance {
            return false;
        }
        // Requests and long stalls re-anchor the schedule, without replaying overdue frames.
        let anchor = if requested || now.saturating_duration_since(next) > interval {
            now
        } else {
            next.max(now.checked_sub(tolerance).unwrap_or(now))
        };
        self.next = Some(anchor + interval);
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn official_schedules_cover_jitter_stalls_and_request_resets() {
        // Outputs from the Pipecat 1.18 _VideoInSampler with these millisecond timestamps.
        let start = Instant::now();
        for (rate, arrivals, requests, expected) in [
            (
                2,
                &[
                    0, 449, 450, 800, 949, 951, 1600, 1998, 2050, 2700, 3750, 3800, 4201,
                ][..],
                &[][..],
                &[0, 450, 951, 1600, 2050, 2700, 3750, 4201][..],
            ),
            (
                20,
                &[0, 24, 26, 74, 76, 130, 175, 301, 320, 327],
                &[],
                &[0, 26, 76, 130, 175, 301, 327],
            ),
            (
                2,
                &[0, 20, 40, 80, 100, 529, 531],
                &[20, 40],
                &[0, 20, 40, 529],
            ),
        ] {
            let mut schedule = FrameSchedule::default();
            let due: Vec<_> = arrivals
                .iter()
                .copied()
                .filter(|ms| {
                    schedule.due(
                        VideoInputMode::Sampled(NonZeroU32::new(rate).unwrap()),
                        requests.contains(ms),
                        start + Duration::from_millis(*ms),
                    )
                })
                .collect();
            assert_eq!(due, expected);
        }
    }
}
