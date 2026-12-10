// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use std::{
    collections::HashMap,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
};

use super::{LiveKitVideoInputMode, LiveKitVideoSource, TrackKey};
use crate::session::livekit::LiveKitError;

#[derive(Debug, Default)]
struct Control {
    bound: bool,
    modes: HashMap<TrackKey, LiveKitVideoInputMode>,
}

/// Change the capture mode for one remote participant's camera or screen.
/// Install a clone in `LiveKitOptions::video_capture` and retain this handle for
/// the application. Each handle controls one live session at a time.
#[derive(Clone, Debug, Default)]
pub struct LiveKitVideoCapture {
    control: Arc<Mutex<Control>>,
}

impl LiveKitVideoCapture {
    pub fn new() -> Self {
        Self::default()
    }

    pub(super) fn bind(&self) -> Result<Overrides, LiveKitError> {
        let mut control = self.control.lock().unwrap();
        if control.bound {
            return Err(LiveKitError::CaptureInUse);
        }
        control.bound = true;
        Ok(Arc::new(Binding(self.control.clone())))
    }

    /// Override the session's default for this source, including before it is published.
    /// Changing modes preserves queued snapshots. Overrides last until the participant leaves.
    pub fn capture_participant_video(
        &self,
        participant: &str,
        source: LiveKitVideoSource,
        mode: LiveKitVideoInputMode,
    ) -> Result<(), LiveKitError> {
        let mut control = self.control.lock().unwrap();
        if !control.bound {
            return Err(LiveKitError::NoVideoSession);
        }
        control.modes.insert((participant.to_owned(), source), mode);
        Ok(())
    }
}

/// One session's claim on a capture handle. The claim and its overrides end
/// when the session's video input and image request processor are dropped.
pub(super) struct Binding(Arc<Mutex<Control>>);

pub(super) type Overrides = Arc<Binding>;

impl Binding {
    fn control(&self) -> MutexGuard<'_, Control> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(super) fn mode(&self, key: &TrackKey) -> Option<LiveKitVideoInputMode> {
        self.control().modes.get(key).copied()
    }

    pub(super) fn forget(&self, key: &TrackKey) {
        self.control().modes.remove(key);
    }
}

impl Drop for Binding {
    fn drop(&mut self) {
        let mut control = self.control();
        control.bound = false;
        control.modes.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        num::NonZeroU32,
        time::{Duration, Instant},
    };

    fn sampled(fps: u32) -> LiveKitVideoInputMode {
        LiveKitVideoInputMode::Sampled(NonZeroU32::new(fps).unwrap())
    }

    #[test]
    fn capture_is_session_scoped_and_overrides_survive_publication_changes() {
        let control = LiveKitVideoCapture::new();
        let mode = sampled(3);
        let source = LiveKitVideoSource::Screen;
        assert!(matches!(
            control.capture_participant_video("alice", source, mode),
            Err(LiveKitError::NoVideoSession)
        ));
        let mut input = super::super::VideoInput::new(
            LiveKitVideoInputMode::Disabled,
            LiveKitVideoInputMode::OnRequest,
        );
        input.enable_control(&control).unwrap();
        assert!(matches!(control.bind(), Err(LiveKitError::CaptureInUse)));
        control
            .capture_participant_video("alice", source, mode)
            .unwrap();
        let key = ("alice".to_owned(), source);
        let sid = ::livekit::prelude::TrackSid::try_from("TR_old".to_owned()).unwrap();
        let now = Instant::now();
        assert!(input
            .schedules
            .entry(key.clone())
            .or_default()
            .due(mode.into(), false, now));
        input.remove_track("alice".into(), source, &sid);
        assert!(!input.schedules.get_mut(&key).unwrap().due(
            mode.into(),
            false,
            now + Duration::from_millis(10)
        ));
        assert_eq!(input.modes.for_track(&key), mode);
        assert_eq!(
            input.modes.for_track(&("bob".into(), source)),
            LiveKitVideoInputMode::OnRequest
        );
        input.remove_participant("alice".into());
        assert!(!input.schedules.contains_key(&key));
        assert_eq!(
            input.modes.for_track(&key),
            LiveKitVideoInputMode::OnRequest
        );
        drop(input);
        assert!(control.bind().is_ok());
    }

    #[test]
    fn a_later_session_starts_without_the_previous_sessions_overrides() {
        let control = LiveKitVideoCapture::new();
        let key = ("alice".to_owned(), LiveKitVideoSource::Camera);
        let first = control.bind().unwrap();
        control
            .capture_participant_video(&key.0, key.1, sampled(2))
            .unwrap();
        assert_eq!(first.mode(&key), Some(sampled(2)));
        // The image request processor shares the session's claim.
        let shared = first.clone();
        drop(first);
        assert!(matches!(control.bind(), Err(LiveKitError::CaptureInUse)));
        drop(shared);
        let second = control.bind().unwrap();
        assert_eq!(second.mode(&key), None);
    }
}
