// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use std::{
    collections::HashMap,
    sync::{Arc, Mutex, Weak},
};

use super::{LiveKitVideoInputMode, LiveKitVideoSource, TrackKey};
use crate::session::livekit::LiveKitError;

type CaptureModes = HashMap<TrackKey, LiveKitVideoInputMode>;
pub(super) type Overrides = Arc<Mutex<CaptureModes>>;

/// Change the capture mode for one remote participant's camera or screen.
/// Install a clone in `LiveKitOptions::video_capture` and retain this handle for
/// the application. Each handle controls one live session at a time.
#[derive(Clone, Debug, Default)]
pub struct LiveKitVideoCapture {
    session: Arc<Mutex<Weak<Mutex<CaptureModes>>>>,
}

impl LiveKitVideoCapture {
    pub fn new() -> Self {
        Self::default()
    }

    pub(super) fn bind(&self) -> Result<Overrides, LiveKitError> {
        let mut session = self.session.lock().unwrap();
        if session.upgrade().is_some() {
            return Err("LiveKit video capture control already has an active session".into());
        }
        let overrides = Arc::new(Mutex::new(HashMap::new()));
        *session = Arc::downgrade(&overrides);
        Ok(overrides)
    }

    /// Override the session's default for this source, including before it is published.
    /// Changing modes preserves queued snapshots. Overrides last until the participant leaves.
    pub fn capture_participant_video(
        &self,
        participant: &str,
        source: LiveKitVideoSource,
        mode: LiveKitVideoInputMode,
    ) -> Result<(), LiveKitError> {
        let overrides = self
            .session
            .lock()
            .unwrap()
            .upgrade()
            .ok_or("no active LiveKit video session")?;
        overrides
            .lock()
            .unwrap()
            .insert((participant.to_owned(), source), mode);
        Ok(())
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
        assert!(control
            .capture_participant_video("alice", source, mode)
            .is_err());
        let mut input = super::super::VideoInput::new(
            LiveKitVideoInputMode::Disabled,
            LiveKitVideoInputMode::OnRequest,
        );
        input.enable_control(&control).unwrap();
        assert!(control.bind().is_err());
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
}
