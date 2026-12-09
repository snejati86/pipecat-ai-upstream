// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use pipecat::frames::{FilterEnableFrame, FilterUpdateSettingsFrame};
use pipecat::prelude::*;
use pipecat::processors::audio::filter::{
    AudioFilter, AudioFilterProcessor, FilterControl, FilterError,
};
use std::sync::Mutex;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

#[derive(Clone, Debug, PartialEq)]
enum Call {
    Start(u32),
    Stop,
    Audio,
    Enable(bool),
    Settings,
    Other,
}

struct Probe {
    calls: Arc<Mutex<Vec<Call>>>,
    fail_first_start: bool,
}

#[async_trait]
impl AudioFilter for Probe {
    async fn start(&mut self, sample_rate: u32) -> Result<(), FilterError> {
        self.calls.lock().unwrap().push(Call::Start(sample_rate));
        if std::mem::take(&mut self.fail_first_start) {
            Err("start failed".into())
        } else {
            Ok(())
        }
    }

    async fn stop(&mut self) -> Result<(), FilterError> {
        self.calls.lock().unwrap().push(Call::Stop);
        Ok(())
    }

    async fn filter(&mut self, audio: &AudioRawData) -> Result<Vec<u8>, FilterError> {
        self.calls.lock().unwrap().push(Call::Audio);
        match audio.audio.first() {
            Some(1) => Err("filter failed".into()),
            Some(2) => Ok(Vec::new()),
            _ => Ok(audio.audio.repeat(2)),
        }
    }

    async fn control(&mut self, control: FilterControl<'_>) -> Result<(), FilterError> {
        let event = match control {
            FilterControl::Enable(enable) => Call::Enable(enable),
            FilterControl::Settings(settings) => {
                assert_eq!(settings["level"], 2);
                Call::Settings
            }
            FilterControl::Other => Call::Other,
        };
        self.calls.lock().unwrap().push(event);
        Ok(())
    }
}

fn channels() -> (
    ProcessorContext,
    mpsc::UnboundedReceiver<FrameEnum>,
    mpsc::UnboundedReceiver<FrameEnum>,
) {
    let (down, downstream) = mpsc::unbounded_channel();
    let (up, upstream) = mpsc::unbounded_channel();
    (
        ProcessorContext::new(down, up, CancellationToken::new(), 0),
        downstream,
        upstream,
    )
}

#[tokio::test]
async fn input_filter_fails_open_and_can_restart() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let mut filter = AudioFilterProcessor::input(Probe {
        calls: calls.clone(),
        fail_first_start: true,
    });
    let (ctx, mut downstream, mut upstream) = channels();
    let start = || FrameEnum::from(StartFrame::new(12000, 22050, false, false));
    let input = |byte| FrameEnum::from(InputAudioRawFrame::new(vec![byte, 0], 12000, 1));
    let direction = FrameDirection::Downstream;
    filter.process(start(), direction, &ctx).await;
    assert!(matches!(downstream.try_recv(), Ok(FrameEnum::Start(_))));
    assert!(
        matches!(upstream.try_recv(), Ok(FrameEnum::Error(e)) if !e.fatal && e.error.contains("start failed"))
    );
    filter.process(input(0), direction, &ctx).await;
    assert!(
        matches!(downstream.try_recv(), Ok(FrameEnum::InputAudioRaw(f)) if f.audio.audio == [0,0])
    );
    filter.process(start(), direction, &ctx).await;
    assert!(matches!(downstream.try_recv(), Ok(FrameEnum::Start(_))));
    filter.process(input(1), direction, &ctx).await;
    assert!(
        matches!(upstream.try_recv(), Ok(FrameEnum::Error(e)) if !e.fatal && e.error.contains("filter failed"))
    );
    assert!(
        matches!(downstream.try_recv(), Ok(FrameEnum::InputAudioRaw(f)) if f.audio.audio == [1,0])
    );
    filter.process(input(0), direction, &ctx).await;
    assert!(
        matches!(downstream.try_recv(), Ok(FrameEnum::InputAudioRaw(f)) if f.audio.audio == [0,0])
    );
    assert!(upstream.try_recv().is_err());
    filter.process(start(), direction, &ctx).await;
    assert!(matches!(downstream.try_recv(), Ok(FrameEnum::Start(_))));
    filter.process(input(0), direction, &ctx).await;
    assert!(
        matches!(downstream.try_recv(), Ok(FrameEnum::InputAudioRaw(f)) if f.audio.num_frames == 2)
    );
    filter
        .process(EndFrame::new().into(), direction, &ctx)
        .await;
    filter.cleanup().await;
    assert_eq!(
        *calls.lock().unwrap(),
        [
            Call::Start(12000),
            Call::Stop,
            Call::Start(12000),
            Call::Audio,
            Call::Stop,
            Call::Start(12000),
            Call::Audio,
            Call::Stop,
        ]
    );
}

#[tokio::test]
async fn output_filter_preserves_metadata_and_drops_empty_audio() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let processor = AudioFilterProcessor::output(Probe {
        calls: calls.clone(),
        fail_first_start: false,
    });
    let mut pipeline = ChannelPipeline::new(vec![Box::new(processor)]);
    let mut output = pipeline.take_output().unwrap();
    pipeline
        .send(StartFrame::new(12000, 22050, false, false).into())
        .await;
    for control in [
        FrameEnum::from(FilterEnableFrame::new(false)),
        FrameEnum::from(OutputAudioRawFrame::new(vec![1, 0], 22050, 1)),
        FrameEnum::from(FilterEnableFrame::new(true)),
        FrameEnum::from(FilterUpdateSettingsFrame::new(serde_json::Map::from_iter(
            [("level".into(), 2.into())],
        ))),
    ] {
        pipeline.send(control).await;
    }
    pipeline
        .send(OutputAudioRawFrame::new(vec![2, 0], 22050, 1).into())
        .await;
    let mut stereo = OutputAudioRawFrame::new(vec![3, 0, 4, 0], 22050, 2);
    let id = stereo.id();
    stereo.fields.pts = Some(173);
    pipeline.send(stereo.into()).await;
    let heard = tokio::time::timeout(std::time::Duration::from_secs(2), async {
        let mut heard = Vec::new();
        while heard.len() < 2 {
            if let FrameEnum::OutputAudioRaw(frame) = output.recv().await.unwrap().frame {
                heard.push(frame);
            }
        }
        heard
    })
    .await
    .unwrap();
    assert_eq!(heard[0].audio.audio, [1, 0]);
    let heard = &heard[1];
    assert_eq!((heard.id(), heard.fields.pts), (id, Some(173)));
    assert_eq!(
        (
            heard.audio.sample_rate,
            heard.audio.num_channels,
            heard.audio.num_frames
        ),
        (22050, 2, 2)
    );
    assert_eq!(heard.audio.audio, [3, 0, 4, 0, 3, 0, 4, 0]);
    pipeline.shutdown().await;
    let events = calls.lock().unwrap();
    assert_eq!(
        events.iter().filter(|c| **c == Call::Start(22050)).count(),
        1
    );
    assert_eq!(events.iter().filter(|c| **c == Call::Stop).count(), 1);
    assert!(events
        .windows(3)
        .any(|w| w == [Call::Enable(false), Call::Enable(true), Call::Settings]));
}

#[tokio::test]
async fn named_tts_bypasses_the_default_output_filter() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let mut filter = AudioFilterProcessor::output(Probe {
        calls: calls.clone(),
        fail_first_start: false,
    });
    let (ctx, mut down, mut up) = channels();
    let mut named = TTSAudioRawFrame::new(vec![1, 0], 24000, 1);
    named.set_transport_destination(Some("headphones".into()));
    named.context_id = Some("turn-7".into());
    filter
        .process(named.into(), FrameDirection::Downstream, &ctx)
        .await;
    assert!(matches!(down.try_recv(), Ok(FrameEnum::TTSAudioRaw(f))
        if f.transport_destination() == Some("headphones") && f.context_id.as_deref()==Some("turn-7") && f.audio.audio == [1,0]));
    assert!(calls.lock().unwrap().is_empty());

    filter
        .process(
            TTSAudioRawFrame::new(vec![3, 0], 24000, 1).into(),
            FrameDirection::Downstream,
            &ctx,
        )
        .await;
    assert!(
        matches!(down.try_recv(),Ok(FrameEnum::TTSAudioRaw(f)) if f.audio.audio == [3,0,3,0] && f.audio.num_frames == 2)
    );
    assert!(up.try_recv().is_err());
    filter.cleanup().await;
    assert_eq!(
        *calls.lock().unwrap(),
        [Call::Start(24000), Call::Audio, Call::Stop]
    );
}
