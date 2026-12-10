// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use ::livekit::{
    prelude::{LocalTrack, LocalVideoTrack, Room, TrackPublishOptions, TrackSource},
    webrtc::{
        native::yuv_helper,
        video_frame::{I420Buffer, VideoFrame, VideoRotation},
        video_source::{native::NativeVideoSource, RtcVideoSource, VideoResolution},
    },
};
use std::borrow::Cow;

use super::LiveKitError;
use crate::frames::ImageRawData;

/// Packed pixel order of the pipeline's output images.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LiveKitVideoFormat {
    Rgb,
    Rgba,
    Bgra,
    Argb,
}

impl LiveKitVideoFormat {
    fn name(self) -> &'static str {
        match self {
            Self::Rgb => "RGB",
            Self::Rgba => "RGBA",
            Self::Bgra => "BGRA",
            Self::Argb => "ARGB",
        }
    }
}

/// Publish one `pipecat-video` camera track from images with the configured size and pixel order.
/// Each side can contain up to 4096 pixels, with at most 4096 × 2160 pixels per frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LiveKitVideoOutput {
    pub width: u32,
    pub height: u32,
    pub format: LiveKitVideoFormat,
}

impl LiveKitVideoOutput {
    /// Configure a camera fed by packed RGB24 images.
    pub fn rgb(width: u32, height: u32) -> Self {
        Self {
            width,
            height,
            format: LiveKitVideoFormat::Rgb,
        }
    }

    pub(super) fn validate(&self) -> Result<(), LiveKitError> {
        // Bound both native pitch arithmetic and the largest image allocated for one frame.
        if self.width == 0
            || self.height == 0
            || self.width > 4096
            || self.height > 4096
            || u64::from(self.width) * u64::from(self.height) > 4096 * 2160
        {
            return Err(LiveKitError::UnsupportedVideoDimensions);
        }
        Ok(())
    }

    fn image(&self, image: &ImageRawData) -> Result<VideoFrame<I420Buffer>, ImageRejected> {
        if image.size != (self.width, self.height) {
            return Err(ImageRejected::Dimensions);
        }
        if image.format.as_deref() != Some(self.format.name()) {
            return Err(ImageRejected::Format);
        }
        let bytes_per_pixel = if self.format == LiveKitVideoFormat::Rgb {
            3
        } else {
            4
        };
        let pixels = self.width as usize * self.height as usize;
        if image.image.len() != pixels * bytes_per_pixel {
            return Err(ImageRejected::Length);
        }
        let packed = if self.format == LiveKitVideoFormat::Rgb {
            let mut rgba = Vec::with_capacity(pixels * 4);
            for &[red, green, blue] in image.image.as_chunks::<3>().0 {
                rgba.extend_from_slice(&[red, green, blue, 255]);
            }
            Cow::Owned(rgba)
        } else if self.format == LiveKitVideoFormat::Argb {
            let mut rgba = Vec::with_capacity(pixels * 4);
            for &[alpha, red, green, blue] in image.image.as_chunks::<4>().0 {
                rgba.extend_from_slice(&[red, green, blue, alpha]);
            }
            Cow::Owned(rgba)
        } else {
            Cow::Borrowed(image.image.as_slice())
        };
        let mut buffer = I420Buffer::new(self.width, self.height);
        let (sy, su, sv) = buffer.strides();
        let (y, u, v) = buffer.data_mut();
        // libyuv names these functions by register order; RGBA bytes correspond to ABGR.
        let convert = if self.format == LiveKitVideoFormat::Bgra {
            yuv_helper::argb_to_i420
        } else {
            yuv_helper::abgr_to_i420
        };
        convert(
            &packed,
            self.width * 4,
            y,
            sy,
            u,
            su,
            v,
            sv,
            self.width as i32,
            self.height as i32,
        );
        Ok(VideoFrame::new(VideoRotation::VideoRotation0, buffer))
    }
}

/// Why an output image cannot be published on the configured camera.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
enum ImageRejected {
    #[error("image dimensions differ from the published LiveKit camera")]
    Dimensions,
    #[error("image pixel format differs from the configured LiveKit camera")]
    Format,
    #[error("incomplete or oversized LiveKit output image")]
    Length,
}

pub(super) struct VideoOutput {
    config: LiveKitVideoOutput,
    source: NativeVideoSource,
}

impl VideoOutput {
    pub(super) async fn publish(
        room: &Room,
        config: LiveKitVideoOutput,
    ) -> Result<Self, LiveKitError> {
        let source = NativeVideoSource::new(
            VideoResolution {
                width: config.width,
                height: config.height,
            },
            false,
        );
        let track = LocalVideoTrack::create_video_track(
            "pipecat-video",
            RtcVideoSource::Native(source.clone()),
        );
        room.local_participant()
            .publish_track(
                LocalTrack::Video(track),
                TrackPublishOptions {
                    source: TrackSource::Camera,
                    ..Default::default()
                },
            )
            .await?;
        Ok(Self { config, source })
    }

    pub(super) fn write(&self, image: &ImageRawData) {
        match self.config.image(image) {
            Ok(frame) => {
                self.source.capture_frame(&frame);
            }
            Err(error) => tracing::warn!(%error, "skipping LiveKit output image"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn all_packed_orders_convert_to_the_same_red_i420_image() {
        let mut config = LiveKitVideoOutput::rgb(3, 5);
        for (format, pixel) in [
            (LiveKitVideoFormat::Rgb, &[255, 0, 0][..]),
            (LiveKitVideoFormat::Rgba, &[255, 0, 0, 37][..]),
            (LiveKitVideoFormat::Bgra, &[0, 0, 255, 37][..]),
            (LiveKitVideoFormat::Argb, &[37, 255, 0, 0][..]),
        ] {
            config.format = format;
            let frame = config
                .image(&ImageRawData {
                    size: (3, 5),
                    format: Some(format.name().into()),
                    image: pixel.repeat(15),
                })
                .unwrap();
            let (y, u, v) = frame.buffer.data();
            assert!(
                y[0].abs_diff(82) <= 2 && u[0].abs_diff(90) <= 2 && v[0].abs_diff(240) <= 2,
                "{format:?}: {}, {}, {}",
                y[0],
                u[0],
                v[0]
            );
        }
    }

    #[test]
    fn invalid_config_and_malformed_images_are_rejected_before_native_capture() {
        assert!(LiveKitVideoOutput::rgb(u32::MAX, 2).validate().is_err());
        assert!(LiveKitVideoOutput::rgb(100, 0).validate().is_err());
        let config = LiveKitVideoOutput::rgb(8, 8);
        assert!(config.validate().is_ok());
        let mut frame = ImageRawData {
            size: (8, 8),
            format: Some("RGB".into()),
            image: vec![0; 191],
        };
        assert!(config.image(&frame).is_err());
        frame.image.resize(193, 0);
        assert!(config.image(&frame).is_err());
        frame.image.resize(192, 0);
        frame.size = (16, 4);
        assert!(config.image(&frame).is_err());
        frame.size = (8, 8);
        frame.format = None;
        assert!(config.image(&frame).is_err());
    }
}
