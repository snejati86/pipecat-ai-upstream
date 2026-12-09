// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use openh264::{
    decoder::Decoder,
    encoder::{BitRate, Encoder, EncoderConfig, FrameRate, Level, Profile, RateControlMode},
    formats::{RgbSliceU8, YUVBuffer, YUVSource},
    OpenH264API,
};
use webrtc::Error;

use crate::frames::ImageRawData;

const MAX_ACCESS_UNIT: usize = 2 * 1024 * 1024;
// H.264 Annex A, Level 3.1: MaxFS, floor(sqrt(MaxFS * 8)), MaxDpbMbs.
const MAX_MACROBLOCKS: usize = 3600;
const MAX_MB_DIMENSION: usize = 169;
const MAX_DPB_MACROBLOCKS: usize = 18000;

fn error(message: impl std::fmt::Display) -> Error {
    Error::new(message.to_string())
}

fn valid_grid(width: usize, height: usize) -> bool {
    (1..=MAX_MB_DIMENSION).contains(&width)
        && (1..=MAX_MB_DIMENSION).contains(&height)
        && width * height <= MAX_MACROBLOCKS
}

fn rgb_len(width: usize, height: usize) -> Result<usize, Error> {
    if width < 16
        || height < 16
        || !width.is_multiple_of(2)
        || !height.is_multiple_of(2)
        || !valid_grid(width.div_ceil(16), height.div_ceil(16))
    {
        return Err(error(
            "camera dimensions exceed the negotiated 4:2:0 Baseline level 3.1 format",
        ));
    }
    Ok(width * height * 3)
}

pub(super) struct CameraEncoder {
    encoder: Encoder,
    initialized: bool,
}

impl CameraEncoder {
    pub(super) fn new() -> Result<Self, Error> {
        let config = EncoderConfig::new()
            .profile(Profile::Baseline)
            .level(Level::Level_3_1)
            .max_frame_rate(FrameRate::from_hz(30.0))
            .bitrate(BitRate::from_bps(1_200_000))
            .rate_control_mode(RateControlMode::Bitrate)
            .skip_frames(true);
        Ok(Self {
            encoder: Encoder::with_api_config(OpenH264API::from_source(), config).map_err(error)?,
            initialized: false,
        })
    }

    pub(super) fn validate(frame: &ImageRawData) -> Result<(), Error> {
        if !matches!(frame.format.as_deref(), None | Some("RGB")) {
            return Err(error("camera output requires packed RGB24"));
        }
        if frame.image.len() != rgb_len(frame.size.0 as usize, frame.size.1 as usize)? {
            return Err(error(
                "camera RGB24 buffer length does not match its dimensions",
            ));
        }
        Ok(())
    }

    pub(super) fn encode(
        &mut self,
        frame: &ImageRawData,
        force_keyframe: bool,
    ) -> Result<Vec<u8>, Error> {
        Self::validate(frame)?;
        let size = (frame.size.0 as usize, frame.size.1 as usize);
        let yuv = YUVBuffer::from_rgb_source(RgbSliceU8::new(&frame.image, size));
        // OpenH264 initializes on the first encode, which is already an IDR.
        if force_keyframe && self.initialized {
            self.encoder.force_intra_frame();
        }
        let out = self.encoder.encode(&yuv).map_err(error)?.to_vec();
        self.initialized = true;
        Ok(out)
    }
}

// Parse only the Baseline SPS prefix that governs decoder allocation. Check the
// coded grid, including cropped-away pixels, before handing an access unit to C.
struct SpsBits<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl SpsBits<'_> {
    fn bit(&mut self) -> Option<u32> {
        let value = *self.bytes.get(self.pos / 8)?;
        let bit = (value >> (7 - self.pos % 8)) & 1;
        self.pos += 1;
        Some(bit.into())
    }

    fn ue(&mut self) -> Option<u32> {
        let mut zeros = 0;
        while self.bit()? == 0 {
            zeros += 1;
            if zeros > 31 {
                return None;
            }
        }
        let mut value = 1;
        for _ in 0..zeros {
            value = (value << 1) | self.bit()?;
        }
        Some(value - 1)
    }
}

fn valid_sps(payload: &[u8]) -> Option<()> {
    if payload.len() < 4 || payload.len() > 4096 || payload[0] != 66 || payload[2] > 31 {
        return None;
    }
    let mut rbsp = Vec::with_capacity(payload.len());
    let mut zeros = 0;
    for &byte in payload {
        if zeros >= 2 && byte == 3 {
            zeros = 0;
            continue;
        }
        rbsp.push(byte);
        zeros = if byte == 0 { zeros + 1 } else { 0 };
    }
    let mut bits = SpsBits {
        bytes: &rbsp,
        pos: 24,
    };
    let sps_id = bits.ue()?;
    let frame_num = bits.ue()?;
    if sps_id > 31 || frame_num > 12 {
        return None;
    }
    match bits.ue()? {
        0 if bits.ue()? <= 12 => {}
        1 => {
            bits.bit()?; // delta_pic_order_always_zero_flag
            bits.ue()?; // signed offsets use the same codeword lengths
            bits.ue()?;
            let cycle = bits.ue()?;
            if cycle > 255 {
                return None;
            }
            for _ in 0..cycle {
                bits.ue()?;
            }
        }
        2 => {}
        _ => return None,
    }
    let refs = bits.ue()? as usize;
    bits.bit()?; // gaps_in_frame_num_value_allowed_flag
    let width = bits.ue()?.checked_add(1)? as usize;
    let height = bits.ue()?.checked_add(1)? as usize;
    if bits.bit()? != 1
        || !valid_grid(width, height)
        || refs > 16
        || width * height * refs > MAX_DPB_MACROBLOCKS
    {
        return None;
    }
    Some(())
}

pub(super) struct CameraDecoder(Decoder);

impl CameraDecoder {
    pub(super) fn new() -> Result<Self, Error> {
        Ok(Self(Decoder::new().map_err(error)?))
    }

    pub(super) fn decode(&mut self, annex_b: &[u8]) -> Result<Option<ImageRawData>, Error> {
        if annex_b.len() > MAX_ACCESS_UNIT
            || !(annex_b.starts_with(&[0, 0, 1]) || annex_b.starts_with(&[0, 0, 0, 1]))
        {
            return Err(error("invalid or oversized H.264 Annex-B access unit"));
        }
        for unit in openh264::nal_units(annex_b) {
            let (header, payload) = unit
                .strip_prefix(&[0, 0, 0, 1])
                .or_else(|| unit.strip_prefix(&[0, 0, 1]))
                .and_then(|nal| nal.split_first())
                .ok_or_else(|| error("empty H.264 NAL unit"))?;
            match header & 0x1f {
                7 if valid_sps(payload).is_some() => {}
                1 | 5 | 6 | 8..=12 => {}
                _ => return Err(error("unsupported H.264 camera NAL or SPS")),
            }
        }
        let Some(frame) = self.0.decode(annex_b).map_err(error)? else {
            return Ok(None);
        };
        let (width, height) = frame.dimensions();
        let mut image = vec![0; rgb_len(width, height)?];
        frame.write_rgb8(&mut image);
        Ok(Some(ImageRawData {
            image,
            size: (width as u32, height as u32),
            format: Some("RGB".into()),
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rgb_round_trip_and_forced_idr() {
        let raw = ImageRawData {
            image: [250, 4, 0].repeat(64 * 48),
            size: (64, 48),
            format: Some("RGB".into()),
        };
        let mut encoder = CameraEncoder::new().unwrap();
        let mut decoder = CameraDecoder::new().unwrap();
        for force in [false, false, true] {
            let au = (0..30)
                .find_map(|_| {
                    let au = encoder.encode(&raw, force).unwrap();
                    (!au.is_empty()).then_some(au)
                })
                .expect("encoder emitted a picture");
            if force {
                assert!(openh264::nal_units(&au).any(|nal| nal
                    .iter()
                    .skip_while(|&&b| b == 0)
                    .nth(1)
                    .is_some_and(|b| b & 31 == 5)));
            }
            let frame = decoder.decode(&au).unwrap().unwrap();
            assert_eq!(frame.size, raw.size);
            assert!(frame.image[0] > 180 && frame.image[2] < 60);
        }
    }

    #[test]
    fn rejects_bad_frame_layout_and_unnegotiated_parameter_sets() {
        let mut frame = ImageRawData {
            image: vec![0; 16 * 16 * 3],
            size: (16, 16),
            format: None,
        };
        CameraEncoder::validate(&frame).unwrap();
        frame.size = (17, 16);
        assert!(CameraEncoder::validate(&frame).is_err());
        frame.size = (640, 480);
        assert!(CameraEncoder::validate(&frame).is_err());
        frame.size = (16, 16);
        frame.format = Some("RGBA".into());
        assert!(CameraEncoder::validate(&frame).is_err());
        assert!(rgb_len(1920, 1080).is_err());
        assert!(rgb_len(1280, 720).is_ok());
        assert!(valid_sps(&[100, 0, 31, 0xff]).is_none());
    }
}
