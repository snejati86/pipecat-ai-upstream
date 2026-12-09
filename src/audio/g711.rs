// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! G.711 conversion matching Pipecat 1.18.0 and Python audioop.

pub use super::codec::mulaw_to_pcm as ulaw_to_pcm;

const ULAW_ENDS: [u16; 8] = [0x3f, 0x7f, 0xff, 0x1ff, 0x3ff, 0x7ff, 0xfff, 0x1fff];
const ALAW_ENDS: [u16; 8] = [0x1f, 0x3f, 0x7f, 0xff, 0x1ff, 0x3ff, 0x7ff, 0xfff];

fn encode_pcm(pcm: &[u8], encode: impl Fn(i16) -> u8) -> Option<Vec<u8>> {
    let (samples, remainder) = pcm.as_chunks::<2>();
    if !remainder.is_empty() {
        return None;
    }
    Some(
        samples
            .iter()
            .map(|&sample| encode(i16::from_le_bytes(sample)))
            .collect(),
    )
}

/// Encode PCM16 little-endian audio as μ-law. Returns `None` for an incomplete sample.
pub fn pcm_to_ulaw(pcm: &[u8]) -> Option<Vec<u8>> {
    encode_pcm(pcm, |sample| {
        let sample = sample >> 2;
        let magnitude = sample.unsigned_abs() + 0x21;
        let segment = ULAW_ENDS.partition_point(|&end| end < magnitude);
        let code = if segment == 8 {
            0x7f
        } else {
            ((segment as u8) << 4) | ((magnitude >> (segment + 1)) as u8 & 0x0f)
        };
        code ^ if sample < 0 { 0x7f } else { 0xff }
    })
}

/// Encode PCM16 little-endian audio as A-law. Returns `None` for an incomplete sample.
pub fn pcm_to_alaw(pcm: &[u8]) -> Option<Vec<u8>> {
    encode_pcm(pcm, |sample| {
        let sample = sample >> 3;
        let magnitude = if sample < 0 { -sample - 1 } else { sample } as u16;
        let segment = ALAW_ENDS.partition_point(|&end| end < magnitude);
        let code = ((segment as u8) << 4) | ((magnitude >> segment.max(1)) as u8 & 0x0f);
        code ^ if sample < 0 { 0x55 } else { 0xd5 }
    })
}

/// Decode A-law audio to 16-bit little-endian PCM at the same sample rate.
pub fn alaw_to_pcm(alaw: &[u8]) -> Vec<u8> {
    alaw.iter()
        .flat_map(|&byte| {
            let code = byte ^ 0x55;
            let segment = (code >> 4) & 7;
            let bias = if segment == 0 { 8 } else { 0x108 };
            let magnitude = ((i16::from(code & 0x0f) << 4) + bias) << segment.saturating_sub(1);
            let sample = if code & 0x80 == 0 {
                -magnitude
            } else {
                magnitude
            };
            sample.to_le_bytes()
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encoding_matches_python_at_sample_boundaries() {
        // Generated with Pipecat 1.18.0's pipecat.audio.g711.
        let samples = [
            -32768i16, -32500, -10000, -255, -132, -128, -5, -4, -3, -2, -1, 0, 1, 2, 3, 4, 5, 127,
            128, 132, 254, 255, 10000, 32500, 32767,
        ];
        let pcm: Vec<u8> = samples.into_iter().flat_map(i16::to_le_bytes).collect();
        assert_eq!(
            pcm_to_ulaw(&pcm).unwrap(),
            [
                0, 0, 28, 103, 111, 111, 126, 126, 126, 126, 126, 255, 255, 255, 255, 254, 254,
                239, 239, 239, 231, 231, 156, 128, 128
            ]
        );
        assert_eq!(
            pcm_to_alaw(&pcm).unwrap(),
            [
                42, 42, 54, 90, 93, 82, 85, 85, 85, 85, 85, 213, 213, 213, 213, 213, 213, 210, 221,
                221, 218, 218, 182, 170, 170
            ]
        );
        assert_eq!(
            alaw_to_pcm(&[42, 85, 213, 170]),
            [0, 130, 248, 255, 8, 0, 0, 126]
        );
        assert_eq!(
            ulaw_to_pcm(&[0, 126, 255, 128]),
            [132, 130, 248, 255, 0, 0, 124, 125]
        );
        assert_eq!(pcm_to_alaw(&[0]), None);
        assert_eq!(pcm_to_ulaw(&[0]), None);
    }
}
