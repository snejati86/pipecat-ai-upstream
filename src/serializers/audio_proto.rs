// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! Protobuf encoding of an audio frame that borrows its PCM.
//!
//! Both wire schemas declare the same `AudioRawFrame` and carry it in a
//! `oneof` of their `Frame` wrapper. The generated message type owns its
//! `bytes` field, so encoding through it copies every audio buffer first.

use prost::encoding::{encode_key, encode_varint, encoded_len_varint, key_len, WireType};

/// The fields of `AudioRawFrame`, borrowed from a pipeline frame.
pub(super) struct AudioRaw<'a> {
    pub id: u64,
    pub name: &'a str,
    pub audio: &'a [u8],
    pub sample_rate: u32,
    pub num_channels: u32,
    pub pts: Option<u64>,
}

enum Field<'a> {
    Varint(u64),
    Bytes(&'a [u8]),
}

impl Field<'_> {
    fn encoded_len(&self, tag: u32) -> usize {
        key_len(tag)
            + match *self {
                Self::Varint(value) => encoded_len_varint(value),
                Self::Bytes(bytes) => encoded_len_varint(bytes.len() as u64) + bytes.len(),
            }
    }

    fn encode(&self, tag: u32, buf: &mut Vec<u8>) {
        match *self {
            Self::Varint(value) => {
                encode_key(tag, WireType::Varint, buf);
                encode_varint(value, buf);
            }
            Self::Bytes(bytes) => {
                encode_key(tag, WireType::LengthDelimited, buf);
                encode_varint(bytes.len() as u64, buf);
                buf.extend_from_slice(bytes);
            }
        }
    }
}

impl AudioRaw<'_> {
    /// Encode a `Frame` wrapper whose `oneof` field `oneof_tag` holds this audio.
    pub(super) fn encode_wrapped(&self, oneof_tag: u32) -> Vec<u8> {
        // proto3 leaves out a field that holds its default value; an
        // `optional` field is present whenever it is set.
        let fields = [
            (self.id != 0).then_some(Field::Varint(self.id)),
            (!self.name.is_empty()).then_some(Field::Bytes(self.name.as_bytes())),
            (!self.audio.is_empty()).then_some(Field::Bytes(self.audio)),
            (self.sample_rate != 0).then_some(Field::Varint(self.sample_rate.into())),
            (self.num_channels != 0).then_some(Field::Varint(self.num_channels.into())),
            self.pts.map(Field::Varint),
        ];
        let fields = || {
            (1u32..)
                .zip(&fields)
                .filter_map(|(tag, f)| Some((tag, f.as_ref()?)))
        };

        let body_len: usize = fields().map(|(tag, field)| field.encoded_len(tag)).sum();
        let mut buf =
            Vec::with_capacity(key_len(oneof_tag) + encoded_len_varint(body_len as u64) + body_len);
        encode_key(oneof_tag, WireType::LengthDelimited, &mut buf);
        encode_varint(body_len as u64, &mut buf);
        for (tag, field) in fields() {
            field.encode(tag, &mut buf);
        }
        buf
    }
}

#[cfg(test)]
pub(super) fn cases() -> Vec<AudioRaw<'static>> {
    vec![
        AudioRaw {
            id: 0,
            name: "",
            audio: &[],
            sample_rate: 0,
            num_channels: 0,
            pts: None,
        },
        AudioRaw {
            id: 7,
            name: "OutputAudioRawFrame",
            audio: &[1, 2, 3, 4],
            sample_rate: 16000,
            num_channels: 1,
            pts: None,
        },
        AudioRaw {
            id: u64::MAX,
            name: "ünïcode",
            audio: &[0; 400],
            sample_rate: u32::MAX,
            num_channels: 2,
            pts: Some(0),
        },
        AudioRaw {
            id: 300,
            name: "a",
            audio: &[0xff; 70_000],
            sample_rate: 48000,
            num_channels: 1,
            pts: Some(u64::MAX),
        },
    ]
}
