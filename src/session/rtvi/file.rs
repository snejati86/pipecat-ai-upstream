// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use serde::Deserialize;
use serde_json::{Map, Value};

use super::error::RtviError;
use super::messages::{TextOptions, WireStr};
use super::RTVI_FILE_REQUEST_ID;
use crate::frames::{
    FileSource, Frame, FrameEnum, ImageRawData, UserFileRawFrame, UserImageRawFrame,
};
use crate::utils::helpers::{data_url_base64, decode_base64, mime_token};

/// A file or image attached to the conversation, inline or by reference.
#[derive(Deserialize)]
pub(super) struct SendFile<'a> {
    content: String,
    #[serde(borrow)]
    file: File<'a>,
    options: Option<FileOptions>,
}

#[derive(Default, Deserialize)]
struct FileOptions {
    #[serde(flatten)]
    response: TextOptions,
    custom_options: Option<Map<String, Value>>,
}

#[derive(Deserialize)]
struct File<'a> {
    format: String,
    name: Option<String>,
    #[serde(borrow)]
    source: Source<'a>,
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
enum Source<'a> {
    Bytes {
        /// Base64, bare or as a data URL of the declared format.
        #[serde(borrow)]
        bytes: WireStr<'a>,
        width: Option<u32>,
        height: Option<u32>,
    },
    Url {
        url: String,
    },
}

impl SendFile<'_> {
    /// Build the attachment frame for request `id`, with the response
    /// options that apply to it.
    pub(super) fn into_frame(self, id: &str) -> Result<(FrameEnum, TextOptions), RtviError> {
        let options = self.options.unwrap_or_default();
        let File {
            format,
            name,
            source,
        } = self.file;
        if !format
            .split_once('/')
            .is_some_and(|(kind, subtype)| mime_token(kind) && mime_token(subtype))
        {
            return Err(RtviError::InvalidFileMimeType);
        }

        let source = match source {
            Source::Bytes {
                bytes: WireStr(bytes),
                width,
                height,
            } => {
                let has_prefix = bytes.starts_with("data:");
                let encoded = if has_prefix {
                    data_url_base64(&bytes, &format).map_err(RtviError::InvalidDataUrl)?
                } else {
                    &bytes
                };
                let decoded = decode_base64(encoded).ok_or(RtviError::InvalidFileEncoding)?;
                if format.starts_with("image/") {
                    let image = ImageRawData {
                        image: decoded,
                        size: (width.unwrap_or(0), height.unwrap_or(0)),
                        format: Some(format),
                    };
                    let mut frame = UserImageRawFrame::new(image, String::new());
                    frame.text = Some(self.content);
                    frame.append_to_context = Some(true);
                    frame.run_llm = Some(options.response.run_immediately);
                    frame
                        .metadata_mut()
                        .insert(RTVI_FILE_REQUEST_ID.into(), Value::String(id.into()));
                    return Ok((frame.into(), options.response));
                }
                FileSource::Bytes(if has_prefix {
                    bytes.into_owned()
                } else {
                    format!("data:{format};base64,{bytes}")
                })
            }
            Source::Url { url } => {
                if url.trim().is_empty() {
                    return Err(RtviError::MissingFileUrl);
                }
                FileSource::Url(url)
            }
        };
        let mut frame = UserFileRawFrame::new(format, source);
        frame.filename = name;
        frame.text = self.content;
        frame.custom_options = options.custom_options.map(Box::new);
        frame.append_to_context = Some(true);
        frame.run_llm = Some(options.response.run_immediately);
        frame
            .metadata_mut()
            .insert(RTVI_FILE_REQUEST_ID.into(), Value::String(id.into()));
        Ok((frame.into(), options.response))
    }
}
