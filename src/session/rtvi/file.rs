// Copyright (c) 2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

use serde::Deserialize;
use serde_json::{Map, Value};

use super::{TextOptions, RTVI_FILE_REQUEST_ID};
use crate::frames::{
    FileSource, Frame, FrameEnum, ImageRawData, UserFileRawFrame, UserImageRawFrame,
};
use crate::utils::helpers::{data_url_base64, decode_base64, mime_token};

#[derive(Deserialize)]
struct SendFile {
    content: String,
    file: File,
    options: Option<FileOptions>,
}

#[derive(Default, Deserialize)]
struct FileOptions {
    #[serde(flatten)]
    response: TextOptions,
    custom_options: Option<Map<String, Value>>,
}

#[derive(Deserialize)]
struct File {
    format: String,
    name: Option<String>,
    source: Source,
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
enum Source {
    Bytes {
        bytes: String,
        width: Option<u32>,
        height: Option<u32>,
    },
    Url {
        url: String,
    },
}

pub(super) fn parse(data: Value, id: &str) -> Result<(FrameEnum, TextOptions), String> {
    let message: SendFile = serde_json::from_value(data).map_err(|e| e.to_string())?;
    let options = message.options.unwrap_or_default();
    let File {
        format,
        name,
        source,
    } = message.file;
    if !format
        .split_once('/')
        .is_some_and(|(kind, subtype)| mime_token(kind) && mime_token(subtype))
    {
        return Err("Invalid file MIME type".into());
    }

    let source = match source {
        Source::Bytes {
            bytes,
            width,
            height,
        } => {
            let has_prefix = bytes.starts_with("data:");
            let encoded = if has_prefix {
                data_url_base64(&bytes, &format)?
            } else {
                &bytes
            };
            let decoded = decode_base64(encoded).ok_or("Invalid base64 file data")?;
            if format.starts_with("image/") {
                let image = ImageRawData {
                    image: decoded,
                    size: (width.unwrap_or(0), height.unwrap_or(0)),
                    format: Some(format),
                };
                let mut frame = UserImageRawFrame::new(image, String::new());
                frame.text = Some(message.content);
                frame.append_to_context = Some(true);
                frame.run_llm = Some(options.response.run_immediately);
                frame
                    .metadata_mut()
                    .insert(RTVI_FILE_REQUEST_ID.into(), Value::String(id.into()));
                return Ok((frame.into(), options.response));
            }
            FileSource::Bytes(if has_prefix {
                bytes
            } else {
                format!("data:{format};base64,{bytes}")
            })
        }
        Source::Url { url } => {
            if url.trim().is_empty() {
                return Err("Missing file URL".into());
            }
            FileSource::Url(url)
        }
    };
    let mut frame = UserFileRawFrame::new(format, source);
    frame.filename = name;
    frame.text = message.content;
    frame.custom_options = options.custom_options.map(Box::new);
    frame.append_to_context = Some(true);
    frame.run_llm = Some(options.response.run_immediately);
    frame
        .metadata_mut()
        .insert(RTVI_FILE_REQUEST_ID.into(), Value::String(id.into()));
    Ok((frame.into(), options.response))
}
