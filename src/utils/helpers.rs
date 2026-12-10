//! Shared utility functions for the pipecat-rs framework.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::SystemTime;

/// Generate a UTC timestamp formatted as RFC 3339.
pub fn now_iso8601() -> String {
    use time::{format_description::well_known::Rfc3339, OffsetDateTime};

    OffsetDateTime::now_utc()
        .format(&Rfc3339)
        .expect("current UTC time fits RFC 3339")
}

/// Generate a unique ID string with an optional prefix.
///
/// Uses a monotonic counter combined with a timestamp to produce
/// collision-resistant IDs without requiring the `uuid` crate.
pub fn generate_unique_id(prefix: &str) -> String {
    static COUNTER: AtomicU64 = AtomicU64::new(1);
    let count = COUNTER.fetch_add(1, Ordering::Relaxed);
    let ts = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    format!("{}-{}-{}", prefix, ts, count)
}

/// Encode bytes to base64 using the standard alphabet.
pub fn encode_base64(data: &[u8]) -> String {
    use base64::Engine;
    base64::engine::general_purpose::STANDARD.encode(data)
}

/// Why an inline file's data URL was rejected.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum DataUrlError {
    #[error("Invalid base64 data URL")]
    Malformed,
    #[error("Data URL does not match the file MIME type or base64 encoding")]
    Mismatch,
}

/// Borrow the encoded body of an inline file after matching its declared MIME.
pub(crate) fn data_url_base64<'a>(url: &'a str, mime: &str) -> Result<&'a str, DataUrlError> {
    let (header, payload) = url
        .strip_prefix("data:")
        .and_then(|s| s.split_once(','))
        .ok_or(DataUrlError::Malformed)?;
    let (content_type, encoding) = header.rsplit_once(';').ok_or(DataUrlError::Malformed)?;
    let mut fields = content_type.split(';');
    let matches_mime = fields
        .next()
        .is_some_and(|field| field.eq_ignore_ascii_case(mime));
    let valid_parameters = fields.all(|param| {
        param.split_once('=').is_some_and(|(key, value)| {
            mime_token(key) && !value.is_empty() && value.bytes().all(|b| b.is_ascii_graphic())
        })
    });
    if matches_mime && valid_parameters && encoding.eq_ignore_ascii_case("base64") {
        Ok(payload)
    } else {
        Err(DataUrlError::Mismatch)
    }
}

pub(crate) fn mime_token(value: &str) -> bool {
    !value.is_empty()
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&b))
}

/// Decode a base64 string to bytes using the standard alphabet.
///
/// Returns `None` if the input is not valid base64.
pub fn decode_base64(data: &str) -> Option<Vec<u8>> {
    use base64::Engine;
    base64::engine::general_purpose::STANDARD.decode(data).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_now_iso8601_format() {
        let ts = now_iso8601();
        assert!(ts.ends_with('Z'));
        assert!(ts.contains('T'));
        assert_eq!(ts.as_bytes()[4], b'-');
    }

    #[test]
    fn test_generate_unique_id_has_prefix() {
        let id = generate_unique_id("test");
        assert!(id.starts_with("test-"));
    }

    #[test]
    fn test_generate_unique_id_unique() {
        let id1 = generate_unique_id("a");
        let id2 = generate_unique_id("a");
        assert_ne!(id1, id2);
    }

    #[test]
    fn test_base64_roundtrip() {
        let original = b"hello world";
        let encoded = encode_base64(original);
        let decoded = decode_base64(&encoded).expect("decode should succeed");
        assert_eq!(decoded, original);
    }

    #[test]
    fn test_decode_base64_invalid() {
        let result = decode_base64("not valid base64!!!");
        assert!(result.is_none());
    }
}
