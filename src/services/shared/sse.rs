// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! Server-Sent Events (SSE) stream parser.
//!
//! Extracts `data:` payloads from SSE byte streams, handling partial chunks,
//! `event:` type lines (Anthropic), and `[DONE]` sentinels (OpenAI-compatible).

/// A parsed SSE event.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SseEvent {
    /// A data event with optional event type (e.g., Anthropic's `event: content_block_delta`).
    Data {
        event_type: Option<String>,
        data: String,
    },
    /// Stream termination signal (`data: [DONE]`).
    Done,
}

/// Longest line buffered by a parser unless configured otherwise.
///
/// Chat-completion events are a few kilobytes; the bound only stops a peer
/// that never terminates a line from growing the buffer without limit.
pub const DEFAULT_MAX_LINE_BYTES: usize = 8 * 1024 * 1024;

/// A stream that cannot be parsed any further.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum SseError {
    /// A line grew past the parser's limit before its terminator arrived.
    #[error("SSE line exceeds {limit} bytes")]
    LineTooLong { limit: usize },
}

/// Streaming SSE parser that handles partial chunks split across network reads.
///
/// Feed raw bytes via [`feed_bytes`](SseParser::feed_bytes) (or text via
/// [`feed`](SseParser::feed)) and receive complete [`SseEvent`]s as they become
/// available. Call [`finish`](SseParser::finish) when the stream ends cleanly
/// so a final line without a terminator is not lost.
///
/// Every `data:` line is one event: the providers served by this parser send
/// each JSON payload on a single line, so an event is emitted as soon as its
/// line is complete rather than at the following blank line. Lines end with
/// `\n` or `\r\n`.
///
/// # Example
///
/// ```
/// use pipecat::services::shared::sse::{SseParser, SseEvent};
///
/// let mut parser = SseParser::new();
///
/// // Simulating chunked SSE data
/// let events = parser
///     .feed("data: {\"text\":\"hello\"}\n\ndata: [DONE]\n\n")
///     .unwrap();
/// assert_eq!(events.len(), 2);
/// assert!(matches!(&events[0], SseEvent::Data { data, .. } if data == "{\"text\":\"hello\"}"));
/// assert!(matches!(&events[1], SseEvent::Done));
/// ```
pub struct SseParser {
    line_buffer: Vec<u8>,
    current_event_type: Option<String>,
    max_line_bytes: usize,
}

impl SseParser {
    /// Create a new SSE parser.
    pub fn new() -> Self {
        Self {
            line_buffer: Vec::with_capacity(256),
            current_event_type: None,
            max_line_bytes: DEFAULT_MAX_LINE_BYTES,
        }
    }

    /// Builder: bound the length of a single line, terminator included.
    pub fn with_max_line_bytes(mut self, limit: usize) -> Self {
        self.max_line_bytes = limit;
        self
    }

    /// Feed a UTF-8 text chunk and return any complete SSE events.
    ///
    /// Handles partial lines that span multiple chunks. Recognizes:
    /// - `data:` lines → [`SseEvent::Data`]
    /// - `data: [DONE]` → [`SseEvent::Done`]
    /// - `event:` lines → captured as `event_type` on the next `Data` event
    /// - SSE comments (`:` prefix) → ignored
    /// - Empty lines → reset event type (per SSE spec)
    pub fn feed(&mut self, chunk: &str) -> Result<Vec<SseEvent>, SseError> {
        self.feed_bytes(chunk.as_bytes())
    }

    /// Feed network bytes, preserving a UTF-8 character split across reads.
    ///
    /// After an error the rest of the stream cannot be interpreted, so the
    /// parser must not be fed again.
    pub fn feed_bytes(&mut self, chunk: &[u8]) -> Result<Vec<SseEvent>, SseError> {
        let mut events = Vec::new();
        for bytes in chunk.split_inclusive(|&byte| byte == b'\n') {
            if bytes.len() > self.max_line_bytes.saturating_sub(self.line_buffer.len()) {
                self.line_buffer.clear();
                return Err(SseError::LineTooLong {
                    limit: self.max_line_bytes,
                });
            }
            self.line_buffer.extend_from_slice(bytes);
            if bytes.last() == Some(&b'\n') {
                events.extend(self.take_line());
            }
        }
        Ok(events)
    }

    /// Interpret a final line that the stream ended without terminating.
    pub fn finish(&mut self) -> Option<SseEvent> {
        self.take_line()
    }

    /// Interpret and clear the buffered line.
    fn take_line(&mut self) -> Option<SseEvent> {
        let event = match std::str::from_utf8(&self.line_buffer).map(str::trim) {
            Ok("") => {
                self.current_event_type = None;
                None
            }
            Ok(line) => {
                if let Some(event_type) = line.strip_prefix("event:") {
                    self.current_event_type = Some(event_type.trim().to_owned());
                }
                line.strip_prefix("data:").map(str::trim).map(|data| {
                    if data == "[DONE]" {
                        SseEvent::Done
                    } else {
                        SseEvent::Data {
                            event_type: self.current_event_type.clone(),
                            data: data.to_owned(),
                        }
                    }
                })
            }
            Err(error) => {
                tracing::warn!(%error, "Invalid UTF-8 SSE line");
                None
            }
        };
        self.line_buffer.clear();
        event
    }
}

impl Default for SseParser {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn data(payload: &str) -> SseEvent {
        SseEvent::Data {
            event_type: None,
            data: payload.to_owned(),
        }
    }

    #[test]
    fn network_reads_may_split_utf8_codepoints() {
        let mut parser = SseParser::new();
        assert!(parser.feed_bytes(b"data: \xe2\x98").unwrap().is_empty());
        assert!(parser.feed_bytes(b"\x83").unwrap().is_empty());
        assert_eq!(parser.feed_bytes(b"\n\n").unwrap(), [data("☃")]);
    }

    #[test]
    fn test_simple_data_event() {
        let mut parser = SseParser::new();
        let events = parser.feed("data: {\"text\":\"hello\"}\n\n").unwrap();
        assert_eq!(events, [data("{\"text\":\"hello\"}")]);
    }

    #[test]
    fn test_done_sentinel() {
        let mut parser = SseParser::new();
        let events = parser.feed("data: [DONE]\n\n").unwrap();
        assert_eq!(events, vec![SseEvent::Done]);
    }

    #[test]
    fn test_multiple_events_in_one_chunk() {
        let mut parser = SseParser::new();
        let events = parser
            .feed("data: {\"a\":1}\n\ndata: {\"b\":2}\n\ndata: [DONE]\n\n")
            .unwrap();
        assert_eq!(
            events,
            [data("{\"a\":1}"), data("{\"b\":2}"), SseEvent::Done]
        );
    }

    #[test]
    fn test_partial_chunk_across_calls() {
        let mut parser = SseParser::new();

        // First chunk ends mid-line.
        let events1 = parser.feed("data: {\"tex").unwrap();
        assert!(events1.is_empty());

        // Second chunk completes the line.
        let events2 = parser.feed("t\":\"hello\"}\n\n").unwrap();
        assert_eq!(events2, [data("{\"text\":\"hello\"}")]);
    }

    #[test]
    fn test_anthropic_event_types() {
        let mut parser = SseParser::new();
        let events = parser
            .feed(
                "event: content_block_delta\ndata: {\"delta\":{\"text\":\"hi\"}}\n\n\
                 event: message_stop\ndata: {}\n\n",
            )
            .unwrap();
        assert_eq!(events.len(), 2);
        assert_eq!(
            events[0],
            SseEvent::Data {
                event_type: Some("content_block_delta".to_string()),
                data: "{\"delta\":{\"text\":\"hi\"}}".to_string(),
            }
        );
        assert_eq!(
            events[1],
            SseEvent::Data {
                event_type: Some("message_stop".to_string()),
                data: "{}".to_string(),
            }
        );
    }

    #[test]
    fn test_event_type_resets_on_empty_line() {
        let mut parser = SseParser::new();
        let events = parser
            .feed(
                "event: ping\ndata: {}\n\n\
                 data: {\"no_event\":true}\n\n",
            )
            .unwrap();
        assert_eq!(events.len(), 2);
        assert_eq!(
            events[0],
            SseEvent::Data {
                event_type: Some("ping".to_string()),
                data: "{}".to_string(),
            }
        );
        // After the empty line, event type should be None.
        assert_eq!(events[1], data("{\"no_event\":true}"));
    }

    #[test]
    fn test_sse_comments_ignored() {
        let mut parser = SseParser::new();
        let events = parser
            .feed(": keep-alive\ndata: {\"ok\":true}\n\n")
            .unwrap();
        assert_eq!(events, [data("{\"ok\":true}")]);
    }

    #[test]
    fn test_non_data_lines_ignored() {
        let mut parser = SseParser::new();
        let events = parser
            .feed("id: 123\nretry: 5000\ndata: {\"ok\":true}\n\n")
            .unwrap();
        assert_eq!(events, [data("{\"ok\":true}")]);
    }

    #[test]
    fn test_data_no_space_after_colon() {
        let mut parser = SseParser::new();
        // SSE spec allows no space after "data:"
        let events = parser
            .feed("data:{\"compact\":true}\n\ndata:[DONE]\n")
            .unwrap();
        assert_eq!(events, [data("{\"compact\":true}"), SseEvent::Done]);
    }

    #[test]
    fn test_empty_input() {
        let mut parser = SseParser::new();
        let events = parser.feed("").unwrap();
        assert!(events.is_empty());
    }

    #[test]
    fn test_only_newlines() {
        let mut parser = SseParser::new();
        let events = parser.feed("\n\n\n\n").unwrap();
        assert!(events.is_empty());
    }

    #[test]
    fn test_multiple_partial_chunks() {
        let mut parser = SseParser::new();
        assert!(parser.feed("da").unwrap().is_empty());
        assert!(parser.feed("ta: {\"p").unwrap().is_empty());
        // Line complete — data event emitted immediately (matches service behavior).
        let events = parser.feed("art\":\"ial\"}\n").unwrap();
        assert_eq!(events, [data("{\"part\":\"ial\"}")]);
    }

    #[test]
    fn crlf_line_endings_may_be_split_between_reads() {
        let mut parser = SseParser::new();
        let events = parser
            .feed("event: delta\r\ndata: {\"a\":1}\r\n\r\ndata: {\"b\":2}\r")
            .unwrap();
        assert_eq!(
            events,
            [SseEvent::Data {
                event_type: Some("delta".into()),
                data: "{\"a\":1}".into()
            }]
        );
        assert_eq!(
            parser.feed("\n\r\ndata: [DONE]\r\n\r\n").unwrap(),
            [data("{\"b\":2}"), SseEvent::Done]
        );
    }

    #[test]
    fn finish_emits_a_final_line_that_has_no_terminator() {
        let mut parser = SseParser::new();
        assert_eq!(
            parser
                .feed("data: {\"a\":1}\n\ndata: {\"last\":true}")
                .unwrap(),
            [data("{\"a\":1}")]
        );
        assert_eq!(parser.finish(), Some(data("{\"last\":true}")));
        assert_eq!(parser.finish(), None);

        let mut parser = SseParser::new();
        assert!(parser.feed("data: [DONE]").unwrap().is_empty());
        assert_eq!(parser.finish(), Some(SseEvent::Done));

        let mut parser = SseParser::new();
        assert_eq!(parser.feed("data: {}\n\n").unwrap(), [data("{}")]);
        assert_eq!(parser.finish(), None);
    }

    #[test]
    fn a_line_longer_than_the_limit_fails_instead_of_buffering() {
        let mut parser = SseParser::new().with_max_line_bytes(16);
        assert_eq!(
            parser.feed("data: {\"a\":1}\n").unwrap(),
            [data("{\"a\":1}")]
        );
        assert_eq!(
            parser.feed("data: 012345678\n").unwrap(),
            [data("012345678")]
        );
        assert_eq!(
            parser.feed("data: 0123456789\n"),
            Err(SseError::LineTooLong { limit: 16 })
        );

        // The bound also holds for a line that arrives a few bytes at a time.
        let mut parser = SseParser::new().with_max_line_bytes(16);
        assert!(parser.feed("data: 01234").unwrap().is_empty());
        assert!(parser.feed("56789").unwrap().is_empty());
        assert_eq!(parser.feed("ab"), Err(SseError::LineTooLong { limit: 16 }));
        assert!(parser.line_buffer.is_empty());
    }

    #[test]
    fn long_lines_within_the_limit_are_delivered_whole() {
        let payload = "x".repeat(1024 * 1024);
        let line = format!("data: {payload}\n");
        let mut parser = SseParser::new();
        let mut events = Vec::new();
        for chunk in line.as_bytes().chunks(4093) {
            events.extend(parser.feed_bytes(chunk).unwrap());
        }
        assert_eq!(events, [data(&payload)]);
    }
}
