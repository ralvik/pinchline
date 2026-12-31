//! SSE response classification and keep-alive line tracking.
//!
//! Pure functions over response heads and chunk bytes: no I/O, no timers, no guards, so the
//! relay state machine in the parent module stays the only owner of the request lifecycle.

use http::header::{CONTENT_ENCODING, CONTENT_TYPE};
use http::{HeaderMap, StatusCode};

/// Three-state SSE line tracker position.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum LineState {
    /// The previous chunk ended with a line terminator, or no byte has been seen yet.
    #[default]
    LineStart,
    /// The previous chunk ended inside a `:` comment line.
    InComment,
    /// The previous chunk ended inside a non-comment data line.
    InData,
}

/// Classification of one SSE body chunk.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ChunkKind {
    /// Empty chunk, blank lines, or `:` comments only.
    KeepAlive,
    /// Non-empty chunk carrying at least one data line or continuing an `InData` line.
    Data {
        /// Leading bytes of an `InComment` tail to slice off if this chunk ends the hold.
        ///
        /// Always less than `chunk.len()`, and `0` unless entering in [`LineState::InComment`].
        trim_prefix: usize,
    },
}

/// Tracks SSE line boundaries across arbitrary TCP chunk splits.
///
/// An ordinary data chunk is decided from its first byte and its ending state from its last byte
/// (or a backward scan of its final line). Only chunks starting in `InComment` or with `:`, `\r`,
/// or `\n` are scanned forward, switching to a backward scan as soon as a data byte appears.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct LineTracker {
    state: LineState,
}

impl LineTracker {
    /// Creates a tracker at the start of a line.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            state: LineState::LineStart,
        }
    }

    /// Current line state carried across chunks.
    #[must_use]
    pub const fn state(self) -> LineState {
        self.state
    }

    /// Classifies `chunk` and updates the carried line state.
    ///
    /// An empty chunk always returns [`ChunkKind::KeepAlive`] without changing [`Self::state`],
    /// preserving `trim_prefix < chunk.len()` on every [`ChunkKind::Data`] result.
    #[must_use]
    pub fn classify(&mut self, chunk: &[u8]) -> ChunkKind {
        let Some(&first) = chunk.first() else {
            return ChunkKind::KeepAlive;
        };

        match self.state {
            LineState::InData => {
                self.state = ending_state(LineState::InData, chunk);
                ChunkKind::Data { trim_prefix: 0 }
            }
            LineState::LineStart => {
                if !matches!(first, b':' | b'\r' | b'\n') {
                    self.state = ending_state(LineState::LineStart, chunk);
                    return ChunkKind::Data { trim_prefix: 0 };
                }
                if let Some(end) = scan_lines(chunk) {
                    self.state = end;
                    ChunkKind::KeepAlive
                } else {
                    self.state = ending_state(LineState::LineStart, chunk);
                    ChunkKind::Data { trim_prefix: 0 }
                }
            }
            LineState::InComment => {
                let Some(eol) = chunk.iter().position(|&byte| is_eol(byte)) else {
                    return ChunkKind::KeepAlive;
                };
                // Treat `\r\n` as one terminator so a trailing `\n` is not left behind.
                let is_crlf = chunk
                    .get(eol..)
                    .is_some_and(|tail| tail.starts_with(b"\r\n"));
                let trim_prefix = eol + 1 + usize::from(is_crlf);
                let rest = chunk.get(trim_prefix..).unwrap_or_default();
                if let Some(end) = scan_lines(rest) {
                    self.state = end;
                    ChunkKind::KeepAlive
                } else {
                    self.state = ending_state(LineState::LineStart, rest);
                    ChunkKind::Data { trim_prefix }
                }
            }
        }
    }
}

const fn is_eol(byte: u8) -> bool {
    byte == b'\r' || byte == b'\n'
}

fn ending_state(prev: LineState, chunk: &[u8]) -> LineState {
    let Some(&last) = chunk.last() else {
        return prev;
    };
    if is_eol(last) {
        return LineState::LineStart;
    }
    if let Some(pos) = chunk.iter().rposition(|&byte| is_eol(byte)) {
        return if chunk.get(pos + 1) == Some(&b':') {
            LineState::InComment
        } else {
            LineState::InData
        };
    }
    // No line terminator appeared in `chunk`, so an existing `InData` line stays `InData` even if
    // `chunk` starts with `:`.
    match prev {
        LineState::LineStart if chunk.first() == Some(&b':') => LineState::InComment,
        LineState::LineStart => LineState::InData,
        LineState::InComment | LineState::InData => prev,
    }
}

/// Scans `bytes` starting in [`LineState::LineStart`], stopping at the first data byte.
///
/// Returns `None` as soon as a non-comment, non-terminator byte begins a line so the caller can
/// compute the ending state from the tail without scanning the rest of a large data payload.
fn scan_lines(bytes: &[u8]) -> Option<LineState> {
    let mut state = LineState::LineStart;
    for &byte in bytes {
        match byte {
            b'\r' | b'\n' => state = LineState::LineStart,
            b':' if state == LineState::LineStart => state = LineState::InComment,
            _ if state == LineState::LineStart => return None,
            _ => {}
        }
    }
    Some(state)
}

/// Whether the response head denotes a `200 text/event-stream` SSE response.
///
/// Uses the first `Content-Type` header line, compared case-insensitively on the media type
/// essence before any `;` parameter, working directly on bytes so non-UTF-8 parameter bytes do
/// not hide a valid SSE essence.
pub(super) fn is_sse(parts: &http::response::Parts) -> bool {
    if parts.status != StatusCode::OK {
        return false;
    }
    let Some(value) = parts.headers.get(CONTENT_TYPE) else {
        return false;
    };
    crate::media_essence(value).eq_ignore_ascii_case(b"text/event-stream")
}

/// Whether an SSE response is plaintext or uses a non-`identity` content coding (RFC 9110 §8.4).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Encoding {
    /// No `Content-Encoding`, or only `identity`: comment detection and SSE error frames apply.
    Plain,
    /// Non-`identity` coding: comment detection is skipped and mid-stream failures abort.
    Encoded,
}

impl Encoding {
    /// Classifies all `Content-Encoding` field lines (RFC 9110 §8.4).
    pub(super) fn of(headers: &HeaderMap) -> Self {
        if crate::header_tokens(headers, CONTENT_ENCODING)
            .any(|coding| !coding.eq_ignore_ascii_case(b"identity"))
        {
            Self::Encoded
        } else {
            Self::Plain
        }
    }
}

/// Returns the prefix to trim if `chunk` ends the SSE header hold, or `None` to discard it.
pub(super) fn classify_prime(
    chunk: &[u8],
    encoding: Encoding,
    tracker: &mut LineTracker,
) -> Option<usize> {
    if chunk.is_empty() {
        return None;
    }
    match encoding {
        Encoding::Encoded => Some(0),
        Encoding::Plain => match tracker.classify(chunk) {
            ChunkKind::KeepAlive => None,
            ChunkKind::Data { trim_prefix } => Some(trim_prefix),
        },
    }
}
