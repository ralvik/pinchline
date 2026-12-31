//! The public script types: what one connection of the mock does, step by step.

use std::sync::Arc;
use std::time::Duration;

use tokio::sync::Notify;

/// How the mock decides how many request body bytes to read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BodyLen {
    /// Exactly this many bytes.
    Exact(usize),
    /// The `content-length` of the head read last; no header means an empty body.
    FromContentLength,
    /// A complete chunked body, trailers included, recorded as it was on the wire.
    Chunked,
}

/// How the mock closes a connection itself.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CloseHow {
    /// Normal close: `FIN`.
    Fin,
    /// Abortive close: zero linger, so the peer sees a reset.
    Reset,
}

/// One action of a connection script. Steps run in order, one task per connection.
#[derive(Clone, Debug)]
pub enum Step {
    /// Read up to and including the blank line, recording the exact bytes.
    ReadHead,
    /// Read a request body, recording the exact bytes as they arrived.
    ReadBody(BodyLen),
    /// Status line, headers and the final blank line.
    Head {
        /// Status code; the reason phrase is chosen by the mock.
        status: u16,
        /// Header lines, written as given.
        headers: Vec<(String, String)>,
    },
    /// `200` with `content-type: text/event-stream; charset=utf-8` and chunked framing.
    SseHead,
    /// Raw bytes, for responses framed by `content-length`.
    Body(Vec<u8>),
    /// One well-formed HTTP chunk.
    Chunk(Vec<u8>),
    /// Arbitrary bytes, possibly ending mid-line or mid-chunk.
    Raw(Vec<u8>),
    /// The terminating `0\r\n\r\n` of a chunked body.
    EndChunks,
    /// A chunk carrying the SSE comment `: ping`.
    Ping,
    /// Wait until the notify is triggered; a notification sent earlier is not lost.
    WaitFor(Arc<Notify>),
    /// Do nothing more and wait for the other side to close.
    Hold,
    /// Stop reading from the socket for good (the kernel buffer fills up).
    ///
    /// Put it first in the script: a connection reads from the moment it is accepted, and
    /// whatever the mock read before this step is gone from the kernel buffer.
    NeverRead,
    /// Close the connection from the mock side; later steps do not run.
    Close(CloseHow),
    /// `total` payload bytes in chunks of `chunk` bytes, `per_second` chunks per second.
    ///
    /// `per_second == 0` means no pacing. The terminating chunk is not written.
    Emit {
        /// Payload bytes over the whole flow.
        total: usize,
        /// Payload bytes per chunk; the last chunk carries the remainder.
        chunk: usize,
        /// Chunks per second.
        per_second: u32,
    },
    /// `total` raw bytes of the test pattern (`pattern(0, total)`), written `chunk` bytes at a
    /// time, `per_second` writes per second, for a response whose head declared
    /// `content-length`.
    ///
    /// `per_second == 0` means no pacing. The bytes come from one fixed buffer of `chunk` bytes
    /// plus a pattern period, reused for every write: nothing proportional to `total` is ever
    /// allocated, so a test that measures memory sees the proxy's, not the mock's.
    EmitRaw {
        /// Bytes over the whole flow.
        total: usize,
        /// Bytes per write; the last write carries the remainder.
        chunk: usize,
        /// Writes per second.
        per_second: u32,
    },
    /// `count` SSE comment chunks (`: ping\n\n`), paced by `interval`.
    ///
    /// The first chunk is written immediately; `Duration::ZERO` means no pacing. The
    /// terminating chunk is not written.
    EmitPings {
        /// Number of ping chunks to emit.
        count: usize,
        /// Spacing between consecutive chunks.
        interval: Duration,
    },
}

impl Step {
    /// A [`Step::Head`] with `headers` written as given, in order.
    pub fn head(status: u16, headers: &[(&str, &str)]) -> Step {
        Step::Head {
            status,
            headers: headers
                .iter()
                .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
                .collect(),
        }
    }

    /// A whole response framed by `content-length`: the head with the length of `body` added
    /// after `headers`, then the body.
    pub fn response(status: u16, headers: &[(&str, &str)], body: &[u8]) -> Vec<Step> {
        let length = body.len().to_string();
        let mut all = headers.to_vec();
        all.push(("content-length", &length));
        vec![Step::head(status, &all), Step::Body(body.to_vec())]
    }
}

/// The script prefix that reads a whole request: the head, then a body framed by
/// `content-length`.
pub fn read_request() -> Vec<Step> {
    vec![Step::ReadHead, Step::ReadBody(BodyLen::FromContentLength)]
}

/// Reads the whole request, then runs `tail`.
pub fn read_then(tail: Vec<Step>) -> Vec<Step> {
    let mut steps = read_request();
    steps.extend(tail);
    steps
}

/// The request a [`Mock::start_by_request`](super::Mock::start_by_request) script is chosen
/// from: the head and the `content-length` body the mock has read, before it answers.
#[derive(Clone, Debug)]
pub struct Request {
    pub(super) head: Vec<u8>,
    pub(super) body: Vec<u8>,
}

impl Request {
    /// The request line, for example `POST /v1/completions HTTP/1.1`.
    pub fn request_line(&self) -> &str {
        std::str::from_utf8(&self.head)
            .ok()
            .and_then(|head| head.split("\r\n").next())
            .unwrap_or_default()
    }

    /// The method, for example `POST`.
    pub fn method(&self) -> &str {
        self.request_line().split(' ').next().unwrap_or_default()
    }

    /// The request target as sent, query included, for example `/v1/completions`.
    pub fn path(&self) -> &str {
        self.request_line().split(' ').nth(1).unwrap_or_default()
    }

    /// The body, empty for a request without one.
    pub fn body(&self) -> &[u8] {
        &self.body
    }

    /// Whether the body holds `needle`, as UTF-8 text.
    pub fn body_contains(&self, needle: &str) -> bool {
        let needle = needle.as_bytes();
        !needle.is_empty()
            && self
                .body
                .windows(needle.len())
                .any(|window| window == needle)
    }
}
