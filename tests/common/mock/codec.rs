//! The HTTP head and body codec of the mock: reading a request out of the inbox, and the
//! reason phrase of a response.

use super::super::{SizePadding, find, parse_chunk_size};
use super::BodyLen;
use super::conn::ConnShared;
use super::exec::ScriptEnd;

fn header_value<'a>(head: &'a [u8], name: &str) -> Option<&'a str> {
    head.split(|byte| *byte == b'\n').find_map(|line| {
        let line = std::str::from_utf8(line).ok()?.trim_end_matches('\r');
        let (key, value) = line.split_once(':')?;
        key.trim().eq_ignore_ascii_case(name).then(|| value.trim())
    })
}

pub(super) fn reason(status: u16) -> &'static str {
    match status {
        200 => "OK",
        204 => "No Content",
        400 => "Bad Request",
        404 => "Not Found",
        413 => "Payload Too Large",
        500 => "Internal Server Error",
        502 => "Bad Gateway",
        503 => "Service Unavailable",
        504 => "Gateway Timeout",
        _ => "Status",
    }
}

pub(super) async fn read_head(conn: &ConnShared) -> Result<Vec<u8>, ScriptEnd> {
    conn.wait(|state| {
        if let Some(pos) = find(&state.inbox, b"\r\n\r\n") {
            return Some(Ok(state.inbox.drain(..pos + 4).collect()));
        }
        state.closed.map(|_| Err(ScriptEnd::PeerClosed))
    })
    .await
}

pub(super) async fn read_body(
    conn: &ConnShared,
    len: BodyLen,
    last_head: &[u8],
) -> Result<Vec<u8>, ScriptEnd> {
    let exact = match len {
        BodyLen::Exact(n) => Some(n),
        BodyLen::FromContentLength => Some(
            header_value(last_head, "content-length")
                .and_then(|value| value.parse().ok())
                .unwrap_or(0),
        ),
        BodyLen::Chunked => None,
    };
    conn.wait(|state| {
        let needed = match exact {
            Some(n) => (state.inbox.len() >= n).then_some(n),
            None => match chunked_len(&state.inbox) {
                Ok(found) => found,
                Err(end) => return Some(Err(end)),
            },
        };
        match needed {
            Some(n) => Some(Ok(state.inbox.drain(..n).collect())),
            None => state.closed.map(|_| Err(ScriptEnd::PeerClosed)),
        }
    })
    .await
}

/// Length of the complete chunked body at the start of `buf`; `Ok(None)` while incomplete.
fn chunked_len(buf: &[u8]) -> Result<Option<usize>, ScriptEnd> {
    let mut pos = 0;
    loop {
        let Some(line_len) = find(&buf[pos..], b"\r\n") else {
            return Ok(None);
        };
        let size = parse_chunk_size(&buf[pos..pos + line_len], SizePadding::Trimmed)
            .map_err(|_ignored| ScriptEnd::Malformed)?
            .map_err(|_ignored| ScriptEnd::Malformed)?;
        pos += line_len + 2;
        if size == 0 {
            // Trailer lines, ended by an empty line.
            loop {
                let Some(trailer_len) = find(&buf[pos..], b"\r\n") else {
                    return Ok(None);
                };
                pos += trailer_len + 2;
                if trailer_len == 0 {
                    return Ok(Some(pos));
                }
            }
        }
        pos += size + 2;
        if buf.len() < pos {
            return Ok(None);
        }
    }
}
