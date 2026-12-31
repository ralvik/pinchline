//! Request builders, whole-message readers and cut-connection checks over the raw client, and
//! the chunk-size line parser shared by the client, the mock and the suites.

use std::io;
use std::num::ParseIntError;
use std::str::Utf8Error;

use super::{Head, RawClient, TestResult};

/// Period of [`pattern`]: a prime, so that no chunk size of a test is a multiple of it and a
/// chunk written at the wrong offset never lines up by accident.
pub const PATTERN_PERIOD: usize = 251;

/// Byte `offset + i` of the endless test pattern, for `i` in `0..len`: every byte value but the
/// last five, so any re-encoding or misplaced slice of a body shows.
pub fn pattern(offset: usize, len: usize) -> Vec<u8> {
    (offset..offset + len).map(pattern_byte).collect()
}

/// Byte `at` of [`pattern`].
pub fn pattern_byte(at: usize) -> u8 {
    u8::try_from(at % PATTERN_PERIOD).expect("a value below 251 fits in a byte")
}

/// Index in `bytes` of the first byte that differs from the pattern starting at `offset`.
///
/// Byte-for-byte, without building the expected copy, so a body of tens of MiB costs no extra
/// memory.
pub fn pattern_mismatch(offset: usize, bytes: &[u8]) -> Option<usize> {
    bytes
        .iter()
        .enumerate()
        .position(|(i, byte)| *byte != pattern_byte(offset + i))
}

/// Whether [`parse_chunk_size`] accepts whitespace around the size.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SizePadding {
    /// Whitespace around the size is ignored.
    Trimmed,
    /// Whitespace around the size makes it invalid.
    Rejected,
}

/// The size announced by a chunk-size line given without its CRLF; an extension after `;` is
/// ignored.
///
/// # Errors
/// The outer error is a line that is not UTF-8, the inner one a size that is not hexadecimal.
pub fn parse_chunk_size(
    line: &[u8],
    padding: SizePadding,
) -> Result<Result<usize, ParseIntError>, Utf8Error> {
    let text = std::str::from_utf8(line)?;
    let size = text.split(';').next().unwrap_or_default();
    let size = match padding {
        SizePadding::Trimmed => size.trim(),
        SizePadding::Rejected => size,
    };
    Ok(usize::from_str_radix(size, 16))
}

/// Reads a `content-length`-framed response from `client`.
///
/// # Errors
/// The head or the body could not be read.
pub async fn read_fixed(client: &mut RawClient) -> io::Result<(Head, Vec<u8>)> {
    let head = client.read_head().await?;
    let body = client.read_body_content_length(&head).await?;
    Ok((head, body))
}

/// Reads every chunk of a chunked body up to and including the terminating chunk.
///
/// # Errors
/// The stream ended without the terminating chunk, or a read failed.
pub async fn read_all_chunks(client: &mut RawClient) -> io::Result<Vec<u8>> {
    let mut out = Vec::new();
    while let Some(chunk) = client.read_chunk().await? {
        out.extend_from_slice(&chunk);
    }
    Ok(out)
}

/// `POST /v1/x` with `body`, the one request shape most tests send.
pub fn post_x(body: &[u8]) -> Vec<u8> {
    RawClient::request("POST", "/v1/x", &[("host", "p")], Some(body))
}

/// Request line and header lines of a request head as the mock recorded it: names lowercased.
///
/// # Errors
/// The head is not UTF-8, is empty, or has a header line without a colon.
pub fn request_line_and_headers(head: &[u8]) -> TestResult<(String, Vec<(String, String)>)> {
    let text = std::str::from_utf8(head)?;
    let mut lines = text.trim_end_matches("\r\n").split("\r\n");
    let request_line = lines.next().ok_or("empty request head")?.to_owned();
    let headers = lines
        .map(|line| {
            let (name, value) = line.split_once(':').ok_or("header line without a colon")?;
            Ok((name.trim().to_ascii_lowercase(), value.trim().to_owned()))
        })
        .collect::<TestResult<Vec<_>>>()?;
    Ok((request_line, headers))
}

/// Every value of the header `name` (lowercase) in `headers`, in order.
pub fn header_values<'a>(headers: &'a [(String, String)], name: &str) -> Vec<&'a str> {
    headers
        .iter()
        .filter(|(key, _)| key == name)
        .map(|(_, value)| value.as_str())
        .collect()
}

/// Whether `kind` is how a client read sees a connection cut short: a `FIN` inside a message
/// ([`io::ErrorKind::UnexpectedEof`]) or a reset.
///
/// A read timeout, or invalid framing (`InvalidData`), is not a cut: the first is a hang and the
/// second is garbage on the wire.
pub fn is_cut(kind: io::ErrorKind) -> bool {
    matches!(
        kind,
        io::ErrorKind::UnexpectedEof | io::ErrorKind::ConnectionReset
    )
}

/// Asserts that `result` of [`RawClient::read_chunk`] is a connection cut short: neither the
/// terminating chunk, nor more data, nor a client timeout, nor invalid framing.
///
/// # Errors
/// `result` is anything but an error of a cut connection (see [`is_cut`]).
pub fn assert_chunk_cut(result: io::Result<Option<Vec<u8>>>, context: &str) -> TestResult {
    match result {
        Ok(None) => Err(format!("{context}: ended with the terminating chunk").into()),
        Ok(Some(data)) => Err(format!("{context}: unexpected chunk: {data:?}").into()),
        Err(error) if is_cut(error.kind()) => Ok(()),
        Err(error) => Err(format!("{context}: not a cut connection: {error}").into()),
    }
}
