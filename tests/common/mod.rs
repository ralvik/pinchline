#![allow(
    clippy::allow_attributes,
    reason = "each integration test crate uses a different subset of the shared helpers"
)]
#![allow(
    dead_code,
    reason = "each integration test crate uses a different subset of the shared helpers"
)]
//! Test environment shared by the integration and chaos suites: a scriptable mock engine on a raw
//! `TcpListener`, a raw HTTP client, the proxy handle, configuration builder, wire helpers, the
//! gated stream and the environment skip helper.
//!
//! The mock and the raw client are plain tokio and socket2 code; they never touch the
//! `pinchline` crate, so a bug in the proxy cannot hide a bug in the mock. The mock is raw rather
//! than hyper-based because it must do what hyper refuses to do: stop reading, write half a line,
//! reset the connection, and tell a `FIN` from a reset after the fact.
//!
//! Test code, not production code: `expect` with a message is used where a failure can only
//! mean a broken test environment.

mod capture;
mod client;
#[path = "../../src/test_support/closed_port.rs"]
mod closed_port;
mod config;
mod mock;
mod proxy;
pub mod skip;
mod sse;
mod wire;

#[allow(
    unused_imports,
    reason = "each integration test crate uses a different subset of the re-exports"
)]
pub use capture::*;
#[allow(
    unused_imports,
    reason = "each integration test crate uses a different subset of the re-exports"
)]
pub use client::*;
#[allow(
    unused_imports,
    reason = "each integration test crate uses a different subset of the re-exports"
)]
pub use closed_port::*;
#[allow(
    unused_imports,
    reason = "each integration test crate uses a different subset of the re-exports"
)]
pub use config::*;
#[allow(
    unused_imports,
    reason = "each integration test crate uses a different subset of the re-exports"
)]
pub use mock::*;
#[allow(
    unused_imports,
    reason = "each integration test crate uses a different subset of the re-exports"
)]
pub use proxy::*;
#[allow(
    unused_imports,
    reason = "each integration test crate uses a different subset of the re-exports"
)]
pub use sse::*;
#[allow(
    unused_imports,
    reason = "each integration test crate uses a different subset of the re-exports"
)]
pub use wire::*;

use std::time::Duration;

/// Result type of a test body: any error fails the test with its message.
///
/// `TestResult<T>` is for helpers that return a value.
pub type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

/// Outer bound for every read of the raw client: tells "never" from "late", nothing more.
pub const IO_TIMEOUT: Duration = Duration::from_secs(5);

fn find(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack
        .windows(needle.len())
        .position(|window| window == needle)
}

/// One HTTP chunk: hex size, CRLF, payload, CRLF.
fn encode_chunk(data: &[u8]) -> Vec<u8> {
    let mut out = format!("{:x}\r\n", data.len()).into_bytes();
    out.extend_from_slice(data);
    out.extend_from_slice(b"\r\n");
    out
}
