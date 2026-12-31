//! Integration tests of the pass-through.
//!
//! An in-process proxy on port 0, a scriptable mock engine and a raw client, all on one
//! current-thread runtime, so a counter read after an observed event cannot race the proxy's own
//! drops. Time is never paused and nothing sleeps: every wait is an event under a generous
//! timeout, except where `early_answer` watches for an answer that must not come. Every forwarded
//! body is compared byte for byte.

mod admission;
#[path = "../common/mod.rs"]
mod common;
mod early_413;
mod early_answer;
mod headers;
mod relay;
mod request_body;
mod retry;
mod slow_reader;
mod upstream_failures;

use std::sync::Arc;

use common::{
    Head, Mock, ProxyHandle, RawClient, Step, TestResult, proxy_toml, read_then, start_proxy,
};
use tokio::sync::Notify;

/// Large enough for every body of these tests, far below the global budget.
const MAX_BODY: u64 = 16 * 1024 * 1024;
/// Request body that cannot fit in the kernel buffers between proxy and mock.
const BIG_BODY: usize = 8 * 1024 * 1024;
/// `SO_RCVBUF` of the mock listener in the blocked-write tests.
const SMALL_RECV: u32 = 4096;
/// The hop-by-hop names, lowercase.
const HOP_BY_HOP: [&str; 9] = [
    "connection",
    "keep-alive",
    "proxy-connection",
    "proxy-authenticate",
    "proxy-authorization",
    "te",
    "trailer",
    "transfer-encoding",
    "upgrade",
];

// ---------------------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------------------

/// A bodiless request for `/v1/models`, with `method` `GET` or `HEAD`.
fn models_request(method: &str) -> Vec<u8> {
    RawClient::request(method, "/v1/models", &[("host", "p")], None)
}

/// Deterministic valid JSON with non-ASCII text and escapes, so the probe accepts it.
fn json_body(padding: usize) -> Vec<u8> {
    // The quotes are escaped for JSON: a bare one would end the string, and a body declared
    // `application/json` that fails the probe is a `400 invalid_json`.
    let pad = r#"è\n \"x\" "#.repeat(padding);
    format!(r#"{{"model":"m",  "messages":[{{"role":"user","content":"{pad}"}}] , "n":1 }}"#)
        .into_bytes()
}

async fn proxy_for(mock: &Mock, max_body: u64) -> ProxyHandle {
    start_proxy(&proxy_toml(&[mock.addr()], max_body)).await
}

fn early_413_body() -> Vec<u8> {
    br#"{"error":{"message":"too large for the engine","type":"invalid_request_error","param":null,"code":"engine_413"}}"#
        .to_vec()
}

fn big_request() -> Vec<u8> {
    let mut body = br#"{"model":"m","prompt":""#.to_vec();
    body.resize(BIG_BODY, b'a');
    RawClient::request("POST", "/v1/completions", &[("host", "p")], Some(&body))
}

/// The body every gated connection answers with once its gate opens.
const GATED_BODY: &[u8] = b"gated";

/// A mock whose connections `0..count` read the request, wait for their own gate, then answer
/// `200` with [`GATED_BODY`]; later connections run `rest(idx)`.
///
/// One gate per connection: a release given before the connection reaches its gate is kept, so
/// releasing never races the proxy's dispatch.
struct Gated {
    mock: Mock,
    gates: Vec<Arc<Notify>>,
}

impl Gated {
    fn start(count: usize, rest: fn(usize) -> Vec<Step>) -> Self {
        let gates: Vec<Arc<Notify>> = (0..count).map(|_| Arc::new(Notify::new())).collect();
        let script_gates = gates.clone();
        let mock = Mock::start(move |idx| match script_gates.get(idx) {
            Some(gate) => {
                let mut tail = vec![Step::WaitFor(Arc::clone(gate))];
                tail.extend(Step::response(200, &[], GATED_BODY));
                read_then(tail)
            }
            None => rest(idx),
        });
        Self { mock, gates }
    }

    /// Opens every gate, including those of connections not accepted yet.
    fn release_all(&self) {
        for gate in &self.gates {
            gate.notify_one();
        }
    }
}

/// A script that answers `200` with `answered` at once.
fn answered(_idx: usize) -> Vec<Step> {
    read_then(Step::response(200, &[], b"answered"))
}

/// A script that reads the request and never answers.
fn held_forever(_idx: usize) -> Vec<Step> {
    read_then(vec![Step::Hold])
}

/// Reads a `content-length`-framed response.
async fn read_response(client: &mut RawClient) -> TestResult<(Head, Vec<u8>)> {
    let head = client.read_head().await?;
    let body = client.read_body_content_length(&head).await?;
    Ok((head, body))
}

/// Checks a shed: `503 server_overloaded` with a `Retry-After` of 1 to 3 seconds.
fn assert_overloaded(head: &Head, body: &[u8], what: &str) -> TestResult {
    assert_eq!(head.status, 503, "{what}: status");
    let retry_after: u32 = head
        .header("retry-after")
        .ok_or_else(|| format!("{what}: a shed carries Retry-After"))?
        .parse()?;
    assert!(
        (1..=3).contains(&retry_after),
        "{what}: Retry-After is 1, 2 or 3 seconds, got {retry_after}"
    );
    assert_eq!(
        body,
        common::error_body(pinchline::reply::Error::ServerOverloaded),
        "{what}: body"
    );
    Ok(())
}
