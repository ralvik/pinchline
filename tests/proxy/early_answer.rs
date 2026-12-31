//! Answers given before the request body is read, as clients that are still sending see them.
//!
//! The client is raw: most tests write a whole body before they read a byte, as simple clients do.
//! The kernel resets a connection closed with data unread, so a proxy that closes right after its
//! answer fails their writes, or replaces the `FIN` they expect by a reset. The proxy instead waits
//! a bounded time for the client to close: at most five seconds, one without a byte, or 64 MiB.
//!
//! One test sends bytes at a cadence and watches for an answer that must not come; the times in
//! the others only tell "never" from "late".

use std::io;
use std::net::SocketAddr;
use std::time::Duration;

use pinchline::metrics::Outcome;
use pinchline::reply;
use tokio::time::{Instant, timeout};

use crate::common::{
    ConfigBuilder, Mock, ProxyHandle, RawClient, TestResult, client_sending, error_body,
    eventually, post_x, read_fixed, start_proxy,
};
use crate::{BIG_BODY, MAX_BODY, answered, proxy_for};

/// `max_body_bytes` of the proxies that refuse a body for its size.
const LIMIT: u64 = 1024 * 1024;

/// A refused body: more than the kernel buffers between client and proxy take at first.
const REFUSED_BODY: usize = 16 * 1024 * 1024;

/// Bytes the client hands to one write.
const PIECE: usize = 64 * 1024;

/// Outer bound of a whole exchange, writes included, which the raw client does not bound: only
/// tells "never" from "late".
const EXCHANGE: Duration = Duration::from_secs(30);

/// Head of a `POST` that declares a body of `declared` bytes, with no body byte.
fn declared_head(path: &str, headers: &[(&str, &str)], declared: usize) -> Vec<u8> {
    let declared = declared.to_string();
    let mut all = vec![("host", "p"), ("content-length", declared.as_str())];
    all.extend_from_slice(headers);
    RawClient::request("POST", path, &all, None)
}

/// `head` followed by a body of `len` bytes.
fn with_body(mut head: Vec<u8>, len: usize) -> Vec<u8> {
    head.resize(head.len() + len, b'a');
    head
}

/// Fails unless the connection ends here with a `FIN`: no more bytes, and no reset.
async fn expect_fin(client: &mut RawClient) -> TestResult {
    match client.read_until_end().await {
        (rest, None) if rest.is_empty() => Ok(()),
        (rest, end) => Err(format!(
            "expected a FIN after the answer, got {} more bytes, then {end:?}",
            rest.len()
        )
        .into()),
    }
}

/// Reads the whole answer to a refused request, then its `FIN`.
async fn expect_answer(client: &mut RawClient, error: reply::Error) -> TestResult {
    let (head, body) = read_fixed(client)
        .await
        .map_err(|err| format!("the answer could not be read: {err}"))?;
    if head.status != error.status().as_u16() {
        return Err(format!("status {}, expected {}", head.status, error.status()).into());
    }
    if body != error_body(error) {
        return Err(format!("another body: {}", String::from_utf8_lossy(&body)).into());
    }
    expect_fin(client).await
}

/// Writes all of `request`, and only then reads the answer.
async fn write_then_read(proxy: SocketAddr, request: &[u8], error: reply::Error) -> TestResult {
    let mut client = RawClient::connect(proxy).await?;
    let mut sent = 0;
    for piece in request.chunks(PIECE) {
        client
            .send(piece)
            .await
            .map_err(|err| format!("a write failed after {sent} bytes: {err}"))?;
        sent += piece.len();
    }
    expect_answer(&mut client, error).await
}

/// The refused requests of `a_client_that_writes_its_whole_body_first_gets_every_early_answer`
/// that need nothing but [`LIMIT`], each with the answer it gets.
fn refused_requests() -> Vec<(&'static str, Vec<u8>, reply::Error)> {
    let chunk = vec![b'a'; PIECE];
    let chunks = vec![chunk.as_slice(); REFUSED_BODY / PIECE];
    let chunked = |encoding: &str| {
        RawClient::request(
            "POST",
            "/v1/x",
            &[("host", "p"), ("transfer-encoding", encoding)],
            None,
        )
    };
    let mut not_hex = chunked("chunked");
    not_hex.extend_from_slice(b"zz\r\n");
    vec![
        (
            "413, declared length",
            with_body(declared_head("/v1/x", &[], REFUSED_BODY), REFUSED_BODY),
            reply::Error::RequestTooLarge,
        ),
        (
            "413, chunked",
            RawClient::request_chunked("POST", "/v1/x", &[("host", "p")], &chunks),
            reply::Error::RequestTooLarge,
        ),
        (
            "404, path not allowed",
            with_body(declared_head("/nowhere", &[], REFUSED_BODY), REFUSED_BODY),
            reply::Error::PathNotAllowed,
        ),
        (
            "400, invalid path",
            with_body(
                declared_head("/v1/%2e%2e/x", &[], REFUSED_BODY),
                REFUSED_BODY,
            ),
            reply::Error::InvalidPath,
        ),
        (
            "400, unsupported transfer coding",
            with_body(chunked("gzip, chunked"), REFUSED_BODY),
            reply::Error::UnsupportedRequest,
        ),
        (
            "400, chunk size not hexadecimal",
            with_body(not_hex, REFUSED_BODY),
            reply::Error::InvalidBody,
        ),
        (
            "413, declared length, asking for an upgrade",
            with_body(
                declared_head(
                    "/v1/x",
                    &[("connection", "upgrade"), ("upgrade", "h2c")],
                    REFUSED_BODY,
                ),
                REFUSED_BODY,
            ),
            reply::Error::RequestTooLarge,
        ),
        (
            "400, CONNECT with a body",
            with_body(
                RawClient::request(
                    "CONNECT",
                    "engine:443",
                    &[
                        ("host", "engine:443"),
                        ("content-length", &REFUSED_BODY.to_string()),
                    ],
                    None,
                ),
                REFUSED_BODY,
            ),
            reply::Error::UnsupportedRequest,
        ),
    ]
}

// A client that writes its whole body before it reads gets every answer given without reading that
// body: no write fails, the answer is whole, and the connection ends with a `FIN`.
#[tokio::test]
async fn a_client_that_writes_its_whole_body_first_gets_every_early_answer() -> TestResult {
    let mock = Mock::start(answered);
    let limited = proxy_for(&mock, LIMIT).await;
    // The test holds the whole budget, so the first body byte is refused.
    let full = start_proxy(
        &ConfigBuilder::new()
            .default_pool("main")
            .pool("main", &[], &[mock.addr()])
            .max_body_bytes(MAX_BODY)
            .budget_bytes(MAX_BODY)
            .build(),
    )
    .await;
    let _held = full
        .budget()
        .try_reserve(MAX_BODY)
        .ok_or("the budget of an idle proxy is free")?;

    let mut cases: Vec<_> = refused_requests()
        .into_iter()
        .map(|(what, request, error)| (what, limited.addr(), request, error))
        .collect();
    cases.push((
        "503, body budget exhausted",
        full.addr(),
        with_body(declared_head("/v1/x", &[], BIG_BODY), BIG_BODY),
        reply::Error::BodyBudgetExhausted,
    ));

    // Every case runs, so that a failure names all the answers that are lost.
    let mut failures = Vec::new();
    for (what, proxy, request, error) in cases {
        let ended = match timeout(EXCHANGE, write_then_read(proxy, &request, error)).await {
            Ok(ended) => ended,
            Err(_elapsed) => Err("the exchange hung".into()),
        };
        if let Err(err) = ended {
            failures.push(format!("{what}: {err}"));
        }
    }

    assert!(failures.is_empty(), "{}", failures.join("\n"));
    assert!(
        mock.connections().is_empty(),
        "a refused request must not reach the engine"
    );
    Ok(())
}

// The same for a body cut by its deadline: the client reads the head of the `408` while it still
// has most of the body to send, sends it, and then finds the rest of the answer.
#[tokio::test]
async fn a_client_still_sending_at_the_body_timeout_gets_the_408() -> TestResult {
    let mock = Mock::start(answered);
    let proxy = start_proxy(
        &ConfigBuilder::new()
            .default_pool("main")
            .pool("main", &[], &[mock.addr()])
            .max_body_bytes(MAX_BODY)
            .request_body(Duration::from_millis(200))
            .build(),
    )
    .await;
    let first = with_body(declared_head("/v1/x", &[], BIG_BODY), PIECE);
    let mut client = client_sending(&proxy, &first).await?;

    let head = client.read_head().await?;
    assert_eq!(head.status, 408);
    let rest = vec![b'a'; BIG_BODY - PIECE];
    timeout(EXCHANGE, client.send(&rest))
        .await
        .map_err(|_elapsed| "the rest of the body was never taken")?
        .map_err(|err| format!("a write failed after the head of the 408: {err}"))?;

    let body = client.read_body_content_length(&head).await?;
    assert_eq!(body, error_body(reply::Error::RequestTimeout));
    expect_fin(&mut client).await?;
    assert!(
        mock.connections().is_empty(),
        "a refused request must not reach the engine"
    );
    Ok(())
}

// The answer and the `FIN` come first and the wait for the client after them: a client that sends
// no body byte reads both while the proxy still holds the connection.
#[tokio::test]
async fn the_answer_and_fin_do_not_wait_for_the_body() -> TestResult {
    let mock = Mock::start(answered);
    let proxy = proxy_for(&mock, LIMIT).await;
    let mut client = client_sending(&proxy, &declared_head("/v1/x", &[], REFUSED_BODY)).await?;

    expect_answer(&mut client, reply::Error::RequestTooLarge).await?;

    assert_eq!(
        proxy.metrics().connections_active(),
        1,
        "the connection must still be open on the side of the proxy"
    );
    Ok(())
}

/// A proxy that serves one connection at a time in front of `mock`.
async fn one_connection_proxy(mock: &Mock) -> ProxyHandle {
    let toml = ConfigBuilder::new()
        .default_pool("main")
        .pool("main", &[], &[mock.addr()])
        .max_body_bytes(LIMIT)
        .max_connections(1)
        .build();
    start_proxy(&toml).await
}

// While it waits for the client to close, a connection counts toward `max_connections`, so a flood
// of refused uploads is held back like any other; everything else of its request is released.
#[tokio::test]
async fn a_lingering_connection_holds_its_permit_and_nothing_else() -> TestResult {
    /// How long the second client is watched for an answer that must not come.
    ///
    /// Longer than the second a silent client is given, so only the trickle keeps the first
    /// connection open; far shorter than the five seconds a client that keeps sending is given.
    const HELD: Duration = Duration::from_millis(1500);
    /// Shorter than the longest a proxy waits for a client that keeps sending.
    const SERVED_WITHIN: Duration = Duration::from_secs(4);

    let mock = Mock::start(answered);
    let proxy = one_connection_proxy(&mock).await;
    let mut first = client_sending(&proxy, &declared_head("/v1/x", &[], REFUSED_BODY)).await?;
    expect_answer(&mut first, reply::Error::RequestTooLarge).await?;
    let fin = Instant::now();

    // Read at once, not waited for: the request ended with its answer.
    let pools = proxy.pools();
    assert_eq!(pools.requests(Outcome::Rejected), 1, "already counted");
    assert_eq!(proxy.budget().used(), 0, "no body memory");
    assert_eq!(pools.in_flight(), 0, "no slot");
    assert_eq!(pools.light(), 0, "no light unit");
    assert_eq!(pools.queued(), 0, "no queue position");
    assert!(mock.connections().is_empty(), "no engine connection");
    assert_eq!(
        proxy.metrics().connections_active(),
        1,
        "the connection is still held"
    );

    // The kernel completes the handshake and takes the request; the proxy has not accepted it.
    let mut second = client_sending(&proxy, &post_x(b"{}")).await?;
    let early = timeout(HELD, async {
        tokio::select! {
            err = first.trickle() => format!("the first connection was cut: {err}"),
            read = second.read_some(1) => format!("the second client was answered: {read:?}"),
        }
    })
    .await;
    if let Ok(event) = early {
        return Err(format!("{event}, {:?} after the FIN", fin.elapsed()).into());
    }

    first.close().await?;
    let (head, body) = read_fixed(&mut second).await?;
    let served = fin.elapsed();
    assert_eq!(head.status, 200);
    assert_eq!(body, b"answered");
    assert!(
        served < SERVED_WITHIN,
        "served {served:?} after the FIN: the close of the first client did not free its permit"
    );
    Ok(())
}

// A client that never stops sending is cut once 64 MiB of its body were discarded.
#[tokio::test]
async fn an_endless_body_is_cut_at_the_byte_bound() -> TestResult {
    const BOUND: usize = 64 * 1024 * 1024;
    const DECLARED: usize = 1024 * 1024 * 1024;

    let mock = Mock::start(answered);
    let proxy = proxy_for(&mock, LIMIT).await;
    let mut client = client_sending(&proxy, &declared_head("/v1/x", &[], DECLARED)).await?;

    let piece = vec![b'a'; PIECE];
    let mut accepted = 0;
    let cut = timeout(EXCHANGE, async {
        while accepted < DECLARED {
            match client.send_some(&piece).await {
                Ok(n) => accepted += n,
                Err(err) => return Some(err),
            }
        }
        None
    })
    .await
    .map_err(|_elapsed| "the writes neither failed nor went on")?
    .ok_or("the whole declared body was accepted")?;

    assert!(
        matches!(
            cut.kind(),
            io::ErrorKind::ConnectionReset | io::ErrorKind::BrokenPipe
        ),
        "the connection must be cut, got {cut}"
    );
    assert!(
        accepted >= BOUND,
        "cut after {accepted} bytes, expected at least {BOUND}"
    );
    eventually("the connection is released", || {
        proxy.metrics().connections_active() == 0
    })
    .await?;
    Ok(())
}

// A body that is already whole when the answer is given is skipped, and the connection goes on.
#[tokio::test]
async fn a_small_unread_body_leaves_the_connection_usable() -> TestResult {
    let mock = Mock::start(answered);
    let proxy = proxy_for(&mock, LIMIT).await;
    let refused = RawClient::request("POST", "/nowhere", &[("host", "p")], Some(b"hello"));
    let mut client = client_sending(&proxy, &refused).await?;

    let (head, body) = read_fixed(&mut client).await?;
    assert_eq!(head.status, 404);
    assert_eq!(body, error_body(reply::Error::PathNotAllowed));

    client.send(&post_x(b"{}")).await?;
    let (head, body) = read_fixed(&mut client).await?;
    assert_eq!(head.status, 200, "the second request on the connection");
    assert_eq!(body, b"answered");
    Ok(())
}
