//! Integration tests of timeouts, SSE header hold and DNS resolution.
//!
//! Real loopback sockets on one current-thread runtime; time is never paused. Tests where a
//! deadline must fire let wall time elapse against a stalled mock. Tests that prove a shorter
//! deadline did not fire gate the mock on a `Notify` and leave at least a 10x margin before the
//! active deadline.

mod common;

use std::sync::Arc;
use std::time::Duration;

use common::{
    CloseHow, CloseKind, ConfigBuilder, IO_TIMEOUT, Mock, ProxyHandle, RawClient, Step, TestResult,
    assert_chunk_cut, chat_request, client_sending, counted_once, error_body, eventually, exchange,
    header_values, in_flight_drained, is_cut, post_x, proxy_toml, read_all_chunks, read_fixed,
    read_then, request_line_and_headers, start_proxy,
};
use pinchline::metrics::Outcome;
use pinchline::reply;
use pinchline::state::{EjectionReason, UpstreamState};
use tokio::sync::Notify;

/// Large enough for every body of these tests, far below the global budget.
const MAX_BODY: u64 = 16 * 1024 * 1024;

/// Single-pool default configuration pointing at `mock`, ready for timeout overrides.
fn config_for(mock: &Mock) -> ConfigBuilder {
    ConfigBuilder::new()
        .default_pool("main")
        .pool("main", &[], &[mock.addr()])
        .max_body_bytes(MAX_BODY)
}

async fn proxy_for(mock: &Mock) -> ProxyHandle {
    start_proxy(&proxy_toml(&[mock.addr()], MAX_BODY)).await
}

fn contains_bytes(haystack: &[u8], needle: &[u8]) -> bool {
    !needle.is_empty()
        && haystack
            .windows(needle.len())
            .any(|window| window == needle)
}

/// Asserts that the next chunk read fails because the proxy aborted the connection (neither clean
/// `0\r\n\r\n`, nor an SSE error frame, nor a hang).
async fn assert_chunked_aborted(client: &mut RawClient, context: &str) -> TestResult {
    assert_chunk_cut(client.read_chunk().await, context)
}

// Stalling mid-request-body hits `request_body`, returning 408 `request_timeout` with `Connection:
// close`, outcome `Rejected`, budget released, and no upstream connection.
#[tokio::test]
async fn request_body_timeout_returns_408_closes_connection_and_releases_budget() -> TestResult {
    let mock = Mock::start(|_| vec![Step::Hold]);
    let toml = config_for(&mock)
        .request_body(Duration::from_millis(200))
        .build();
    let proxy = start_proxy(&toml).await;
    let budget = proxy.budget();

    let mut request = RawClient::request(
        "POST",
        "/v1/chat/completions",
        &[("host", "p"), ("content-length", "1000")],
        None,
    );
    request.extend_from_slice(b"0123456789");
    let mut client = client_sending(&proxy, &request).await?;
    eventually("budget reserved for partial body", || budget.used() > 0).await?;

    let (head, body) = read_fixed(&mut client).await?;
    assert_eq!(head.status, 408);
    assert_eq!(head.header("connection"), Some("close"));
    assert_eq!(body, error_body(reply::Error::RequestTimeout));
    let (extra, end) = client.read_until_end().await;
    assert!(extra.is_empty(), "no bytes after the 408 body");
    assert!(
        end.is_none_or(is_cut),
        "the proxy must close the connection after 408 by a FIN or a reset, got {end:?}"
    );

    counted_once(&proxy, Outcome::Rejected).await?;
    in_flight_drained(&proxy).await?;
    assert_eq!(budget.used(), 0, "body budget must return to zero");
    assert!(
        mock.connections().is_empty(),
        "a timed-out request must never reach the upstream"
    );
    Ok(())
}

// A DNS hostname is resolved and the request is relayed to the engine it names. Whether `localhost`
// resolves `::1` first depends on the host, so this does not prove the fallthrough across
// addresses; the `dial_all_*` unit tests in `src/upstream/tests/connect.rs` do.
#[tokio::test]
async fn connect_resolves_hostname_and_relays() -> TestResult {
    let request_body = br#"{"model":"m","messages":[]}"#;
    let response_body = b"hello via localhost";
    let steps = read_then(Step::response(
        200,
        &[("content-type", "application/json")],
        response_body,
    ));
    let mock = Mock::start(move |_| steps.clone());
    let url = format!("http://localhost:{}", mock.addr().port());
    let toml = ConfigBuilder::new()
        .default_pool("main")
        .pool_urls("main", &[], &[url.as_str()])
        .max_body_bytes(MAX_BODY)
        .build();
    let proxy = start_proxy(&toml).await;

    let (head, body) = exchange(&proxy, &post_x(request_body)).await?;

    assert_eq!(head.status, 200);
    assert_eq!(body, response_body);
    let record = &mock.connections()[0];
    assert_eq!(record.request_body, request_body);
    let headers = request_line_and_headers(&record.request_head)?.1;
    let authority = format!("localhost:{}", mock.addr().port());
    assert_eq!(header_values(&headers, "host"), [authority.as_str()]);
    counted_once(&proxy, Outcome::Completed).await?;
    in_flight_drained(&proxy).await?;
    Ok(())
}

// A connect attempt whose SYN stalls past `timeouts.connect` fails with 502 `upstream_unavailable`
// and outcome `UpstreamConnectFailed`. Linux only: on macOS a full accept queue answers the next
// SYN with a reset instead of dropping it, so the filler connect fails with `ECONNRESET` (20 of 20
// runs) and no connect ever stalls.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn connect_timeout_on_stalled_syn_returns_502_upstream_unavailable() -> TestResult {
    use std::net::{Ipv4Addr, SocketAddr};

    use tokio::net::{TcpSocket, TcpStream};
    use tokio::time::{Instant, timeout};

    let socket = TcpSocket::new_v4()?;
    socket.bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)))?;
    // Backlog of 1 with no `accept()` calls: once the accept queue fills, Linux drops further
    // SYNs silently so new `connect()` attempts stall instead of failing with `ECONNREFUSED`.
    let listener = socket.listen(1)?;
    let addr = listener.local_addr()?;

    let mut fillers = Vec::new();
    let mut stalled = false;
    for _ in 0..16 {
        match timeout(Duration::from_millis(50), TcpStream::connect(addr)).await {
            Ok(Ok(stream)) => fillers.push(stream),
            Ok(Err(err)) => {
                return Err(format!("filler connect failed instead of stalling: {err}").into());
            }
            Err(_elapsed) => {
                stalled = true;
                break;
            }
        }
    }
    assert!(
        stalled,
        "backlog did not stall within 16 unaccepted filler connections"
    );

    let toml = ConfigBuilder::new()
        .default_pool("main")
        .pool("main", &[], &[addr])
        .max_body_bytes(MAX_BODY)
        .connect_timeout(Duration::from_millis(150))
        .build();
    let proxy = start_proxy(&toml).await;

    let started = Instant::now();
    let (head, body) = exchange(&proxy, &post_x(b"{}")).await?;
    let elapsed = started.elapsed();

    assert_eq!(head.status, 502);
    assert_eq!(body, error_body(reply::Error::UpstreamUnavailable));
    assert!(
        (Duration::from_millis(100)..Duration::from_secs(2)).contains(&elapsed),
        "expected connect timeout near 150 ms, got {elapsed:?}"
    );
    counted_once(&proxy, Outcome::UpstreamConnectFailed).await?;
    in_flight_drained(&proxy).await?;

    drop(fillers);
    drop(listener);
    Ok(())
}

// A `stream: true` request whose response head is withheld past `ttft` gets 504 `upstream_timeout`,
// outcome `TtftTimeout`, and resets the upstream connection.
#[tokio::test]
async fn ttft_timeout_before_head_returns_504_and_resets_upstream() -> TestResult {
    let steps = read_then(vec![Step::Hold]);
    let mock = Mock::start(move |_| steps.clone());
    let toml = config_for(&mock).ttft(Duration::from_millis(200)).build();
    let proxy = start_proxy(&toml).await;

    let (head, body) = exchange(&proxy, &chat_request(true)).await?;

    assert_eq!(head.status, 504);
    assert_eq!(body, error_body(reply::Error::UpstreamTimeout));
    assert_eq!(proxy.upstream_view(mock.addr())?.ttft().count(), 0);
    counted_once(&proxy, Outcome::TtftTimeout).await?;
    in_flight_drained(&proxy).await?;
    mock.wait_closed(0, IO_TIMEOUT).await?;
    assert_eq!(mock.close_kind(0).await, CloseKind::Reset);
    Ok(())
}

// Keep-alive comment pings (whole or split across chunks) during the SSE header hold never release
// the hold or observe TTFT; `ttft` expiry returns a clean JSON 504.
#[tokio::test]
async fn ttft_timeout_during_sse_header_hold_with_pings_returns_504() -> TestResult {
    let steps = read_then(vec![
        Step::SseHead,
        Step::Chunk(b": pi".to_vec()),
        Step::Chunk(b"ng\n".to_vec()),
        Step::EmitPings {
            count: 40,
            interval: Duration::from_millis(30),
        },
        Step::Hold,
    ]);
    let mock = Mock::start(move |_| steps.clone());
    let toml = config_for(&mock).ttft(Duration::from_millis(250)).build();
    let proxy = start_proxy(&toml).await;

    let (head, body) = exchange(&proxy, &chat_request(true)).await?;

    assert_eq!(head.status, 504);
    assert_eq!(head.header("content-type"), Some("application/json"));
    assert_eq!(body, error_body(reply::Error::UpstreamTimeout));
    assert_eq!(proxy.upstream_view(mock.addr())?.ttft().count(), 0);
    counted_once(&proxy, Outcome::TtftTimeout).await?;
    in_flight_drained(&proxy).await?;
    mock.wait_closed(0, IO_TIMEOUT).await?;
    assert_eq!(mock.close_kind(0).await, CloseKind::Reset);
    Ok(())
}

// Whole and split keep-alive comments during the header hold are discarded as whole lines, trimming
// the `\r\n` tail of a split comment before the first data.
#[tokio::test]
async fn sse_header_hold_discards_whole_and_split_pings() -> TestResult {
    let steps = read_then(vec![
        Step::SseHead,
        Step::Ping,
        Step::Chunk(b": pi".to_vec()),
        Step::Chunk(b"ng\r\ndata: first\n\n".to_vec()),
        Step::EndChunks,
    ]);
    let mock = Mock::start(move |_| steps.clone());
    let proxy = proxy_for(&mock).await;

    let mut client = client_sending(&proxy, &chat_request(true)).await?;
    let head = client.read_head().await?;
    let relayed = read_all_chunks(&mut client).await?;

    let expected = b"data: first\n\n";
    assert_eq!(head.status, 200);
    assert_eq!(relayed, expected);
    counted_once(&proxy, Outcome::Completed).await?;
    in_flight_drained(&proxy).await?;
    assert_eq!(proxy.upstream_view(mock.addr())?.ttft().count(), 1);
    assert_eq!(
        proxy.pools().response_bytes(),
        u64::try_from(expected.len())?
    );
    mock.wait_closed(0, IO_TIMEOUT).await?;
    assert_eq!(mock.close_kind(0).await, CloseKind::Fin);
    Ok(())
}

// `pinchline_ttft_seconds` is measured from dispatch to the first SSE data chunk. The mock paces
// four hold-phase pings 100 ms apart (the first at once), so the first data event leaves it at
// least 300 ms after the request arrived; the observed sum is bounded below only, since an upper
// bound on real time would be flaky.
#[tokio::test]
async fn ttft_is_measured_from_dispatch_through_the_proxy() -> TestResult {
    const HOLD: Duration = Duration::from_millis(300);
    let steps = read_then(vec![
        Step::SseHead,
        Step::EmitPings {
            count: 4,
            interval: Duration::from_millis(100),
        },
        Step::Chunk(b"data: first\n\n".to_vec()),
        Step::EndChunks,
    ]);
    let mock = Mock::start(move |_| steps.clone());
    let proxy = proxy_for(&mock).await;
    let count_before = proxy.upstream_view(mock.addr())?.ttft().count();
    let sum_before = proxy.upstream_view(mock.addr())?.ttft().sum();

    let mut client = client_sending(&proxy, &chat_request(true)).await?;
    let head = client.read_head().await?;
    let relayed = read_all_chunks(&mut client).await?;

    assert_eq!(head.status, 200);
    assert_eq!(relayed, b"data: first\n\n");
    counted_once(&proxy, Outcome::Completed).await?;
    in_flight_drained(&proxy).await?;
    assert_eq!(
        proxy.upstream_view(mock.addr())?.ttft().count() - count_before,
        1
    );
    let observed = proxy.upstream_view(mock.addr())?.ttft().sum() - sum_before;
    assert!(
        observed >= HOLD.as_secs_f64(),
        "ttft observed {observed} s, expected at least {} s from dispatch",
        HOLD.as_secs_f64()
    );
    mock.wait_closed(0, IO_TIMEOUT).await?;
    assert_eq!(mock.close_kind(0).await, CloseKind::Fin);
    Ok(())
}

// Comments arriving after the first data chunk are forwarded verbatim and counted in
// `response_bytes`.
#[tokio::test]
async fn sse_post_head_pings_are_forwarded_verbatim() -> TestResult {
    let steps = read_then(vec![
        Step::SseHead,
        Step::Chunk(b"data: first\n\n".to_vec()),
        Step::Chunk(b": after\n\n".to_vec()),
        Step::Chunk(b"data: second\n\n".to_vec()),
        Step::EndChunks,
    ]);
    let mock = Mock::start(move |_| steps.clone());
    let proxy = proxy_for(&mock).await;

    let mut client = client_sending(&proxy, &chat_request(true)).await?;
    let head = client.read_head().await?;
    let relayed = read_all_chunks(&mut client).await?;

    let expected = b"data: first\n\n: after\n\ndata: second\n\n";
    assert_eq!(head.status, 200);
    assert_eq!(relayed, expected);
    counted_once(&proxy, Outcome::Completed).await?;
    in_flight_drained(&proxy).await?;
    assert_eq!(proxy.upstream_view(mock.addr())?.ttft().count(), 1);
    assert_eq!(
        proxy.pools().response_bytes(),
        u64::try_from(expected.len())?
    );
    mock.wait_closed(0, IO_TIMEOUT).await?;
    assert_eq!(mock.close_kind(0).await, CloseKind::Fin);
    Ok(())
}

// An SSE chunked stream that ends after pings with no data chunk fails the header hold with JSON
// 502 `upstream_error` and resets the upstream connection.
#[tokio::test]
async fn sse_chunked_eof_after_ping_during_hold_returns_502() -> TestResult {
    let steps = read_then(vec![Step::SseHead, Step::Ping, Step::EndChunks, Step::Hold]);
    let mock = Mock::start(move |_| steps.clone());
    let proxy = proxy_for(&mock).await;

    let (head, body) = exchange(&proxy, &chat_request(true)).await?;

    assert_eq!(head.status, 502);
    assert_eq!(head.header("content-type"), Some("application/json"));
    assert_eq!(body, error_body(reply::Error::UpstreamError));
    assert_eq!(proxy.upstream_view(mock.addr())?.ttft().count(), 0);
    counted_once(&proxy, Outcome::UpstreamError).await?;
    in_flight_drained(&proxy).await?;
    mock.wait_closed(0, IO_TIMEOUT).await?;
    assert_eq!(mock.close_kind(0).await, CloseKind::Reset);
    Ok(())
}

// An SSE response with `Content-Length: 0` fails the header hold with JSON 502 `upstream_error` and
// resets the upstream connection.
#[tokio::test]
async fn sse_empty_content_length_during_hold_returns_502() -> TestResult {
    let steps = read_then(vec![
        Step::head(
            200,
            &[
                ("content-type", "text/event-stream; charset=utf-8"),
                ("content-length", "0"),
            ],
        ),
        Step::Hold,
    ]);
    let mock = Mock::start(move |_| steps.clone());
    let proxy = proxy_for(&mock).await;

    let (head, body) = exchange(&proxy, &chat_request(true)).await?;

    assert_eq!(head.status, 502);
    assert_eq!(head.header("content-type"), Some("application/json"));
    assert_eq!(body, error_body(reply::Error::UpstreamError));
    assert_eq!(proxy.upstream_view(mock.addr())?.ttft().count(), 0);
    counted_once(&proxy, Outcome::UpstreamError).await?;
    in_flight_drained(&proxy).await?;
    mock.wait_closed(0, IO_TIMEOUT).await?;
    assert_eq!(mock.close_kind(0).await, CloseKind::Reset);
    Ok(())
}

// An SSE response carrying `Content-Length` has that header stripped and is relayed chunked, so a
// mid-stream SSE error frame terminates cleanly with zero length mismatch.
#[tokio::test]
async fn sse_with_content_length_strips_header_and_relays_chunked() -> TestResult {
    let release = Arc::new(Notify::new());
    let steps = read_then(vec![
        Step::head(
            200,
            &[
                ("content-type", "text/event-stream; charset=utf-8"),
                ("content-length", "100"),
            ],
        ),
        Step::Body(b"data: hi\n\n".to_vec()),
        Step::WaitFor(Arc::clone(&release)),
        Step::Close(CloseHow::Reset),
    ]);
    let mock = Mock::start(move |_| steps.clone());
    let proxy = proxy_for(&mock).await;

    let mut client = client_sending(&proxy, &chat_request(true)).await?;
    let head = client.read_head().await?;
    assert_eq!(head.status, 200);
    assert_eq!(
        head.header("content-length"),
        None,
        "Content-Length must be stripped on SSE responses"
    );
    assert_eq!(head.header("transfer-encoding"), Some("chunked"));

    let mut initial = Vec::new();
    while initial.len() < b"data: hi\n\n".len() {
        let chunk = client
            .read_chunk()
            .await?
            .ok_or("stream ended before initial SSE data arrived")?;
        initial.extend_from_slice(&chunk);
    }
    assert_eq!(initial, b"data: hi\n\n");

    release.notify_one();
    let tail = read_all_chunks(&mut client).await?;
    assert_eq!(tail, reply::SseError::UpstreamError.frame());

    mock.wait_closed(0, IO_TIMEOUT).await?;
    counted_once(&proxy, Outcome::UpstreamError).await?;
    in_flight_drained(&proxy).await?;
    assert_eq!(proxy.upstream_view(mock.addr())?.ttft().count(), 1);
    Ok(())
}

// A non-light `HEAD` (carrying chunked body framing) answered with `200 text/event-stream` and
// `Content-Length` is relayed as unary (RFC 9110 §9.3.2) with `Content-Length` intact, no header
// hold, no TTFT observation, and a clean `FIN`.
#[tokio::test]
async fn non_light_head_with_sse_content_type_is_relayed_as_unary() -> TestResult {
    let steps = read_then(vec![
        Step::head(
            200,
            &[
                ("content-type", "text/event-stream; charset=utf-8"),
                ("content-length", "100"),
            ],
        ),
        Step::Hold,
    ]);
    let mock = Mock::start(move |_| steps.clone());
    let proxy = proxy_for(&mock).await;

    // `Transfer-Encoding: chunked` makes this `HEAD` non-light even with an empty body.
    let req = RawClient::request_chunked("HEAD", "/v1/chat/completions", &[("host", "p")], &[]);
    let mut client = client_sending(&proxy, &req).await?;
    let head = client.read_head().await?;

    assert_eq!(head.status, 200);
    assert_eq!(head.header("content-length"), Some("100"));
    assert_eq!(
        head.header("content-type"),
        Some("text/event-stream; charset=utf-8")
    );
    counted_once(&proxy, Outcome::Completed).await?;
    in_flight_drained(&proxy).await?;
    assert_eq!(proxy.upstream_view(mock.addr())?.ttft().count(), 0);
    mock.wait_closed(0, IO_TIMEOUT).await?;
    assert_eq!(mock.close_kind(0).await, CloseKind::Fin);
    Ok(())
}

// Keep-alive comment pings after the first data chunk are forwarded without resetting
// `inter_token_idle`; expiry emits one `upstream_timeout` SSE error frame without `[DONE]`, ends
// chunked cleanly, records `IdleTimeout`, and resets the upstream.
#[tokio::test]
async fn sse_inter_token_idle_emits_error_frame_without_done_and_resets_upstream() -> TestResult {
    let steps = read_then(vec![
        Step::SseHead,
        Step::Chunk(b"data: 1\n\n".to_vec()),
        // Immediate ping guarantees a forwarded ping regardless of runner scheduling jitter.
        Step::Ping,
        Step::EmitPings {
            count: 40,
            interval: Duration::from_millis(30),
        },
        Step::Hold,
    ]);
    let mock = Mock::start(move |_| steps.clone());
    let toml = config_for(&mock)
        .inter_token_idle(Duration::from_millis(350))
        .build();
    let proxy = start_proxy(&toml).await;

    let mut client = client_sending(&proxy, &chat_request(true)).await?;
    let head = client.read_head().await?;
    let relayed = read_all_chunks(&mut client).await?;

    let frame = reply::SseError::UpstreamTimeout.frame();
    assert_eq!(head.status, 200);
    assert!(
        relayed.starts_with(b"data: 1\n\n"),
        "stream must begin with the first data event"
    );
    let before_frame = relayed
        .strip_suffix(frame)
        .ok_or("stream must end with the upstream_timeout SSE error frame")?;
    assert!(
        contains_bytes(before_frame, b": ping\n\n"),
        "post-head keep-alive pings must be forwarded verbatim"
    );
    // The mock sends 41 pings over about 1.2 s and idle is 350 ms, so a clock that ignores pings
    // fires after roughly a dozen. If pings reset the clock, every one of the 41 is forwarded
    // before the mock goes quiet, so a count below 40 proves the frame arrived mid-series.
    let pings = before_frame
        .windows(b": ping\n\n".len())
        .filter(|window| *window == b": ping\n\n")
        .count();
    assert!(
        pings < 40,
        "the idle error frame must arrive while pings are still flowing, got {pings} pings"
    );
    assert!(
        !contains_bytes(before_frame, frame),
        "error frame must appear only once"
    );
    assert!(
        !contains_bytes(&relayed, b"[DONE]"),
        "a timed-out SSE stream must never emit [DONE]"
    );

    counted_once(&proxy, Outcome::IdleTimeout).await?;
    in_flight_drained(&proxy).await?;
    assert_eq!(proxy.upstream_view(mock.addr())?.ttft().count(), 1);
    mock.wait_closed(0, IO_TIMEOUT).await?;
    assert_eq!(mock.close_kind(0).await, CloseKind::Reset);
    Ok(())
}

// `request_total` does not cap an SSE stream; gating the second chunk until past `request_total`
// (150 ms) with a 5 s `inter_token_idle` (>16x margin) proves it completes.
#[tokio::test]
async fn sse_stream_exceeds_request_total_while_tokens_keep_flowing() -> TestResult {
    let release = Arc::new(Notify::new());
    let steps = read_then(vec![
        Step::SseHead,
        Step::Chunk(b"data: 0\n\n".to_vec()),
        Step::WaitFor(Arc::clone(&release)),
        Step::Chunk(b"data: 1\n\n".to_vec()),
        Step::EndChunks,
    ]);
    let mock = Mock::start(move |_| steps.clone());
    let toml = config_for(&mock)
        .request_total(Duration::from_millis(150))
        .inter_token_idle(Duration::from_secs(5))
        .build();
    let proxy = start_proxy(&toml).await;

    let mut client = client_sending(&proxy, &chat_request(true)).await?;
    let head = client.read_head().await?;
    assert_eq!(head.status, 200);
    assert_eq!(
        client.read_chunk().await?.as_deref(),
        Some(b"data: 0\n\n".as_slice())
    );

    // Wait twice `request_total` while staying >16x below `inter_token_idle`.
    tokio::time::sleep(Duration::from_millis(300)).await;
    release.notify_one();

    let rest = read_all_chunks(&mut client).await?;
    assert_eq!(rest, b"data: 1\n\n");
    let expected_len = b"data: 0\n\n".len() + b"data: 1\n\n".len();
    counted_once(&proxy, Outcome::Completed).await?;
    in_flight_drained(&proxy).await?;
    assert_eq!(proxy.upstream_view(mock.addr())?.ttft().count(), 1);
    assert_eq!(proxy.pools().response_bytes(), u64::try_from(expected_len)?);
    mock.wait_closed(0, IO_TIMEOUT).await?;
    assert_eq!(mock.close_kind(0).await, CloseKind::Fin);
    Ok(())
}

// A `stream: false` request whose response head is withheld past `request_total` gets 504
// `upstream_timeout`, outcome `TotalTimeout`, and resets the upstream connection.
#[tokio::test]
async fn request_total_before_head_returns_504_and_resets_upstream() -> TestResult {
    let steps = read_then(vec![Step::Hold]);
    let mock = Mock::start(move |_| steps.clone());
    let toml = config_for(&mock)
        .request_total(Duration::from_millis(200))
        .build();
    let proxy = start_proxy(&toml).await;

    let (head, body) = exchange(&proxy, &chat_request(false)).await?;

    assert_eq!(head.status, 504);
    assert_eq!(body, error_body(reply::Error::UpstreamTimeout));
    counted_once(&proxy, Outcome::TotalTimeout).await?;
    in_flight_drained(&proxy).await?;
    mock.wait_closed(0, IO_TIMEOUT).await?;
    assert_eq!(mock.close_kind(0).await, CloseKind::Reset);
    Ok(())
}

// When `request_total` expires mid-body on a non-SSE chunked response, the proxy aborts the client
// connection (no `0\r\n\r\n`, no SSE error frame), counts `TotalTimeout`, and resets the upstream.
#[tokio::test]
async fn request_total_mid_body_aborts_non_sse_connection() -> TestResult {
    let steps = read_then(vec![
        Step::head(
            200,
            &[
                ("content-type", "application/json"),
                ("transfer-encoding", "chunked"),
            ],
        ),
        Step::Chunk(b"{\"partial\":1}".to_vec()),
        Step::Hold,
    ]);
    let mock = Mock::start(move |_| steps.clone());
    let toml = config_for(&mock)
        .request_total(Duration::from_millis(300))
        .build();
    let proxy = start_proxy(&toml).await;

    let mut client = client_sending(&proxy, &chat_request(false)).await?;
    let head = client.read_head().await?;
    assert_eq!(head.status, 200);
    assert_eq!(
        client.read_chunk().await?.as_deref(),
        Some(b"{\"partial\":1}".as_slice())
    );
    assert_chunked_aborted(&mut client, "request_total mid-body").await?;

    counted_once(&proxy, Outcome::TotalTimeout).await?;
    in_flight_drained(&proxy).await?;
    assert_eq!(proxy.pools().requests(Outcome::Completed), 0);
    mock.wait_closed(0, IO_TIMEOUT).await?;
    assert_eq!(mock.close_kind(0).await, CloseKind::Reset);
    Ok(())
}

// A `stream: true` request whose head is withheld past `ttft` fails with 504 `TtftTimeout` well
// before `request_total`.
#[tokio::test]
async fn cross_case_stream_true_head_timeout_uses_ttft() -> TestResult {
    let steps = read_then(vec![Step::Hold]);
    let mock = Mock::start(move |_| steps.clone());
    let toml = config_for(&mock)
        .ttft(Duration::from_millis(200))
        .request_total(Duration::from_secs(2))
        .build();
    let proxy = start_proxy(&toml).await;

    let (head, body) = exchange(&proxy, &chat_request(true)).await?;
    assert_eq!(head.status, 504);
    assert_eq!(body, error_body(reply::Error::UpstreamTimeout));
    counted_once(&proxy, Outcome::TtftTimeout).await?;
    in_flight_drained(&proxy).await?;
    mock.wait_closed(0, IO_TIMEOUT).await?;
    assert_eq!(mock.close_kind(0).await, CloseKind::Reset);
    Ok(())
}

// A `stream: true` request answered with a non-SSE body switches from `ttft` (150 ms) to
// `request_total` (3 s): a gated chunk arriving after `ttft` succeeds with a 12x margin before
// `request_total`, and stalling afterwards aborts at `request_total`.
#[tokio::test]
async fn cross_case_stream_true_non_sse_body_switches_to_request_total() -> TestResult {
    let release = Arc::new(Notify::new());
    let steps = read_then(vec![
        Step::head(
            200,
            &[
                ("content-type", "application/json"),
                ("transfer-encoding", "chunked"),
            ],
        ),
        Step::Chunk(b"part1".to_vec()),
        Step::WaitFor(Arc::clone(&release)),
        Step::Chunk(b"part2".to_vec()),
        Step::Hold,
    ]);
    let mock = Mock::start(move |_| steps.clone());
    let toml = config_for(&mock)
        .ttft(Duration::from_millis(150))
        .request_total(Duration::from_secs(3))
        .build();
    let proxy = start_proxy(&toml).await;

    let mut client = client_sending(&proxy, &chat_request(true)).await?;
    let head = client.read_head().await?;
    assert_eq!(head.status, 200);
    assert_eq!(
        client.read_chunk().await?.as_deref(),
        Some(b"part1".as_slice())
    );

    // Wait past `ttft` (150 ms) while leaving a 12x margin before `request_total` (3 s).
    tokio::time::sleep(Duration::from_millis(250)).await;
    release.notify_one();

    assert_eq!(
        client.read_chunk().await?.as_deref(),
        Some(b"part2".as_slice())
    );
    assert_chunked_aborted(&mut client, "stream:true non-SSE request_total").await?;

    counted_once(&proxy, Outcome::TotalTimeout).await?;
    in_flight_drained(&proxy).await?;
    assert_eq!(proxy.upstream_view(mock.addr())?.ttft().count(), 0);
    mock.wait_closed(0, IO_TIMEOUT).await?;
    assert_eq!(mock.close_kind(0).await, CloseKind::Reset);
    Ok(())
}

// A `stream: false` request answered with SSE holds under `request_total` (4 s, surviving past
// `ttft` of 200 ms while discarding a hold ping), then switches to `inter_token_idle` (250 ms) for
// the streaming body.
#[tokio::test]
async fn cross_case_stream_false_with_sse_response_uses_request_total_for_hold_and_idle_for_body()
-> TestResult {
    let release = Arc::new(Notify::new());
    let steps = read_then(vec![
        Step::SseHead,
        Step::Ping,
        Step::WaitFor(Arc::clone(&release)),
        Step::Chunk(b"data: late\n\n".to_vec()),
        Step::Hold,
    ]);
    let mock = Mock::start(move |_| steps.clone());
    let toml = config_for(&mock)
        .ttft(Duration::from_millis(200))
        .request_total(Duration::from_secs(4))
        .inter_token_idle(Duration::from_millis(250))
        .build();
    let proxy = start_proxy(&toml).await;

    let mut client = client_sending(&proxy, &chat_request(false)).await?;
    eventually("the mock sent the hold-phase ping", || {
        mock.chunks_emitted() >= 1
    })
    .await?;

    // Wait past `ttft` (200 ms) while staying at least 10x below `request_total` (4 s), which runs
    // from dispatch, before the ping and this wait.
    tokio::time::sleep(Duration::from_millis(350)).await;
    release.notify_one();

    let head = client.read_head().await?;
    let relayed = read_all_chunks(&mut client).await?;

    let expected = [
        b"data: late\n\n".as_slice(),
        reply::SseError::UpstreamTimeout.frame(),
    ]
    .concat();
    assert_eq!(head.status, 200);
    assert_eq!(relayed, expected);
    counted_once(&proxy, Outcome::IdleTimeout).await?;
    in_flight_drained(&proxy).await?;
    assert_eq!(proxy.upstream_view(mock.addr())?.ttft().count(), 1);
    mock.wait_closed(0, IO_TIMEOUT).await?;
    assert_eq!(mock.close_kind(0).await, CloseKind::Reset);
    Ok(())
}

// When trailing bytes (such as `\r\n`) remain in hyper's read buffer after a complete request body,
// hyper disables client-EOF detection; before the response head, `ttft` is the bound that drops the
// upstream connection and drains in-flight.
#[tokio::test]
async fn trailing_crlf_after_post_body_is_bounded_by_ttft_deadline() -> TestResult {
    let mock = Mock::start(|_| read_then(vec![Step::Hold]));
    let toml = config_for(&mock)
        .ttft(Duration::from_millis(200))
        .request_total(Duration::from_secs(4))
        .build();
    let proxy = start_proxy(&toml).await;

    let mut bytes = chat_request(true);
    bytes.extend_from_slice(b"\r\n");
    let client = client_sending(&proxy, &bytes).await?;
    eventually("the mock accepted the upstream request", || {
        !mock.connections().is_empty()
    })
    .await?;

    // Closing the client now would yield `ClientAborted` immediately without the trailing CRLF;
    // with it, `ttft` bounds the upstream hold and resets the upstream connection.
    drop(client);

    counted_once(&proxy, Outcome::TtftTimeout).await?;
    in_flight_drained(&proxy).await?;
    mock.wait_closed(0, IO_TIMEOUT).await?;
    assert_eq!(mock.close_kind(0).await, CloseKind::Reset);
    Ok(())
}

// A `stream:false` request whose upstream answers with an SSE head and then stalls is held by
// the hold's deadline, which for a unary request is `request_total`, not `ttft`.
#[tokio::test]
async fn cross_case_stream_false_sse_hold_past_request_total_records_total_timeout() -> TestResult {
    let steps = read_then(vec![Step::SseHead, Step::Ping, Step::Hold]);
    let mock = Mock::start(move |_| steps.clone());
    let toml = config_for(&mock)
        .ttft(Duration::from_secs(10))
        .request_total(Duration::from_millis(250))
        .build();
    let proxy = start_proxy(&toml).await;

    let (head, body) = exchange(&proxy, &chat_request(false)).await?;

    assert_eq!(head.status, 504);
    assert_eq!(body, error_body(reply::Error::UpstreamTimeout));
    counted_once(&proxy, Outcome::TotalTimeout).await?;
    in_flight_drained(&proxy).await?;
    mock.wait_closed(0, IO_TIMEOUT).await?;
    assert_eq!(mock.close_kind(0).await, CloseKind::Reset);
    Ok(())
}

// `request_total` also bounds a non-SSE response against a client that reads, but
// more slowly than the engine sends. The client takes 64 KiB every 100 ms, far above the 32 KiB
// per `client_write_stall` (5 s) that keeps it from being evicted, so only the total deadline can
// end the response. Each response is cut as `total_timeout`, its upstream reset, and its slot is
// free while the client is still connected. The engine did nothing wrong: the body is a `404`,
// whose bytes are no progress, so three failures would eject it; three cuts must not.
#[tokio::test]
async fn slow_reader_past_request_total_is_cut_and_frees_its_slot() -> TestResult {
    /// Far more than the kernel can queue between the proxy, the mock and a small client buffer.
    const RESPONSE: usize = 32 * 1024 * 1024;
    const SLICE: usize = 64 * 1024;
    const EVERY: Duration = Duration::from_millis(100);
    /// `SO_RCVBUF` of the client, so its kernel absorbs little of the response.
    const CLIENT_RECV: u32 = 32 * 1024;
    /// Bound on a cut: the total deadline plus a wide margin; only tells "never" from "late".
    const CLOSE_LIMIT: Duration = Duration::from_secs(15);
    /// Consecutive silent failures that would eject the engine.
    const ROUNDS: usize = 3;

    let length = RESPONSE.to_string();
    let steps = read_then(vec![
        Step::head(
            404,
            &[
                ("content-type", "application/json"),
                ("content-length", &length),
            ],
        ),
        Step::EmitRaw {
            total: RESPONSE,
            chunk: 64 * 1024,
            per_second: 0,
        },
        Step::Hold,
    ]);
    let mock = Mock::start(move |_| steps.clone());
    let toml = config_for(&mock)
        .request_total(Duration::from_millis(1_500))
        .client_write_stall(Duration::from_secs(5))
        .build();
    let proxy = start_proxy(&toml).await;
    let only = proxy.upstream_view(mock.addr())?;

    // Kept to the end: every slot is freed while its client is still connected.
    let mut clients = Vec::new();
    for round in 0..ROUNDS {
        let mut client = RawClient::connect_with_recv_buffer(proxy.addr(), CLIENT_RECV).await?;
        client.send(&chat_request(false)).await?;
        let head = client.read_head().await?;
        assert_eq!(head.status, 404, "round {round}");

        // The client keeps reading at its own pace until the proxy ends the response; the mock's
        // close is what the proxy's reset of the upstream looks like.
        tokio::time::timeout(CLOSE_LIMIT, async {
            tokio::select! {
                read = client.read_paced(SLICE, EVERY, usize::MAX) => {
                    assert!(read.is_err(), "the response cannot complete: it is far larger than read");
                }
                closed = mock.wait_closed(round, CLOSE_LIMIT) => {
                    closed.expect("the upstream is closed within the bound");
                }
            }
        })
        .await
        .map_err(|_late| {
            format!(
                "round {round}: the response was not cut within {CLOSE_LIMIT:?}: no total \
                 deadline on a ready chunk"
            )
        })?;

        mock.wait_closed(round, CLOSE_LIMIT).await?;
        eventually(
            &format!("round {round} is counted as total_timeout"),
            || {
                proxy.pools().requests(Outcome::TotalTimeout)
                    == u64::try_from(round + 1).unwrap_or(u64::MAX)
            },
        )
        .await?;
        in_flight_drained(&proxy).await?;
        assert_eq!(
            mock.close_kind(round).await,
            CloseKind::Reset,
            "round {round}"
        );
        clients.push(client);
    }

    let pools = proxy.pools();
    assert_eq!(
        (
            pools.requests(Outcome::SlowReader),
            pools.requests(Outcome::ClientAborted),
            pools.requests(Outcome::Completed),
        ),
        (0, 0, 0),
        "(slow_reader, client_aborted, completed)"
    );
    assert_eq!(only.state(), UpstreamState::Healthy);
    assert_eq!(only.ejections(EjectionReason::NoProgress), 0);
    drop(clients);
    Ok(())
}
