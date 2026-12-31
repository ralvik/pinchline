//! Header and framing rewrites of the pass-through: hop-by-hop names, every `X-Conversation-Id`
//! occurrence stripped, transfer codings, a stale `Content-Length` dropped next to
//! `Transfer-Encoding` (RFC 9112 §6.3), the content length of an empty request and the bracketed
//! `Host` of an IPv6 upstream.

use std::net::{Ipv6Addr, SocketAddr};
use std::sync::Arc;

use crate::common::skip::skip_or_fail;
use crate::common::{
    CloseHow, CloseKind, IO_TIMEOUT, Mock, RawClient, Step, TestResult, assert_chunk_cut,
    client_sending, counted_once, error_body, exchange, header_values, in_flight_drained, post_x,
    read_all_chunks, read_fixed, read_then, request_line_and_headers,
};
use crate::{HOP_BY_HOP, MAX_BODY, models_request, proxy_for};
use pinchline::metrics::Outcome;
use pinchline::reply;
use tokio::sync::Notify;

// The upstream request carries the client's end-to-end headers, rewritten for the upstream hop.
#[tokio::test]
async fn upstream_request_headers_are_rewritten_for_its_hop() -> TestResult {
    let steps = read_then(Step::response(200, &[], b"ok"));
    let mock = Mock::start(move |_| steps.clone());
    let proxy = proxy_for(&mock, MAX_BODY).await;
    let chunks: [&[u8]; 2] = [br#"{"model":"#, br#""m"}"#];
    let body = chunks.concat();
    let request = RawClient::request_chunked(
        "POST",
        "/v1/chat/completions?api-version=1",
        &[
            ("host", "client-facing.example"),
            ("authorization", "Bearer secret-token"),
            ("x-custom", "kept as is"),
            // Names only `x-foo`: `keep-alive` below must go because of the list, not the naming.
            ("connection", "x-foo"),
            ("x-foo", "named by Connection"),
            ("keep-alive", "timeout=5"),
            ("proxy-connection", "keep-alive"),
            ("proxy-authenticate", "Basic"),
            ("proxy-authorization", "Basic abc"),
            ("te", "trailers"),
            ("trailer", "x-t"),
            ("upgrade", "h2c"),
            ("expect", "100-continue"),
            ("X-Conversation-Id", "conv-1"),
            ("x-conversation-id", "conv-2"),
        ],
        &chunks,
    );

    let mut client = client_sending(&proxy, &request).await?;
    let mut head = client.read_head().await?;
    if head.status == 100 {
        // hyper answers `Expect: 100-continue` itself; the real response follows.
        head = client.read_head().await?;
    }
    client.read_body_content_length(&head).await?;
    assert_eq!(head.status, 200);

    let record = &mock.connections()[0];
    let (request_line, headers) = request_line_and_headers(&record.request_head)?;
    assert_eq!(
        request_line, "POST /v1/chat/completions?api-version=1 HTTP/1.1",
        "origin-form target, path and query verbatim"
    );
    let authority = mock.addr().to_string();
    assert_eq!(header_values(&headers, "host"), [authority.as_str()]);
    assert_eq!(
        header_values(&headers, "content-length"),
        [body.len().to_string().as_str()]
    );
    assert_eq!(
        header_values(&headers, "authorization"),
        ["Bearer secret-token"]
    );
    assert_eq!(header_values(&headers, "x-custom"), ["kept as is"]);
    // Every hop-by-hop name: the client sent all nine (`Transfer-Encoding` through the chunked
    // body), and only the proxy's own `Connection: close` may arrive.
    for name in HOP_BY_HOP {
        let expected: &[&str] = if name == "connection" {
            &["close"]
        } else {
            &[]
        };
        assert_eq!(
            header_values(&headers, name),
            expected,
            "{name} must not reach the upstream as the client sent it"
        );
    }
    for removed in ["expect", "x-foo", "x-conversation-id"] {
        assert!(
            header_values(&headers, removed).is_empty(),
            "{removed} must not reach the upstream"
        );
    }
    assert_eq!(record.request_body, body);
    Ok(())
}

// An IPv6 upstream is reached, and its `Host` is the bracketed authority. The host may have no
// `[::1]`: then the test skips with a message, and fails in CI, where a missing IPv6 loopback is a
// defect of the runner that must not pass unnoticed. Hostname resolution (`localhost` multi-address
// fallback) is tested in `tests/timeouts.rs`.
#[tokio::test]
async fn ipv6_upstream_gets_bracketed_host_and_relays() -> TestResult {
    let steps = read_then(Step::response(200, &[("x-engine", "v6")], b"hello over v6"));
    let bind = SocketAddr::from((Ipv6Addr::LOCALHOST, 0));
    let mock = match Mock::builder()
        .bind_to(bind)
        .try_start(move |_| steps.clone())
    {
        Ok(mock) => mock,
        Err(error) => {
            return skip_or_fail(&format!("no IPv6 loopback on this host ({error})"));
        }
    };
    let proxy = proxy_for(&mock, MAX_BODY).await;
    let request = RawClient::request("POST", "/v1/x", &[("host", "client")], Some(b"{}"));

    let (head, body) = exchange(&proxy, &request).await?;

    assert_eq!(head.status, 200);
    assert_eq!(head.header("x-engine"), Some("v6"));
    assert_eq!(body, b"hello over v6");
    let record = &mock.connections()[0];
    let (_, headers) = request_line_and_headers(&record.request_head)?;
    let authority = format!("[::1]:{}", mock.addr().port());
    assert_eq!(header_values(&headers, "host"), [authority.as_str()]);
    assert_eq!(record.request_body, b"{}");
    Ok(())
}

// Hop-by-hop headers of the upstream response never reach the client as such.
#[tokio::test]
async fn response_hop_by_hop_headers_are_stripped() -> TestResult {
    let steps = read_then(vec![
        Step::head(
            200,
            &[
                ("content-type", "application/json"),
                ("transfer-encoding", "chunked"),
                ("connection", "close, x-hop"),
                ("x-hop", "named by Connection"),
                ("keep-alive", "timeout=5"),
                ("proxy-connection", "keep-alive"),
                ("proxy-authenticate", "Basic"),
                ("proxy-authorization", "Basic abc"),
                ("te", "trailers"),
                ("trailer", "x-t"),
                ("upgrade", "h2c"),
                ("x-engine", "mock"),
            ],
        ),
        Step::Chunk(b"{\"a\":".to_vec()),
        Step::Chunk(b"1}".to_vec()),
        Step::EndChunks,
    ]);
    let mock = Mock::start(move |_| steps.clone());
    let proxy = proxy_for(&mock, MAX_BODY).await;
    let request = post_x(b"{}");

    let mut client = client_sending(&proxy, &request).await?;
    let head = client.read_head().await?;
    // Framing toward the client is hyper's own: chunked here, because the length is unknown.
    let body = read_all_chunks(&mut client).await?;

    assert_eq!(head.status, 200);
    assert_eq!(body, b"{\"a\":1}");
    assert_eq!(head.header("content-type"), Some("application/json"));
    assert_eq!(head.header("x-engine"), Some("mock"));
    // Every hop-by-hop name, in this direction too. The one exception is the framing hyper itself
    // chose toward the client: exactly one `transfer-encoding: chunked`, never the upstream's
    // header relayed next to it.
    for name in HOP_BY_HOP {
        if name == "transfer-encoding" {
            let framing: Vec<&str> = head
                .headers
                .iter()
                .filter(|(key, _)| key == name)
                .map(|(_, value)| value.as_str())
                .collect();
            assert_eq!(framing, ["chunked"], "only hyper's own framing remains");
        } else {
            assert_eq!(head.header(name), None, "{name} must be stripped");
        }
    }
    assert_eq!(head.header("x-hop"), None, "named by Connection");
    Ok(())
}

// A chunked client body is buffered and forwarded with Content-Length, reassembled.
#[tokio::test]
async fn chunked_client_body_is_forwarded_with_content_length() -> TestResult {
    let steps = read_then(Step::response(200, &[], b"ok"));
    let mock = Mock::start(move |_| steps.clone());
    let proxy = proxy_for(&mock, MAX_BODY).await;
    let chunks: [&[u8]; 3] = [br#"{"a":"#, b"[1,2,", b"3]}"];
    let request = RawClient::request_chunked("POST", "/v1/x", &[("host", "p")], &chunks);

    let (head, _) = exchange(&proxy, &request).await?;

    assert_eq!(head.status, 200);
    let record = &mock.connections()[0];
    let (_, headers) = request_line_and_headers(&record.request_head)?;
    let body = chunks.concat();
    assert_eq!(
        header_values(&headers, "content-length"),
        [body.len().to_string().as_str()]
    );
    assert_eq!(
        header_values(&headers, "transfer-encoding"),
        [] as [&str; 0],
        "a sized body is not also chunked"
    );
    assert_eq!(
        record.request_body, body,
        "reassembled body, byte-identical"
    );
    Ok(())
}

// The upstream's `Connection: close` is not passed on and the client connection lives.
#[tokio::test]
async fn upstream_connection_close_does_not_close_the_client_connection() -> TestResult {
    let steps = read_then(Step::response(200, &[("connection", "close")], b"ok"));
    let mock = Mock::start(move |_| steps.clone());
    let proxy = proxy_for(&mock, MAX_BODY).await;
    let mut client = RawClient::connect(proxy.addr()).await?;

    for round in 0..2 {
        client.send(&models_request("GET")).await?;
        let (head, body) = read_fixed(&mut client).await?;
        assert_eq!(head.status, 200, "round {round}");
        assert_eq!(body, b"ok", "round {round}");
    }
    assert_eq!(mock.connections().len(), 2);
    Ok(())
}

// ---------------------------------------------------------------------------------------
// Transfer codings
// ---------------------------------------------------------------------------------------

// A response whose Transfer-Encoding is not the single `chunked` is not relayed (the header is
// hop-by-hop and the body would stay encoded): 502 upstream_error, and the upstream connection is
// reset, because the exchange was not completed.
#[tokio::test]
async fn response_with_unsupported_transfer_coding_is_502() -> TestResult {
    // The body is sent too, so only the head can be what the proxy rejects.
    let cases: [(&str, Step); 2] = [
        ("gzip, chunked", Step::Chunk(b"not really gzip".to_vec())),
        ("gzip", Step::Raw(b"not really gzip".to_vec())),
    ];
    for (coding, body) in cases {
        let steps = read_then(vec![
            Step::head(
                200,
                &[
                    ("content-type", "application/json"),
                    ("transfer-encoding", coding),
                ],
            ),
            body,
            Step::Hold,
        ]);
        let mock = Mock::start(move |_| steps.clone());
        let proxy = proxy_for(&mock, MAX_BODY).await;
        let request = post_x(b"{}");

        let (head, body) = exchange(&proxy, &request).await?;

        assert_eq!(head.status, 502, "transfer-encoding: {coding}");
        assert_eq!(
            body,
            error_body(reply::Error::UpstreamError),
            "transfer-encoding: {coding}"
        );
        counted_once(&proxy, Outcome::UpstreamError).await?;
        in_flight_drained(&proxy).await?;
        mock.wait_closed(0, IO_TIMEOUT).await?;
        assert_eq!(
            mock.close_kind(0).await,
            CloseKind::Reset,
            "transfer-encoding: {coding}: the unfinished exchange is reset"
        );
        assert_eq!(proxy.pools().requests(Outcome::Completed), 0);
    }
    Ok(())
}

// A request whose Transfer-Encoding is not the single `chunked` gets 400 unsupported_request and
// never reaches the upstream.
//
// hyper's server accepts `gzip, chunked` (only the last coding is examined, and `chunked` decodes
// the body), so the request reaches the proxy and the 400 is the proxy's own, with the JSON body.
// A refusal by hyper itself would be just as acceptable; a future hyper that refuses it would make
// the first assertions below fail, and the test would then have to accept hyper's own 400 or a
// close.
#[tokio::test]
async fn request_with_unsupported_transfer_coding_gets_400() -> TestResult {
    // An engine that answers, so a request wrongly relayed fails on the status, not on a timeout.
    let steps = read_then(Step::response(200, &[], b"ok"));
    let mock = Mock::start(move |_| steps.clone());
    let proxy = proxy_for(&mock, MAX_BODY).await;
    let request = b"POST /v1/x HTTP/1.1\r\nhost: p\r\ntransfer-encoding: gzip, chunked\r\n\r\n\
                    5\r\nhello\r\n0\r\n\r\n";

    let (head, body) = exchange(&proxy, request).await?;

    assert_eq!(head.status, 400);
    assert_eq!(body, error_body(reply::Error::UnsupportedRequest));
    counted_once(&proxy, Outcome::Rejected).await?;
    assert_eq!(proxy.pools().requests(Outcome::ClientAborted), 0);
    assert!(
        mock.connections().is_empty(),
        "the upstream must not see a connection"
    );
    Ok(())
}

// RFC 9112 §6.3: a message with both `Transfer-Encoding` and `Content-Length` is framed by the
// chunked coding, and an intermediary must drop the length. A body cut at the stale length, even
// with a 200, would be a silent truncation.
#[tokio::test]
async fn response_with_both_transfer_encoding_and_content_length_is_not_truncated() -> TestResult {
    let steps = read_then(vec![Step::Raw(
        b"HTTP/1.1 200 OK\r\n\
          Transfer-Encoding: chunked\r\n\
          Content-Length: 3\r\n\
          \r\n\
          5\r\nhello\r\n0\r\n\r\n"
            .to_vec(),
    )]);
    let mock = Mock::start(move |_| steps.clone());
    let proxy = proxy_for(&mock, MAX_BODY).await;
    let request = post_x(b"{}");

    let mut client = client_sending(&proxy, &request).await?;
    let head = client.read_head().await?;

    assert_eq!(head.status, 200);
    assert_eq!(
        head.header("content-length"),
        None,
        "the stale length must not reach the client"
    );
    let body = read_all_chunks(&mut client).await?;
    assert_eq!(body, b"hello", "the whole decoded body, not a prefix");

    counted_once(&proxy, Outcome::Completed).await?;
    in_flight_drained(&proxy).await?;
    mock.wait_closed(0, IO_TIMEOUT).await?;
    assert_eq!(mock.close_kind(0).await, CloseKind::Fin);
    Ok(())
}

// ---------------------------------------------------------------------------------------
// Content-Length of an empty request
// ---------------------------------------------------------------------------------------

/// Sends each request in turn and returns the headers of the head the mock received for it.
///
/// The mock answers `204`, which has no body for any method, so the exchange is the same for
/// all of them. One mock and one proxy serve every request; connection `n` is request `n`.
async fn forwarded_headers(requests: &[Vec<u8>]) -> TestResult<Vec<Vec<(String, String)>>> {
    let steps = read_then(vec![Step::head(204, &[])]);
    let mock = Mock::start(move |_| steps.clone());
    let proxy = proxy_for(&mock, MAX_BODY).await;
    for request in requests {
        let mut client = client_sending(&proxy, request).await?;
        let head = client.read_head().await?;
        assert_eq!(head.status, 204);
    }
    let records = mock.connections();
    assert_eq!(records.len(), requests.len(), "one connection per request");
    records
        .iter()
        .map(|record| Ok(request_line_and_headers(&record.request_head)?.1))
        .collect()
}

// `Content-Length` is omitted when the body is empty and the method is GET, HEAD, DELETE, OPTIONS
// or TRACE, whether or not the client declared a length of zero.
#[tokio::test]
async fn empty_get_is_forwarded_without_content_length() -> TestResult {
    let methods = ["GET", "HEAD", "DELETE", "OPTIONS", "TRACE"];
    let mut requests = Vec::new();
    for method in methods {
        requests.push(RawClient::request(method, "/v1/x", &[("host", "p")], None));
        requests.push(RawClient::request(
            method,
            "/v1/x",
            &[("host", "p")],
            Some(b""),
        ));
    }

    let forwarded = forwarded_headers(&requests).await?;

    for (n, headers) in forwarded.iter().enumerate() {
        let method = methods[n / 2];
        assert_eq!(
            header_values(headers, "content-length"),
            [] as [&str; 0],
            "empty {method} (request {n}) is sent without a length"
        );
        assert_eq!(header_values(headers, "transfer-encoding"), [] as [&str; 0]);
    }
    Ok(())
}

// Any other method with an empty body is sent with `Content-Length: 0`, whether or not the client
// declared it.
#[tokio::test]
async fn empty_post_is_forwarded_with_content_length_zero() -> TestResult {
    let methods = ["POST", "PUT", "PATCH"];
    let mut requests = Vec::new();
    for method in methods {
        requests.push(RawClient::request(method, "/v1/x", &[("host", "p")], None));
        requests.push(RawClient::request(
            method,
            "/v1/x",
            &[("host", "p")],
            Some(b""),
        ));
    }

    let forwarded = forwarded_headers(&requests).await?;

    for (n, headers) in forwarded.iter().enumerate() {
        let method = methods[n / 2];
        assert_eq!(
            header_values(headers, "content-length"),
            ["0"],
            "empty {method} (request {n}) is sent with a length of zero"
        );
        assert_eq!(header_values(headers, "transfer-encoding"), [] as [&str; 0]);
    }
    Ok(())
}

// ---------------------------------------------------------------------------------------
// Upstream response normalization
// ---------------------------------------------------------------------------------------

// An upstream answering `HTTP/1.0` is normalized to `HTTP/1.1` for HTTP/1.1 clients, so bodies of
// unknown length use chunked framing rather than close-delimited.
#[tokio::test]
async fn http10_upstream_is_relayed_as_http11_with_chunked_framing() -> TestResult {
    let steps = read_then(vec![
        Step::Raw(b"HTTP/1.0 200 OK\r\nContent-Type: text/plain\r\n\r\nhello".to_vec()),
        Step::Close(CloseHow::Fin),
    ]);
    let mock = Mock::start(move |_| steps.clone());
    let proxy = proxy_for(&mock, MAX_BODY).await;
    let request = RawClient::request("POST", "/v1/x", &[("host", "p")], Some(b"{}"));

    let mut client = client_sending(&proxy, &request).await?;
    let head = client.read_head().await?;

    assert_eq!(head.status, 200);
    assert!(
        head.raw.starts_with(b"HTTP/1.1 "),
        "expected HTTP/1.1 status line, got {:?}",
        String::from_utf8_lossy(&head.raw)
    );
    assert_eq!(
        header_values(&head.headers, "transfer-encoding"),
        ["chunked"]
    );
    let body = read_all_chunks(&mut client).await?;
    assert_eq!(body, b"hello");
    counted_once(&proxy, Outcome::Completed).await?;
    in_flight_drained(&proxy).await?;
    Ok(())
}

// A duplicate or comma-separated `Content-Length` from the upstream is normalized to a single
// canonical value before forwarding (RFC 9110 §8.6).
#[tokio::test]
async fn duplicate_content_length_is_normalized_to_single_value() -> TestResult {
    let steps = read_then(vec![
        Step::Raw(b"HTTP/1.1 200 OK\r\nContent-Length: 5, 5\r\n\r\nhello".to_vec()),
        Step::Hold,
    ]);
    let mock = Mock::start(move |_| steps.clone());
    let proxy = proxy_for(&mock, MAX_BODY).await;
    let request = RawClient::request("POST", "/v1/x", &[("host", "p")], Some(b"{}"));

    let (head, body) = exchange(&proxy, &request).await?;

    assert_eq!(head.status, 200);
    assert_eq!(header_values(&head.headers, "content-length"), ["5"]);
    assert_eq!(body, b"hello");
    counted_once(&proxy, Outcome::Completed).await?;
    in_flight_drained(&proxy).await?;
    mock.wait_closed(0, IO_TIMEOUT).await?;
    assert_eq!(mock.close_kind(0).await, CloseKind::Fin);
    Ok(())
}

// An unsolicited `101 Switching Protocols` from the upstream is rejected as `502 upstream_error`
// and resets the upstream connection.
#[tokio::test]
async fn unsolicited_101_switching_protocols_returns_502_and_resets_upstream() -> TestResult {
    let steps = read_then(vec![
        Step::Raw(
            b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\r\n"
                .to_vec(),
        ),
        Step::Hold,
    ]);
    let mock = Mock::start(move |_| steps.clone());
    let proxy = proxy_for(&mock, MAX_BODY).await;
    let request = RawClient::request("POST", "/v1/x", &[("host", "p")], Some(b"{}"));

    let (head, body) = exchange(&proxy, &request).await?;

    assert_eq!(head.status, 502);
    assert_eq!(body, error_body(reply::Error::UpstreamError));
    counted_once(&proxy, Outcome::UpstreamError).await?;
    in_flight_drained(&proxy).await?;
    mock.wait_closed(0, IO_TIMEOUT).await?;
    assert_eq!(mock.close_kind(0).await, CloseKind::Reset);
    Ok(())
}

// A `HEAD` response with two identical `Content-Length` lines is normalized to a single
// `Content-Length` header.
#[tokio::test]
async fn head_with_two_matching_content_length_lines_is_normalized() -> TestResult {
    let steps = read_then(vec![
        Step::Raw(b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\nContent-Length: 5\r\n\r\n".to_vec()),
        Step::Hold,
    ]);
    let mock = Mock::start(move |_| steps.clone());
    let proxy = proxy_for(&mock, MAX_BODY).await;
    let request = RawClient::request("HEAD", "/v1/x", &[("host", "p")], None);

    let mut client = client_sending(&proxy, &request).await?;
    let head = client.read_head().await?;

    assert_eq!(head.status, 200);
    assert_eq!(header_values(&head.headers, "content-length"), ["5"]);
    counted_once(&proxy, Outcome::Completed).await?;
    in_flight_drained(&proxy).await?;
    mock.wait_closed(0, IO_TIMEOUT).await?;
    assert_eq!(mock.close_kind(0).await, CloseKind::Fin);
    Ok(())
}

// A `HEAD` response with conflicting `Content-Length` values is rejected as `502 upstream_error`
// and resets the upstream connection.
#[tokio::test]
async fn head_with_conflicting_content_length_returns_502_and_resets_upstream() -> TestResult {
    let steps = read_then(vec![
        Step::Raw(b"HTTP/1.1 200 OK\r\nContent-Length: 5, 7\r\n\r\n".to_vec()),
        Step::Hold,
    ]);
    let mock = Mock::start(move |_| steps.clone());
    let proxy = proxy_for(&mock, MAX_BODY).await;
    let request = RawClient::request("HEAD", "/v1/x", &[("host", "p")], None);

    let mut client = client_sending(&proxy, &request).await?;
    let head = client.read_head().await?;

    assert_eq!(head.status, 502);
    counted_once(&proxy, Outcome::UpstreamError).await?;
    in_flight_drained(&proxy).await?;
    mock.wait_closed(0, IO_TIMEOUT).await?;
    assert_eq!(mock.close_kind(0).await, CloseKind::Reset);
    Ok(())
}

// An `HTTP/1.0` upstream reset mid-body surfaces to the HTTP/1.1 client as a truncated chunked body
// (no terminating `0\r\n\r\n` chunk).
#[tokio::test]
async fn http10_upstream_reset_mid_body_truncates_chunked_response() -> TestResult {
    let release = Arc::new(Notify::new());
    let steps = read_then(vec![
        Step::Raw(b"HTTP/1.0 200 OK\r\nContent-Type: text/plain\r\n\r\nhel".to_vec()),
        Step::WaitFor(Arc::clone(&release)),
        Step::Close(CloseHow::Reset),
    ]);
    let mock = Mock::start(move |_| steps.clone());
    let proxy = proxy_for(&mock, MAX_BODY).await;
    let request = RawClient::request("POST", "/v1/x", &[("host", "p")], Some(b"{}"));

    let mut client = client_sending(&proxy, &request).await?;
    let head = client.read_head().await?;

    assert_eq!(head.status, 200);
    assert_eq!(
        header_values(&head.headers, "transfer-encoding"),
        ["chunked"]
    );
    assert_eq!(
        client.read_chunk().await?.as_deref(),
        Some(&b"hel"[..]),
        "initial HTTP/1.0 body bytes must arrive as a chunk before the reset"
    );
    release.notify_one();

    assert_chunk_cut(
        client.read_chunk().await,
        "HTTP/1.0 upstream reset mid-body",
    )?;
    mock.wait_closed(0, IO_TIMEOUT).await?;
    counted_once(&proxy, Outcome::UpstreamError).await?;
    in_flight_drained(&proxy).await?;
    Ok(())
}

// An `HTTP/1.0` client still receives an `HTTP/1.0` response without chunked framing (hyper
// downgrades based on the request version).
#[tokio::test]
async fn http10_client_receives_http10_without_chunked_framing() -> TestResult {
    let steps = read_then(vec![
        Step::Raw(b"HTTP/1.0 200 OK\r\nContent-Type: text/plain\r\n\r\nhello".to_vec()),
        Step::Close(CloseHow::Fin),
    ]);
    let mock = Mock::start(move |_| steps.clone());
    let proxy = proxy_for(&mock, MAX_BODY).await;
    let request = b"POST /v1/x HTTP/1.0\r\nHost: p\r\nContent-Length: 2\r\n\r\n{}".to_vec();

    let mut client = client_sending(&proxy, &request).await?;
    let head = client.read_head().await?;

    assert_eq!(head.status, 200);
    assert!(
        head.raw.starts_with(b"HTTP/1.0 "),
        "expected HTTP/1.0 status line, got {:?}",
        String::from_utf8_lossy(&head.raw)
    );
    assert_eq!(
        header_values(&head.headers, "transfer-encoding"),
        [] as [&str; 0]
    );
    let body = client.read_to_end().await?;
    assert_eq!(body, b"hello");
    counted_once(&proxy, Outcome::Completed).await?;
    in_flight_drained(&proxy).await?;
    Ok(())
}

// The upstream is always asked in HTTP/1.1, whatever the client spoke. hyper's client writes the
// request line with the version it is given, so an `HTTP/1.0` client's version would reach the
// engine, which must then not frame a streamed answer as chunked (RFC 9112 §6.1).
#[tokio::test]
async fn http10_client_request_reaches_the_upstream_as_http11() -> TestResult {
    let steps = read_then(Step::response(200, &[], b"ok"));
    let mock = Mock::start(move |_| steps.clone());
    let proxy = proxy_for(&mock, MAX_BODY).await;
    let request = b"POST /v1/x HTTP/1.0\r\nHost: p\r\nContent-Length: 2\r\n\r\n{}".to_vec();

    let mut client = client_sending(&proxy, &request).await?;
    let head = client.read_head().await?;
    assert_eq!(head.status, 200);
    client.read_body_content_length(&head).await?;

    let record = &mock.connections()[0];
    let (request_line, _headers) = request_line_and_headers(&record.request_head)?;
    assert_eq!(request_line, "POST /v1/x HTTP/1.1");
    counted_once(&proxy, Outcome::Completed).await?;
    in_flight_drained(&proxy).await?;
    Ok(())
}

// Every occurrence of `X-Conversation-Id` (any casing) is stripped from forwarded requests, while
// an upstream response carrying the header passes through untouched.
#[tokio::test]
async fn x_conversation_id_is_stripped_on_all_occurrences_and_casings() -> TestResult {
    let steps = read_then(Step::response(
        200,
        &[("x-conversation-id", "from-upstream")],
        b"ok",
    ));
    let mock = Mock::start(move |_| steps.clone());
    let proxy = proxy_for(&mock, MAX_BODY).await;
    let request = RawClient::request(
        "POST",
        "/v1/chat/completions",
        &[
            ("host", "client.example"),
            ("X-Conversation-Id", "first"),
            ("x-conversation-id", "second"),
            ("X-CONVERSATION-ID", "third"),
            ("x-kept", "yes"),
        ],
        Some(br#"{"model":"m"}"#),
    );

    let (head, body) = exchange(&proxy, &request).await?;
    assert_eq!(head.status, 200);
    assert_eq!(body, b"ok");
    assert_eq!(head.header("x-conversation-id"), Some("from-upstream"));

    let record = &mock.connections()[0];
    let (_, headers) = request_line_and_headers(&record.request_head)?;
    assert!(
        header_values(&headers, "x-conversation-id").is_empty(),
        "all X-Conversation-Id occurrences must be stripped: {headers:?}"
    );
    let lower_raw = record.request_head.to_ascii_lowercase();
    assert!(
        !lower_raw
            .windows(b"x-conversation-id".len())
            .any(|window| window == b"x-conversation-id"),
        "raw upstream request head must not contain x-conversation-id"
    );
    assert_eq!(header_values(&headers, "x-kept"), ["yes"]);
    counted_once(&proxy, Outcome::Completed).await?;
    in_flight_drained(&proxy).await?;
    Ok(())
}
