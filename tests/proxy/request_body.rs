//! Request body limits and framing: oversize, truncated and malformed bodies.

use crate::common::{
    Mock, RawClient, Step, TestResult, client_sending, counted_once, error_body, eventually,
    exchange, pattern, post_x, read_fixed, read_then,
};
use crate::{MAX_BODY, proxy_for};
use pinchline::metrics::Outcome;
use pinchline::reply;

// A declared Content-Length above the limit gets a 413 before any body byte is read.
#[tokio::test]
async fn declared_oversize_body_gets_413_without_reading() -> TestResult {
    let mock = Mock::start(|_| vec![Step::Hold]);
    let proxy = proxy_for(&mock, 1024).await;
    // Head only: the proxy must answer without waiting for the 2000 announced bytes.
    let request = RawClient::request(
        "POST",
        "/v1/x",
        &[("host", "p"), ("content-length", "2000")],
        None,
    );

    let (head, body) = exchange(&proxy, &request).await?;

    assert_eq!(head.status, 413);
    assert_eq!(head.header("connection"), Some("close"));
    assert_eq!(body, error_body(reply::Error::RequestTooLarge));
    counted_once(&proxy, Outcome::Rejected).await?;
    assert!(
        mock.connections().is_empty(),
        "the upstream must not see a connection"
    );
    Ok(())
}

// A chunked body that grows past the limit gets a 413 and never reaches the upstream.
#[tokio::test]
async fn chunked_oversize_body_gets_413() -> TestResult {
    let mock = Mock::start(|_| vec![Step::Hold]);
    let proxy = proxy_for(&mock, 1024).await;
    let chunk = [b'a'; 512];
    let request = RawClient::request_chunked(
        "POST",
        "/v1/x",
        &[("host", "p")],
        &[&chunk[..], &chunk[..], &chunk[..]],
    );

    let (head, body) = exchange(&proxy, &request).await?;

    assert_eq!(head.status, 413);
    assert_eq!(head.header("connection"), Some("close"));
    assert_eq!(body, error_body(reply::Error::RequestTooLarge));
    counted_once(&proxy, Outcome::Rejected).await?;
    assert!(mock.connections().is_empty());
    Ok(())
}

// A body of exactly max_body_bytes is relayed, whether fixed-length or chunked.
#[tokio::test]
async fn body_at_the_limit_is_relayed() -> TestResult {
    let steps = read_then(Step::response(200, &[], b"ok"));
    let mock = Mock::start(move |_| steps.clone());
    let proxy = proxy_for(&mock, 1024).await;
    let body = pattern(0, 1024);

    let fixed = post_x(&body);
    let (head, _) = exchange(&proxy, &fixed).await?;
    assert_eq!(head.status, 200, "fixed-length body at the limit");

    let chunked = RawClient::request_chunked(
        "POST",
        "/v1/x",
        &[("host", "p")],
        &[&body[..512], &body[512..]],
    );
    let (head, _) = exchange(&proxy, &chunked).await?;
    assert_eq!(head.status, 200, "chunked body at the limit");

    let records = mock.connections();
    assert_eq!(records.len(), 2);
    for record in &records {
        assert_eq!(record.request_body, body);
    }
    Ok(())
}

/// Announces 100 body bytes and sends 10 of them.
fn truncated_request() -> Vec<u8> {
    let mut request = RawClient::request(
        "POST",
        "/v1/x",
        &[("host", "p"), ("content-length", "100")],
        None,
    );
    request.extend_from_slice(b"0123456789");
    request
}

// A body cut short by a client that still listens gets 400 invalid_body, and the request is counted
// as a client abort: the body ended, its framing was not wrong. The client half-closes, so it stays
// in reading position and can see the answer.
#[tokio::test]
async fn truncated_body_gets_400_invalid_body() -> TestResult {
    let mock = Mock::start(|_| vec![Step::Hold]);
    let proxy = proxy_for(&mock, MAX_BODY).await;

    let mut client = client_sending(&proxy, &truncated_request()).await?;
    client.half_close().await?;
    let (head, body) = read_fixed(&mut client).await?;

    assert_eq!(head.status, 400);
    assert_eq!(head.header("connection"), Some("close"));
    assert_eq!(body, error_body(reply::Error::InvalidBody));
    counted_once(&proxy, Outcome::ClientAborted).await?;
    assert_eq!(proxy.pools().requests(Outcome::Rejected), 0);
    assert!(
        mock.connections().is_empty(),
        "an incomplete request must not reach the upstream"
    );
    Ok(())
}

// A client that closes the socket mid-body (nobody left to answer) is an abort.
#[tokio::test]
async fn client_closing_mid_body_is_client_aborted() -> TestResult {
    let mock = Mock::start(|_| vec![Step::Hold]);
    let proxy = proxy_for(&mock, MAX_BODY).await;

    let client = client_sending(&proxy, &truncated_request()).await?;
    client.close().await?;

    counted_once(&proxy, Outcome::ClientAborted).await?;
    assert_eq!(proxy.pools().requests(Outcome::Rejected), 0);
    assert!(mock.connections().is_empty());
    Ok(())
}

// A RESET mid-body is the client going away, not malformed framing: it is counted `ClientAborted`,
// never `Rejected`.
#[tokio::test]
async fn client_reset_mid_body_is_client_aborted_not_rejected() -> TestResult {
    let mock = Mock::start(|_| vec![Step::Hold]);
    let proxy = proxy_for(&mock, MAX_BODY).await;

    let mut client = client_sending(&proxy, &truncated_request()).await?;
    // The proxy has the head and part of the body before the reset arrives: the bytes it read
    // are charged to the budget.
    let budget = proxy.budget();
    eventually("the proxy is reading the body", || budget.used() > 0).await?;
    client.send(b"x").await?;
    client.close_abrupt()?;

    counted_once(&proxy, Outcome::ClientAborted).await?;
    assert_eq!(
        proxy.pools().requests(Outcome::Rejected),
        0,
        "a reset is not malformed framing"
    );
    assert!(mock.connections().is_empty());
    Ok(())
}

/// A chunked request whose body is `chunk_line` and whatever follows it.
fn chunked_with(chunk_line: &str) -> Vec<u8> {
    format!("POST /v1/x HTTP/1.1\r\nhost: p\r\ntransfer-encoding: chunked\r\n\r\n{chunk_line}")
        .into_bytes()
}

/// Sends `request`, expects `400 invalid_body` and the outcome `Rejected`.
async fn assert_malformed_is_rejected(request: &[u8]) -> TestResult {
    let mock = Mock::start(|_| vec![Step::Hold]);
    let proxy = proxy_for(&mock, MAX_BODY).await;

    let (head, body) = exchange(&proxy, request).await?;

    assert_eq!(head.status, 400);
    assert_eq!(head.header("connection"), Some("close"));
    assert_eq!(body, error_body(reply::Error::InvalidBody));
    counted_once(&proxy, Outcome::Rejected).await?;
    assert_eq!(proxy.pools().requests(Outcome::ClientAborted), 0);
    assert!(
        mock.connections().is_empty(),
        "a request that was never complete must not reach the upstream"
    );
    Ok(())
}

// A chunk size that overflows is invalid framing: 400 invalid_body, `Rejected`.
#[tokio::test]
async fn overflowing_chunk_size_gets_400_invalid_body() -> TestResult {
    assert_malformed_is_rejected(&chunked_with("FFFFFFFFFFFFFFFFFFFF\r\n")).await
}

// A chunk size that is not hex is invalid framing: 400 invalid_body, `Rejected`.
#[tokio::test]
async fn non_hex_chunk_size_gets_400_invalid_body() -> TestResult {
    assert_malformed_is_rejected(&chunked_with("zz\r\n")).await
}

// The upstream request is re-framed with a Content-Length, which cannot carry trailers: a chunked
// body that ends with a trailer block is relayed without it, not refused.
#[tokio::test]
async fn request_trailers_are_dropped_and_the_body_relayed() -> TestResult {
    let steps = read_then(Step::response(200, &[], b"ok"));
    let mock = Mock::start(move |_| steps.clone());
    let proxy = proxy_for(&mock, MAX_BODY).await;

    let request = chunked_with("5\r\nhello\r\n0\r\nx-checksum: abc\r\n\r\n");
    let (head, body) = exchange(&proxy, &request).await?;

    assert_eq!(head.status, 200);
    assert_eq!(body, b"ok");
    let records = mock.connections();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].request_body, b"hello");
    let upstream_head = String::from_utf8_lossy(&records[0].request_head).to_ascii_lowercase();
    assert!(
        upstream_head.contains("content-length: 5\r\n"),
        "{upstream_head}"
    );
    assert!(!upstream_head.contains("x-checksum"), "{upstream_head}");
    assert!(
        records[0].trailing.is_empty(),
        "no trailer bytes after the body"
    );
    Ok(())
}

// CONNECT, OPTIONS * and absolute-form targets are 400 unsupported_request.
#[tokio::test]
async fn non_origin_form_target_is_rejected() -> TestResult {
    let mock = Mock::start(|_| vec![Step::Hold]);
    let proxy = proxy_for(&mock, MAX_BODY).await;
    let requests: [(&str, &[u8]); 3] = [
        (
            "CONNECT",
            b"CONNECT host:443 HTTP/1.1\r\nhost: host:443\r\n\r\n",
        ),
        ("OPTIONS *", b"OPTIONS * HTTP/1.1\r\nhost: p\r\n\r\n"),
        (
            "absolute-form",
            b"GET http://x/y HTTP/1.1\r\nhost: x\r\n\r\n",
        ),
    ];

    for (name, request) in requests {
        let (head, body) = exchange(&proxy, request).await?;
        assert_eq!(head.status, 400, "{name}");
        assert_eq!(body, error_body(reply::Error::UnsupportedRequest), "{name}");
    }
    assert!(mock.connections().is_empty());
    Ok(())
}

// `CONNECT` is refused by its method, not only by its usual authority-form target: with a path for
// a target it would otherwise reach an engine that cannot tunnel.
#[tokio::test]
async fn connect_with_an_origin_form_target_is_rejected() -> TestResult {
    let mock = Mock::start(|_| vec![Step::Hold]);
    let proxy = proxy_for(&mock, MAX_BODY).await;

    let (head, body) = exchange(&proxy, b"CONNECT /v1/x HTTP/1.1\r\nhost: p\r\n\r\n").await?;

    assert_eq!(head.status, 400);
    assert_eq!(body, error_body(reply::Error::UnsupportedRequest));
    counted_once(&proxy, Outcome::Rejected).await?;
    assert!(mock.connections().is_empty());
    Ok(())
}
