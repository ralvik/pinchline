//! Relay of complete exchanges byte for byte, and how the upstream connection ends after one.

use std::io;

use crate::common::{
    CloseKind, Head, IO_TIMEOUT, Mock, RawClient, Step, TestResult, client_sending, eventually,
    exchange, in_flight_drained, pattern, post_x, read_all_chunks, read_then,
};
use crate::{
    MAX_BODY, SMALL_RECV, big_request, early_413_body, json_body, models_request, proxy_for,
};
use pinchline::metrics::Outcome;

// The request body reaches the upstream, and status and body come back, byte for byte.
#[tokio::test]
async fn unary_post_is_relayed_byte_exact() -> TestResult {
    let request_body = json_body(4000);
    let response_body = pattern(0, 64 * 1024);
    let steps = read_then(Step::response(
        200,
        &[("content-type", "application/json"), ("x-engine", "mock")],
        &response_body,
    ));
    let mock = Mock::start(move |_| steps.clone());
    let proxy = proxy_for(&mock, MAX_BODY).await;

    let request = RawClient::request(
        "POST",
        "/v1/chat/completions",
        &[("host", "proxy.test"), ("content-type", "application/json")],
        Some(&request_body),
    );
    let (head, body) = exchange(&proxy, &request).await?;

    assert_eq!(head.status, 200);
    assert_eq!(head.header("content-type"), Some("application/json"));
    assert_eq!(head.header("x-engine"), Some("mock"));
    assert_eq!(body, response_body, "response body must be byte-identical");
    let record = &mock.connections()[0];
    assert_eq!(
        record.request_body, request_body,
        "request body must be byte-identical"
    );
    Ok(())
}

// Upstream 4xx and 5xx responses are relayed verbatim, never rewritten by the proxy.
#[tokio::test]
async fn upstream_error_status_is_relayed_verbatim() -> TestResult {
    let engine_error = br#"{"error":{"message":"engine says no","type":"engine_type","param":null,"code":"engine_code"}}"#;
    let cases: Vec<(u16, Vec<(&str, &str)>)> = vec![
        (400, vec![]),
        (404, vec![("x-engine", "mock")]),
        (500, vec![]),
        // 17 s is a value the proxy's own rotating Retry-After (1, 2, 3) can never produce.
        (503, vec![("retry-after", "17")]),
    ];
    let scripts: Vec<Vec<Step>> = cases
        .iter()
        .map(|(status, headers)| read_then(Step::response(*status, headers, engine_error)))
        .collect();
    let mock = Mock::start(move |idx| scripts.get(idx).cloned().unwrap_or_default());
    let proxy = proxy_for(&mock, MAX_BODY).await;

    for (status, headers) in &cases {
        let request = post_x(b"{}");
        let (head, body) = exchange(&proxy, &request).await?;
        assert_eq!(head.status, *status);
        assert_eq!(body, engine_error, "status {status}: body must not change");
        for (name, value) in headers {
            assert_eq!(head.header(name), Some(*value), "status {status}: {name}");
        }
    }
    Ok(())
}

// An SSE stream (head, chunks, pings, comment lines) arrives byte-identical.
#[tokio::test]
async fn sse_stream_is_relayed_byte_exact() -> TestResult {
    let events: [&[u8]; 4] = [
        b"data: {\"choices\":[{\"delta\":{\"content\":\"Hel\"}}]}\n\n",
        b": a comment line\n\n",
        "data: {\"choices\":[{\"delta\":{\"content\":\"lo \u{e8}\"}}]}\n\n".as_bytes(),
        b"data: [DONE]\n\n",
    ];
    let mut steps = read_then(vec![Step::SseHead]);
    steps.push(Step::Chunk(events[0].to_vec()));
    steps.push(Step::Ping);
    steps.push(Step::Chunk(events[1].to_vec()));
    steps.push(Step::Chunk(events[2].to_vec()));
    steps.push(Step::Chunk(events[3].to_vec()));
    steps.push(Step::EndChunks);
    let mock = Mock::start(move |_| steps.clone());
    let proxy = proxy_for(&mock, MAX_BODY).await;

    let request = RawClient::request(
        "POST",
        "/v1/chat/completions",
        &[("host", "p")],
        Some(br#"{"model":"m","stream":true}"#),
    );
    let mut client = client_sending(&proxy, &request).await?;
    let head = client.read_head().await?;
    let relayed = read_all_chunks(&mut client).await?;

    assert_eq!(head.status, 200);
    assert_eq!(
        head.header("content-type"),
        Some("text/event-stream; charset=utf-8"),
        "media type and parameters must reach the client intact"
    );
    assert_eq!(head.header("content-length"), None);
    let ping: &[u8] = b": ping\n\n";
    let expected = [events[0], ping, events[1], events[2], events[3]].concat();
    assert_eq!(relayed, expected, "SSE bytes must be byte-identical");
    Ok(())
}

// A 204 from the upstream is relayed as a 204, not turned into a 502.
#[tokio::test]
async fn no_content_204_is_relayed_not_502() -> TestResult {
    let steps = read_then(vec![Step::head(204, &[("x-engine", "mock")])]);
    let mock = Mock::start(move |_| steps.clone());
    let proxy = proxy_for(&mock, MAX_BODY).await;

    let mut client = RawClient::connect(proxy.addr()).await?;
    for round in 0..2 {
        // The second round proves nothing was left behind in the framing of the first.
        client.send(&post_x(b"{}")).await?;
        let head = client.read_head().await?;
        assert_eq!(head.status, 204, "round {round}");
        assert_eq!(head.header("x-engine"), Some("mock"));
        assert_eq!(head.header("content-length"), None);
        assert_eq!(head.header("transfer-encoding"), None);
    }
    Ok(())
}

// A HEAD response keeps its Content-Length and carries no body, not a 502.
#[tokio::test]
async fn head_response_is_relayed_not_502() -> TestResult {
    let steps = read_then(vec![Step::head(
        200,
        &[
            ("content-type", "application/json"),
            ("content-length", "1234"),
        ],
    )]);
    let mock = Mock::start(move |_| steps.clone());
    let proxy = proxy_for(&mock, MAX_BODY).await;

    let mut client = RawClient::connect(proxy.addr()).await?;
    for round in 0..2 {
        client.send(&models_request("HEAD")).await?;
        let head = client.read_head().await?;
        assert_eq!(head.status, 200, "round {round}");
        assert_eq!(head.header("content-length"), Some("1234"));
        assert_eq!(head.header("content-type"), Some("application/json"));
    }
    Ok(())
}

// A 200 with Content-Length 0 is relayed with an empty body, not a 502.
#[tokio::test]
async fn content_length_zero_is_relayed_not_502() -> TestResult {
    let steps = read_then(Step::response(
        200,
        &[("content-type", "application/json")],
        b"",
    ));
    let mock = Mock::start(move |_| steps.clone());
    let proxy = proxy_for(&mock, MAX_BODY).await;

    let request = models_request("GET");
    let (head, body) = exchange(&proxy, &request).await?;

    assert_eq!(head.status, 200);
    assert_eq!(head.header("content-length"), Some("0"));
    assert_eq!(
        body,
        [] as [u8; 0],
        "a 200 with content-length 0 has no body"
    );
    Ok(())
}

// ---------------------------------------------------------------------------------------
// How the upstream connection ends
// ---------------------------------------------------------------------------------------

#[derive(Clone, Copy)]
enum Framing {
    Length,
    Chunked,
    Empty,
}

/// A chunked response whose body ends with a trailer block.
///
/// The trailers end the body: hyper's server stops polling after them, so only the trailers frame
/// itself can mark the exchange complete.
fn chunked_with_trailers() -> Vec<Step> {
    vec![
        Step::head(200, &[("transfer-encoding", "chunked"), ("trailer", "x-t")]),
        Step::Chunk(b"hello".to_vec()),
        Step::Raw(b"0\r\nx-t: 1\r\n\r\n".to_vec()),
    ]
}

async fn read_response(client: &mut RawClient, framing: Framing) -> io::Result<Head> {
    let head = client.read_head().await?;
    match framing {
        Framing::Length => {
            client.read_body_content_length(&head).await?;
        }
        Framing::Chunked => {
            read_all_chunks(client).await?;
        }
        Framing::Empty => {}
    }
    Ok(head)
}

async fn upstream_close_kind(
    request: &[u8],
    response: Vec<Step>,
    framing: Framing,
) -> TestResult<CloseKind> {
    let steps = read_then(response);
    let mock = Mock::start(move |_| steps.clone());
    let proxy = proxy_for(&mock, MAX_BODY).await;
    let mut client = client_sending(&proxy, request).await?;
    read_response(&mut client, framing).await?;
    // The client has the whole response; now the proxy must have let go of the upstream.
    mock.wait_closed(0, IO_TIMEOUT).await?;
    in_flight_drained(&proxy).await?;
    Ok(mock.close_kind(0).await)
}

// Every complete response closes the upstream with FIN, never with a reset.
#[tokio::test]
async fn clean_exchange_closes_upstream_with_fin() -> TestResult {
    let post = post_x(b"{}");
    let get = models_request("GET");
    let head = models_request("HEAD");
    let chunked_response = vec![
        Step::head(200, &[("transfer-encoding", "chunked")]),
        Step::Chunk(b"hello".to_vec()),
        Step::Chunk(b" world".to_vec()),
        Step::EndChunks,
    ];
    let cases: Vec<(&str, &Vec<u8>, Vec<Step>, Framing)> = vec![
        (
            "content-length body",
            &post,
            Step::response(200, &[], &pattern(0, 1000)),
            Framing::Length,
        ),
        ("chunked body", &post, chunked_response, Framing::Chunked),
        (
            "chunked body with trailers",
            &post,
            chunked_with_trailers(),
            Framing::Chunked,
        ),
        ("204", &post, vec![Step::head(204, &[])], Framing::Empty),
        (
            "HEAD",
            &head,
            vec![Step::head(200, &[("content-length", "42")])],
            Framing::Empty,
        ),
        (
            "content-length 0",
            &get,
            Step::response(200, &[], b""),
            Framing::Length,
        ),
    ];
    for (name, request, response, framing) in cases {
        let kind = upstream_close_kind(request, response, framing)
            .await
            .map_err(|err| format!("case {name}: {err}"))?;
        assert_eq!(kind, CloseKind::Fin, "case {name}");
    }
    Ok(())
}

// Completed is counted for every way a response can end: fixed length, chunked, the empty responses
// hyper never polls a body for (204, HEAD, content-length 0) and an early 413 relayed whole. Each
// case has its own proxy, so the counters start from zero.
#[tokio::test]
async fn completed_response_is_counted_completed() -> TestResult {
    let post = post_x(b"{}");
    let head = models_request("HEAD");
    let reject = early_413_body();
    let mut early = vec![Step::ReadHead];
    early.extend(Step::response(
        413,
        &[("content-type", "application/json")],
        &reject,
    ));
    let cases: Vec<(&str, Vec<u8>, Vec<Step>, Framing)> = vec![
        (
            "fixed length",
            post.clone(),
            read_then(Step::response(200, &[], &pattern(0, 3000))),
            Framing::Length,
        ),
        (
            "chunked",
            post.clone(),
            read_then(vec![
                Step::head(200, &[("transfer-encoding", "chunked")]),
                Step::Chunk(b"one".to_vec()),
                Step::Chunk(b"two".to_vec()),
                Step::EndChunks,
            ]),
            Framing::Chunked,
        ),
        (
            "chunked with trailers",
            post.clone(),
            read_then(chunked_with_trailers()),
            Framing::Chunked,
        ),
        (
            "204 no content",
            post.clone(),
            read_then(vec![Step::head(204, &[])]),
            Framing::Empty,
        ),
        (
            "response to HEAD",
            head,
            read_then(vec![Step::head(200, &[("content-length", "1234")])]),
            Framing::Empty,
        ),
        (
            "content-length 0",
            post.clone(),
            read_then(Step::response(200, &[], b"")),
            Framing::Length,
        ),
        (
            "early 413 relayed whole",
            big_request(),
            early,
            Framing::Length,
        ),
    ];

    for (name, request, steps, framing) in cases {
        let mock = Mock::builder()
            .recv_buffer(SMALL_RECV)
            .start(move |_| steps.clone());
        let proxy = proxy_for(&mock, MAX_BODY).await;
        let mut client = client_sending(&proxy, &request).await?;
        read_response(&mut client, framing).await?;
        eventually(&format!("{name}: the request is counted completed"), || {
            proxy.pools().requests(Outcome::Completed) == 1
        })
        .await?;
        in_flight_drained(&proxy).await?;
        assert_eq!(
            proxy.pools().requests(Outcome::ClientAborted),
            0,
            "{name}: a finished response must never be recorded as an abort"
        );
        assert_eq!(
            proxy.pools().requests(Outcome::UpstreamError),
            0,
            "{name}: a finished response is not an upstream error"
        );
    }
    Ok(())
}
