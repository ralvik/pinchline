//! Self-test of the scriptable mock engine and the raw client.
//!
//! A wrong mock turns every later test falsely green, so it is proven here without the proxy:
//! the raw client plays the part of the proxy. Real loopback sockets, one current-thread
//! runtime, time never paused, no sleeps: every wait is an event under a generous timeout.

mod common;

use std::io::ErrorKind;
use std::sync::Arc;
use std::time::Duration;

use common::{
    BodyLen, CloseHow, CloseKind, FirstEnd, Mock, RawClient, Step, TestResult, closed_port,
    eventually, pattern, pattern_mismatch, read_then,
};
use tokio::sync::Notify;
use tokio::time::{Instant, timeout, timeout_at};

const WAIT: Duration = Duration::from_secs(5);
/// How long "nothing happens" is observed: long enough for a wrongly recorded close to show up.
const ABSENCE: Duration = Duration::from_millis(100);

#[tokio::test]
async fn closed_port_refuses_connects_while_the_guard_lives() -> TestResult {
    let refused = closed_port()?;

    for attempt in 1..=2 {
        let connect = timeout(WAIT, tokio::net::TcpStream::connect(refused.addr())).await?;
        let error = connect.expect_err("nothing listens on a closed port");
        assert_eq!(
            error.kind(),
            ErrorKind::ConnectionRefused,
            "attempt {attempt}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn steps_run_in_order_and_chunks_decode() -> TestResult {
    let mock = Mock::start(|_| {
        read_then(vec![
            Step::SseHead,
            Step::Chunk(b"hello".to_vec()),
            Step::Ping,
            // A chunk split over two raw writes, ending mid-line in between.
            Step::Raw(b"3\r\nab".to_vec()),
            Step::Raw(b"c\r\n".to_vec()),
            Step::EndChunks,
        ])
    });
    let mut client = RawClient::connect(mock.addr()).await?;
    client
        .send(&RawClient::request(
            "POST",
            "/v1/x",
            &[("host", "m")],
            Some(b"{}"),
        ))
        .await?;

    let head = client.read_head().await?;
    assert_eq!(head.status, 200);
    assert_eq!(
        head.header("content-type"),
        Some("text/event-stream; charset=utf-8")
    );
    assert_eq!(head.header("transfer-encoding"), Some("chunked"));
    assert_eq!(client.read_chunk().await?, Some(b"hello".to_vec()));
    assert_eq!(client.read_chunk().await?, Some(b": ping\n\n".to_vec()));
    assert_eq!(client.read_chunk().await?, Some(b"abc".to_vec()));
    assert_eq!(client.read_chunk().await?, None);

    let record = &mock.connections()[0];
    assert_eq!(record.steps_completed, 8);
    assert_eq!(
        mock.chunks_emitted(),
        2,
        "Chunk and Ping count, Raw does not"
    );
    Ok(())
}

// `start_by_request` reads head and body first and only then chooses the steps, from the request
// line, the path and the body, and the connection index; what it read is recorded as for
// `read_request`, so a script that follows needs no read step of its own.
#[tokio::test]
async fn start_by_request_chooses_the_script_from_the_request_it_read() -> TestResult {
    let mock = Mock::start_by_request(|index, request| {
        assert_eq!(request.request_line().split(' ').count(), 3);
        match (request.method(), request.path()) {
            ("GET", "/health") => Step::response(200, &[], b"up"),
            ("POST", "/v1/x") if request.body_contains(r#""n":2"#) => {
                Step::response(202, &[], format!("two on {index}").as_bytes())
            }
            ("POST", "/v1/x") => Step::response(201, &[], request.body()),
            _ => Step::response(404, &[], b""),
        }
    });
    let requests = [
        (RawClient::request("GET", "/health", &[], None), 200, "up"),
        (
            RawClient::request("POST", "/v1/x", &[], Some(br#"{"n":1}"#)),
            201,
            r#"{"n":1}"#,
        ),
        (
            RawClient::request("POST", "/v1/x", &[], Some(br#"{"n":2}"#)),
            202,
            "two on 2",
        ),
        (RawClient::request("GET", "/other", &[], None), 404, ""),
    ];

    for (index, (request, status, body)) in requests.iter().enumerate() {
        let mut client = RawClient::connect(mock.addr()).await?;
        client.send(request).await?;
        let head = client.read_head().await?;
        assert_eq!(head.status, *status, "request {index}");
        assert_eq!(
            client.read_body_content_length(&head).await?,
            body.as_bytes(),
            "request {index}"
        );
    }

    let records = mock.connections();
    assert!(
        records[0]
            .request_head
            .starts_with(b"GET /health HTTP/1.1\r\n")
    );
    assert_eq!(records[1].request_body, br#"{"n":1}"#);
    assert_eq!(
        records[2].steps_completed, 4,
        "two reads, then the head and the body of the answer"
    );
    Ok(())
}

#[tokio::test]
async fn fixed_length_response_and_head_headers() -> TestResult {
    let mock = Mock::start(|_| {
        vec![
            Step::ReadHead,
            Step::head(200, &[("Content-Length", "5"), ("X-Mock", "yes")]),
            Step::Body(b"world".to_vec()),
        ]
    });
    let mut client = RawClient::connect(mock.addr()).await?;
    client
        .send(&RawClient::request("GET", "/", &[], None))
        .await?;

    let head = client.read_head().await?;
    assert_eq!(head.status, 200);
    assert_eq!(head.header("x-mock"), Some("yes"));
    assert!(
        head.raw.starts_with(b"HTTP/1.1 200 OK\r\n") && head.raw.ends_with(b"\r\n\r\n"),
        "raw is the exact head: {:?}",
        String::from_utf8_lossy(&head.raw)
    );
    assert_eq!(client.read_body_content_length(&head).await?, b"world");
    Ok(())
}

#[tokio::test]
async fn records_content_length_body_byte_exact() -> TestResult {
    let mock = Mock::start(|_| read_then(vec![Step::head(200, &[("content-length", "0")])]));
    // Binary payload that contains a blank line and a NUL: it must not be mistaken for a head.
    let body: Vec<u8> = b"\x00\xff\r\n\r\nGET / HTTP/1.1\r\n\r\n\x80".to_vec();
    let request = RawClient::request("POST", "/p", &[("x-a", " spaced ")], Some(&body));
    let head_len = request.len() - body.len();

    let mut client = RawClient::connect(mock.addr()).await?;
    // Head and body in one write, so the mock must split them itself.
    client.send(&request).await?;
    client.read_head().await?;

    let record = &mock.connections()[0];
    assert_eq!(record.request_head, request[..head_len]);
    assert_eq!(record.request_body, body);
    assert_eq!(record.trailing, Vec::<u8>::new());
    Ok(())
}

#[tokio::test]
async fn records_chunked_body_with_extensions_and_trailers_as_on_the_wire() -> TestResult {
    let mock = Mock::start(|_| {
        vec![
            Step::ReadHead,
            Step::ReadBody(BodyLen::Chunked),
            Step::head(200, &[("content-length", "0")]),
        ]
    });
    let head = b"POST /c HTTP/1.1\r\ntransfer-encoding: chunked\r\n\r\n";
    let body = b"4;ext=1\r\nWiki\r\n5\r\npedia\r\n0\r\nx-trailer: 1\r\n\r\n";
    let mut client = RawClient::connect(mock.addr()).await?;
    // Sent in two writes, the second one cutting a chunk in half.
    client.send(head).await?;
    client.send(&body[..9]).await?;
    client.send(&body[9..]).await?;
    client.read_head().await?;

    let record = &mock.connections()[0];
    assert_eq!(record.request_head, head);
    assert_eq!(record.request_body, body);

    // The client-side builder produces what the mock parses.
    let built = RawClient::request_chunked("POST", "/c", &[], &[b"ab", b"", b"cde"]);
    assert!(built.ends_with(b"2\r\nab\r\n3\r\ncde\r\n0\r\n\r\n"));
    Ok(())
}

#[tokio::test]
async fn exact_body_leaves_extra_bytes_as_trailing() -> TestResult {
    let mock = Mock::start(|_| {
        vec![
            Step::ReadHead,
            Step::ReadBody(BodyLen::Exact(3)),
            Step::head(200, &[("content-length", "0")]),
        ]
    });
    let mut client = RawClient::connect(mock.addr()).await?;
    client.send(b"POST / HTTP/1.1\r\n\r\nabcEXTRA").await?;
    client.read_head().await?;

    let record = &mock.connections()[0];
    assert_eq!(record.request_body, b"abc");
    assert_eq!(record.trailing, b"EXTRA");
    Ok(())
}

/// A script that reads the head, then holds the connection open.
fn hold_script(_: usize) -> Vec<Step> {
    vec![Step::ReadHead, Step::Hold]
}

#[tokio::test]
async fn close_kind_fin_only() -> TestResult {
    let mock = Mock::start(hold_script);
    let mut client = RawClient::connect(mock.addr()).await?;
    client.send(b"GET / HTTP/1.1\r\n\r\n").await?;
    // An unknown connection also reads as open.
    mock.wait_accepted(1, WAIT).await?;
    assert_eq!(mock.close_kind(0).await, CloseKind::Open);

    client.close().await?;
    let closed = mock.wait_closed(0, WAIT).await?;
    assert_eq!(closed.first, FirstEnd::Eof);
    assert_eq!(mock.close_kind(0).await, CloseKind::Fin);
    Ok(())
}

#[tokio::test]
async fn close_kind_reset_only() -> TestResult {
    let mock = Mock::start(hold_script);
    let mut client = RawClient::connect(mock.addr()).await?;
    client.send(b"GET / HTTP/1.1\r\n\r\n").await?;
    mock.wait_accepted(1, WAIT).await?;

    client.close_abrupt()?;
    let closed = mock.wait_closed(0, WAIT).await?;
    assert!(
        matches!(closed.first, FirstEnd::Error(_)),
        "a reset is a read error, got {:?}",
        closed.first
    );
    assert_eq!(mock.close_kind(0).await, CloseKind::Reset);
    Ok(())
}

#[tokio::test]
async fn close_kind_sees_reset_that_follows_fin() -> TestResult {
    let mock = Mock::start(hold_script);
    let mut client = RawClient::connect(mock.addr()).await?;
    client.send(b"GET / HTTP/1.1\r\n\r\n").await?;

    // The mock sees the FIN first and has no reason to look further...
    client.half_close().await?;
    let closed = mock.wait_closed(0, WAIT).await?;
    assert_eq!(closed.first, FirstEnd::Eof);

    // ...then the reset arrives. A classifier that stops at "read == 0" calls this `Fin`.
    client.close_abrupt()?;
    assert_eq!(mock.close_kind(0).await, CloseKind::Reset);
    Ok(())
}

#[tokio::test]
async fn close_kind_sees_reset_that_follows_fin_back_to_back() -> TestResult {
    let mock = Mock::start(hold_script);
    let mut client = RawClient::connect(mock.addr()).await?;
    client.send(b"GET / HTTP/1.1\r\n\r\n").await?;
    mock.wait_accepted(1, WAIT).await?;

    // FIN and reset leave before the mock task runs again: whichever it reads first, the
    // connection is a reset.
    client.half_close().await?;
    client.close_abrupt()?;
    mock.wait_closed(0, WAIT).await?;
    assert_eq!(mock.close_kind(0).await, CloseKind::Reset);
    Ok(())
}

#[tokio::test]
async fn close_kind_local() -> TestResult {
    let mock = Mock::start(|idx| {
        vec![Step::Close(if idx == 0 {
            CloseHow::Fin
        } else {
            CloseHow::Reset
        })]
    });
    let mut first = RawClient::connect(mock.addr()).await?;
    assert!(
        first.read_to_end().await?.is_empty(),
        "local FIN reads as EOF"
    );
    let mut second = RawClient::connect(mock.addr()).await?;
    let (data, end) = second.read_until_end().await;
    assert_eq!(data, Vec::<u8>::new());
    assert_eq!(
        end,
        Some(ErrorKind::ConnectionReset),
        "local reset is seen as a reset"
    );

    assert_eq!(mock.close_kind(0).await, CloseKind::Local);
    assert_eq!(mock.close_kind(1).await, CloseKind::Local);
    assert_eq!(mock.connections()[1].local_close, Some(CloseHow::Reset));
    assert_eq!(mock.wait_closed(0, WAIT).await?.first, FirstEnd::Local);
    Ok(())
}

#[tokio::test]
async fn bytes_written_before_a_reset_stay_readable() -> TestResult {
    let response: &[u8] = b"HTTP/1.1 413 Payload Too Large\r\ncontent-length: 2\r\n\r\n{}";
    let mock =
        Mock::start(move |_| vec![Step::Raw(response.to_vec()), Step::Close(CloseHow::Reset)]);
    let mut client = RawClient::connect(mock.addr()).await?;
    // Wait for the reset before reading, so the data sits behind it in the receive queue.
    mock.wait_closed(0, WAIT).await?;
    let (data, end) = client.read_until_end().await;
    assert_eq!(
        data, response,
        "data received before the reset is kept (end: {end:?})"
    );
    assert_eq!(end, Some(ErrorKind::ConnectionReset));
    Ok(())
}

#[tokio::test]
async fn wait_closed_stamps_the_close_inside_the_mock_task() -> TestResult {
    let mock = Mock::start(hold_script);
    let mut client = RawClient::connect(mock.addr()).await?;
    client.send(b"GET / HTTP/1.1\r\n\r\n").await?;
    mock.wait_accepted(1, WAIT).await?;

    let before = Instant::now();
    client.close().await?;
    // Nobody waits in `wait_closed` yet, so a stamp that is already there was taken by the mock
    // task itself and not at the wake-up of a waiter.
    let stamped = timeout(WAIT, async {
        loop {
            if let Some(closed) = mock.connections()[0].closed {
                break closed;
            }
            tokio::task::yield_now().await;
        }
    })
    .await?;
    let observed = Instant::now();

    let closed = mock.wait_closed(0, WAIT).await?;
    assert_eq!(
        closed.at, stamped.at,
        "a waiter reports the stamp, not its own wake-up"
    );
    assert!(
        before <= stamped.at && stamped.at <= observed,
        "the stamp lies between the close and the first look at it"
    );
    assert!(closed.at >= mock.connections()[0].accepted_at);
    Ok(())
}

#[tokio::test]
async fn wait_closed_times_out_while_nobody_closes() -> TestResult {
    let mock = Mock::start(hold_script);
    let mut client = RawClient::connect(mock.addr()).await?;
    client.send(b"GET / HTTP/1.1\r\n\r\n").await?;
    mock.wait_accepted(1, WAIT).await?;

    assert!(
        mock.wait_closed(0, ABSENCE).await.is_err(),
        "a connection nobody closes does not close"
    );
    assert!(
        mock.wait_closed(7, ABSENCE).await.is_err(),
        "a connection that was never accepted never closes"
    );
    assert_eq!(mock.open_connections(), 1);
    Ok(())
}

#[tokio::test]
async fn hold_waits_for_the_close_of_the_other_side() -> TestResult {
    let mock = Mock::start(hold_script);
    let mut client = RawClient::connect(mock.addr()).await?;
    client.send(b"GET / HTTP/1.1\r\n\r\n").await?;
    mock.wait_accepted(1, WAIT).await?;
    assert_eq!(mock.open_connections(), 1);

    // Still held: no first end was recorded by itself.
    assert!(
        mock.wait_closed(0, ABSENCE).await.is_err(),
        "a held connection has no first end"
    );
    client.close().await?;
    mock.wait_closed(0, WAIT).await?;
    assert_eq!(mock.open_connections(), 0);
    Ok(())
}

#[tokio::test]
async fn emit_counts_chunks_and_carries_the_remainder() -> TestResult {
    let mock = Mock::start(|_| {
        vec![
            Step::SseHead,
            Step::Emit {
                total: 2500,
                chunk: 1000,
                per_second: 1000,
            },
            Step::EndChunks,
        ]
    });
    let mut client = RawClient::connect(mock.addr()).await?;
    client.read_head().await?;
    let mut sizes = Vec::new();
    while let Some(chunk) = client.read_chunk().await? {
        sizes.push(chunk.len());
    }
    assert_eq!(sizes, [1000, 1000, 500]);
    assert_eq!(mock.chunks_emitted(), 3);
    Ok(())
}

#[tokio::test]
async fn emit_stops_when_the_peer_closes() -> TestResult {
    let mock = Mock::start(|_| {
        vec![
            Step::SseHead,
            Step::Emit {
                total: 1_000_000,
                chunk: 10,
                per_second: 200,
            },
        ]
    });
    let mut client = RawClient::connect(mock.addr()).await?;
    client.read_head().await?;
    for _ in 0..3 {
        assert!(client.read_chunk().await?.is_some());
    }
    client.close_abrupt()?;
    mock.wait_closed(0, WAIT).await?;
    let emitted = mock.chunks_emitted();
    assert!(
        (3..1000).contains(&emitted),
        "stopped early, emitted {emitted}"
    );
    Ok(())
}

// Regression guard: a paced `Emit` or `EmitRaw` ends its script at the peer's close, without
// waiting for its next tick. A script stopped by a close records nothing, so its end is seen
// through the steps it drops, one of which holds a clone of `gate`. At one write per second the
// next tick is due no earlier than `PERIOD` after `started`, so a script that sits out the tick
// cannot meet the deadline. Fails if the tick wait ignores the close.
#[tokio::test]
async fn paced_emit_ends_at_the_peer_close_without_waiting_for_the_tick() -> TestResult {
    const PERIOD: Duration = Duration::from_secs(1);
    let emit = Step::Emit {
        total: 20,
        chunk: 10,
        per_second: 1,
    };
    let emit_raw = Step::EmitRaw {
        total: 20,
        chunk: 10,
        per_second: 1,
    };
    for paced in [emit, emit_raw] {
        let name = format!("{paced:?}");
        let gate = Arc::new(Notify::new());
        let script_gate = Arc::clone(&gate);
        let mock =
            Mock::start(move |_| vec![paced.clone(), Step::WaitFor(Arc::clone(&script_gate))]);
        let started = Instant::now();
        let mut client = RawClient::connect(mock.addr()).await?;
        // The first write is immediate; the script then waits for the second tick.
        client.read_some(1).await?;
        // This test, the script factory and the connection's remaining steps.
        assert_eq!(Arc::strong_count(&gate), 3, "{name} is still running");

        client.close_abrupt()?;
        timeout_at(
            started + PERIOD,
            eventually("the script ended", || Arc::strong_count(&gate) == 2),
        )
        .await
        .map_err(|_late| format!("{name} outlived the close until its next tick"))??;
    }
    Ok(())
}

#[tokio::test]
async fn wait_for_blocks_until_notified() -> TestResult {
    let gate = Arc::new(Notify::new());
    let script_gate = Arc::clone(&gate);
    let mock = Mock::start(move |_| {
        vec![
            Step::SseHead,
            Step::WaitFor(Arc::clone(&script_gate)),
            Step::Chunk(b"late".to_vec()),
        ]
    });
    let mut client = RawClient::connect(mock.addr()).await?;
    client.read_head().await?;
    assert_eq!(mock.chunks_emitted(), 0);

    // A notification sent before anyone waits is not lost.
    gate.notify_one();
    assert_eq!(client.read_chunk().await?, Some(b"late".to_vec()));
    Ok(())
}

#[tokio::test]
async fn never_read_keeps_bytes_in_the_kernel_and_still_sees_the_close() -> TestResult {
    let mock = Mock::builder()
        .recv_buffer(4096)
        .start(|_| vec![Step::NeverRead, Step::Hold]);
    let mut client = RawClient::connect(mock.addr()).await?;
    client.send(b"POST / HTTP/1.1\r\n\r\npayload").await?;
    mock.wait_accepted(1, WAIT).await?;
    assert!(
        mock.connections()[0].trailing.is_empty(),
        "nothing was read"
    );

    client.close().await?;
    let closed = mock.wait_closed(0, WAIT).await?;
    assert!(matches!(closed.first, FirstEnd::Eof | FirstEnd::Error(_)));
    assert!(
        mock.connections()[0].trailing.is_empty(),
        "still nothing was read"
    );
    Ok(())
}

#[tokio::test]
async fn recv_buffer_is_applied_to_both_sides() -> TestResult {
    let small = Mock::builder()
        .recv_buffer(4096)
        .start(|_| vec![Step::Hold]);
    let normal = Mock::start(|_| vec![Step::Hold]);
    let _small_peer = RawClient::connect(small.addr()).await?;
    let _normal_peer = RawClient::connect(normal.addr()).await?;
    small.wait_accepted(1, WAIT).await?;
    normal.wait_accepted(1, WAIT).await?;

    // Linux doubles what it is given and every system has a floor: `>=` on the request,
    // and the small buffer must be smaller than the default one.
    let small_size = small.accepted_recv_buffer(0)?;
    assert!(
        small_size >= 4096,
        "SO_RCVBUF on the listener: {small_size}"
    );
    assert!(
        small_size < normal.accepted_recv_buffer(0)?,
        "the small buffer must differ from the default one"
    );

    let client = RawClient::connect_with_recv_buffer(small.addr(), 4096).await?;
    assert!(client.recv_buffer_size()? >= 4096);
    let default_client = RawClient::connect(small.addr()).await?;
    assert!(client.recv_buffer_size()? < default_client.recv_buffer_size()?);
    Ok(())
}

#[tokio::test]
async fn client_helpers_read_some_exact_and_half_close() -> TestResult {
    let mock = Mock::start(|_| {
        vec![
            Step::ReadHead,
            Step::Raw(b"0123456789".to_vec()),
            Step::Hold,
        ]
    });
    let mut client = RawClient::connect(mock.addr()).await?;
    client.send(b"GET / HTTP/1.1\r\n\r\n").await?;
    assert_eq!(client.read_exact(4).await?, b"0123");
    let some = client.read_some(3).await?;
    assert!(!some.is_empty() && some.len() <= 3 && b"456".starts_with(&some));
    client.half_close().await?;
    // The mock holds until the client ends the connection; the FIN of the half close does end it.
    assert!(
        mock.wait_closed(0, WAIT).await.is_ok(),
        "the FIN of a half close is a close"
    );
    Ok(())
}

// Regression guard: `EmitRaw` continues the pattern from one write to the next. 2500 bytes in
// writes of 1000: neither is a multiple of the 251-byte period, so a write that restarts the
// pattern breaks it at byte 1000. Fails if the offset does not advance between writes.
#[tokio::test]
async fn emit_raw_writes_the_pattern_across_chunks() -> TestResult {
    const TOTAL: usize = 2500;
    let mock = Mock::start(|_| {
        vec![
            Step::ReadHead,
            Step::head(200, &[("content-length", "2500")]),
            Step::EmitRaw {
                total: TOTAL,
                chunk: 1000,
                per_second: 100,
            },
        ]
    });
    let mut client = RawClient::connect(mock.addr()).await?;
    let started = Instant::now();
    client.send(b"GET / HTTP/1.1\r\n\r\n").await?;

    let head = client.read_head().await?;
    let body = client.read_body_content_length(&head).await?;

    assert_eq!(
        pattern_mismatch(0, &body),
        None,
        "the body follows the pattern"
    );
    assert_eq!(body, pattern(0, TOTAL));
    // Three writes at 100 per second: the first is immediate, each of the other two waits for a
    // tick of 10 ms.
    assert!(
        started.elapsed() >= Duration::from_millis(20),
        "paced writes: {:?}",
        started.elapsed()
    );
    assert_eq!(mock.chunks_emitted(), 0, "raw writes are not HTTP chunks");
    Ok(())
}

// Regression guard: `send_buffer` sets `SO_SNDBUF` on the accepted socket, and the recorded value
// is what that socket reports. Fails if the option is not applied to the accepted socket.
#[tokio::test]
async fn send_buffer_is_set_on_the_accepted_socket() -> TestResult {
    const REQUESTED: u32 = 4096;
    let small = Mock::builder()
        .send_buffer(REQUESTED)
        .start(|_| vec![Step::Hold]);
    let normal = Mock::start(|_| vec![Step::Hold]);
    let _small_peer = RawClient::connect(small.addr()).await?;
    let _normal_peer = RawClient::connect(normal.addr()).await?;
    small.wait_accepted(1, WAIT).await?;
    normal.wait_accepted(1, WAIT).await?;

    let recorded = small.connections()[0]
        .send_buffer
        .ok_or("the builder set a send buffer, so one is recorded")?;
    assert_eq!(
        recorded,
        small.accepted_send_buffer(0)?,
        "the recorded value is the accepted socket's"
    );
    // Linux doubles the request: `>=`, and smaller than the default of an untouched socket.
    assert!(
        recorded >= usize::try_from(REQUESTED)?,
        "SO_SNDBUF: {recorded}"
    );
    let default = normal.accepted_send_buffer(0)?;
    assert!(
        recorded < default,
        "the set buffer ({recorded}) must differ from the default one ({default})"
    );
    assert_eq!(normal.connections()[0].send_buffer, None);
    Ok(())
}

// Regression guard: `bytes_emitted` counts what the socket accepted and `last_write_at` moves with
// the writes. A write cut short by a reset is the case that tells accepted bytes from requested
// ones. Fails if the requested bytes are counted.
#[tokio::test]
async fn bytes_emitted_and_last_write_at_follow_the_writes() -> TestResult {
    // A whole response in three paced writes: every byte counts, the last write is the last one.
    const PACED: usize = 3000;
    // One write of 1 MiB into buffers of a few KiB: it is cut short when the client resets.
    const BLOCKED: usize = 1024 * 1024;
    const READ: usize = 4096;
    let paced = Mock::start(|_| {
        vec![
            Step::ReadHead,
            Step::head(200, &[("content-length", "3000")]),
            Step::EmitRaw {
                total: PACED,
                chunk: 1000,
                per_second: 20,
            },
        ]
    });
    let mut client = RawClient::connect(paced.addr()).await?;
    client.send(b"GET / HTTP/1.1\r\n\r\n").await?;
    let head = client.read_head().await?;
    client.read_body_content_length(&head).await?;
    let received = Instant::now();

    let record = &paced.connections()[0];
    assert_eq!(record.bytes_emitted, head.raw.len() + PACED);
    assert_eq!(paced.bytes_emitted(), record.bytes_emitted);
    let last = record.last_write_at.ok_or("the mock wrote")?;
    // Two ticks of 50 ms separate the first write of the body from its last.
    assert!(
        last.saturating_duration_since(record.accepted_at) >= Duration::from_millis(100),
        "last_write_at is the last write, not the first"
    );
    assert!(last <= received, "the last write precedes its arrival");

    // The single write of 1 MiB, interrupted by the reset.
    let blocked = Mock::builder().send_buffer(4096).start(|_| {
        vec![
            Step::ReadHead,
            Step::head(200, &[("content-length", "1048576")]),
            Step::EmitRaw {
                total: BLOCKED,
                chunk: BLOCKED,
                per_second: 0,
            },
        ]
    });
    let mut client = RawClient::connect_with_recv_buffer(blocked.addr(), 4096).await?;
    client.send(b"GET / HTTP/1.1\r\n\r\n").await?;
    let head = client.read_head().await?;
    assert_eq!(client.read_exact(READ).await?, pattern(0, READ));
    client.close_abrupt()?;
    eventually("the reset stops the mock's write", || {
        blocked.connections()[0].write_error.is_some()
    })
    .await?;

    let record = &blocked.connections()[0];
    assert!(
        record.bytes_emitted >= head.raw.len() + READ,
        "at least what the client read: {}",
        record.bytes_emitted
    );
    assert!(
        record.bytes_emitted < head.raw.len() + BLOCKED,
        "only what the socket accepted counts, not the requested write: {}",
        record.bytes_emitted
    );
    assert!(
        record
            .last_write_at
            .is_some_and(|at| at >= record.accepted_at)
    );
    Ok(())
}

// Regression guard: `read_paced` hands out the bytes an earlier read left buffered before reading
// the socket, then reads at most a slice per tick. Fails if the buffered bytes are lost.
#[tokio::test]
async fn read_paced_returns_every_byte_in_slices() -> TestResult {
    const TOTAL: usize = 10 * 1024;
    const SLICE: usize = 1024;
    const EVERY: Duration = Duration::from_millis(20);
    let mock = Mock::start(|_| {
        vec![
            Step::ReadHead,
            Step::head(200, &[("content-length", "10240")]),
            Step::EmitRaw {
                total: TOTAL,
                chunk: TOTAL,
                per_second: 0,
            },
            Step::Hold,
        ]
    });
    let mut client = RawClient::connect(mock.addr()).await?;
    client.send(b"GET / HTTP/1.1\r\n\r\n").await?;
    eventually("the mock wrote the whole response", || {
        mock.connections()
            .first()
            .is_some_and(|record| record.steps_completed >= 3)
    })
    .await?;
    client.read_head().await?;
    // Hands nothing out: if the head came alone, this reads once more, so body bytes are
    // buffered either way.
    client.read_some(0).await?;
    let buffered = client.buffered();
    assert!(
        buffered > 0,
        "precondition: body bytes buffered with the head"
    );

    let started = Instant::now();
    let body = client.read_paced(SLICE, EVERY, TOTAL).await?;
    let elapsed = started.elapsed();

    assert_eq!(pattern_mismatch(0, &body), None, "every byte, in order");
    assert_eq!(body.len(), TOTAL);
    // The first tick is immediate; the socket bytes need at least this many ticks.
    let ticks = (TOTAL - buffered).div_ceil(SLICE);
    let floor = EVERY * u32::try_from(ticks - 1)?;
    assert!(
        elapsed >= floor,
        "{ticks} slices at one per {EVERY:?} took {elapsed:?}"
    );
    assert_eq!(client.buffered(), 0, "nothing read beyond the total");
    Ok(())
}

// Regression guard for `Mock::close_kind`: a reset that the script's own write took is a reset.
// The reset and the wake-up of the script leave in the same step of this task, so the script's
// first write runs before the monitor learns of the reset: on Linux the write takes the
// `ECONNRESET` and the monitor's read then sees a plain EOF. Fails, on Linux, without the
// write-error rule of `close_kind`.
#[tokio::test]
async fn close_kind_sees_a_reset_that_a_write_of_the_mock_took() -> TestResult {
    let gate = Arc::new(Notify::new());
    let script_gate = Arc::clone(&gate);
    let mock = Mock::start(move |_| {
        vec![
            Step::ReadHead,
            Step::WaitFor(Arc::clone(&script_gate)),
            Step::EmitRaw {
                total: 64 * 1024 * 1024,
                chunk: 16 * 1024,
                per_second: 0,
            },
        ]
    });
    let mut client = RawClient::connect(mock.addr()).await?;
    client.send(b"GET / HTTP/1.1\r\n\r\n").await?;
    eventually("the mock read the head", || {
        mock.connections()
            .first()
            .is_some_and(|record| record.steps_completed >= 1)
    })
    .await?;

    client.close_abrupt()?;
    gate.notify_one();
    mock.wait_closed(0, WAIT).await?;
    eventually("the script stopped on a write error", || {
        mock.connections()[0].write_error.is_some()
    })
    .await?;

    let record = &mock.connections()[0];
    eprintln!(
        "first end {:?}, write error {:?}",
        record.closed.map(|closed| closed.first),
        record.write_error
    );
    assert_eq!(mock.close_kind(0).await, CloseKind::Reset);
    Ok(())
}

// Regression guard for `Mock::close_kind`: an orderly close stays a `FIN` when the mock writes
// after it. The peer reads the whole response and closes with nothing unread, so it sends no
// reset of its own; its kernel answers the mock's next write with one. That write and the one that
// takes the `EPIPE` run in one poll of the script, so the monitor cannot take the error first.
// Fails if `close_kind` counts a `BrokenPipe` write error as a reset.
// Linux only: on macOS the write fails with `BrokenPipe` too but leaves the reset pending on the
// socket as `ConnectionReset`, which `close_kind` counts.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn close_kind_fin_when_the_mock_writes_after_an_orderly_close() -> TestResult {
    let gate = Arc::new(Notify::new());
    let script_gate = Arc::clone(&gate);
    let mock = Mock::start(move |_| {
        let mut steps = vec![
            Step::ReadHead,
            Step::head(200, &[("content-length", "5")]),
            Step::Body(b"world".to_vec()),
            Step::WaitFor(Arc::clone(&script_gate)),
        ];
        // `Raw` writes, because the emit steps stop by themselves once the close is recorded.
        // Far more of them than the reset needs to come back.
        steps.extend(std::iter::repeat_n(Step::Raw(vec![b'x'; 1024]), 1024));
        steps
    });
    let mut client = RawClient::connect(mock.addr()).await?;
    client.send(b"GET / HTTP/1.1\r\n\r\n").await?;
    let head = client.read_head().await?;
    assert_eq!(client.read_body_content_length(&head).await?, b"world");

    client.close().await?;
    let closed = mock.wait_closed(0, WAIT).await?;
    assert_eq!(closed.first, FirstEnd::Eof);
    gate.notify_one();
    eventually("the script stopped on a write error", || {
        mock.connections()[0].write_error.is_some()
    })
    .await?;

    assert_eq!(
        mock.connections()[0].write_error,
        Some(ErrorKind::BrokenPipe)
    );
    assert_eq!(mock.close_kind(0).await, CloseKind::Fin);
    Ok(())
}

// Regression guard for `Mock::close_kind`: a `FIN` that arrives while the mock is writing stays a
// `FIN`; the script stops at the close without any write error. Fails if an EOF while the script
// writes is taken for a reset.
#[tokio::test]
async fn close_kind_fin_while_the_mock_writes_stays_fin() -> TestResult {
    let mock = Mock::start(|_| {
        vec![
            Step::ReadHead,
            Step::EmitRaw {
                total: 1_000_000,
                chunk: 100,
                per_second: 200,
            },
        ]
    });
    let mut client = RawClient::connect(mock.addr()).await?;
    client.send(b"GET / HTTP/1.1\r\n\r\n").await?;
    assert_eq!(client.read_exact(300).await?, pattern(0, 300));

    // Write side only: the client socket stays open, so its kernel never answers with a reset.
    client.half_close().await?;
    let closed = mock.wait_closed(0, WAIT).await?;

    assert_eq!(closed.first, FirstEnd::Eof);
    assert_eq!(mock.close_kind(0).await, CloseKind::Fin);
    assert_eq!(mock.connections()[0].write_error, None);
    drop(client);
    Ok(())
}
