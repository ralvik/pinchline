//! Chaos tests for slow readers.
//!
//! Real sockets, one current-thread runtime per test, time never paused. The slow client is paced
//! by a fixed interval, which is a cadence, not a wait; everything else waits for an event (the
//! mock's close, a counter after it) under a bound that only tells "never" from "late". Instants
//! are compared where they were taken: the client's first byte in the client, the upstream close
//! in the mock task.

mod common;

use std::time::Duration;

use common::{
    CloseKind, ConfigBuilder, Mock, RawClient, SizePadding, Step, TestResult, counted_once,
    eventually, in_flight_drained, is_cut, parse_chunk_size, pattern_mismatch, post_x, read_then,
    start_proxy,
};
use pinchline::metrics::Outcome;
use tokio::sync::Mutex;
use tokio::time::Instant;

/// One test at a time: they are timed, and the memory bound must not share the machine with another
/// stream. Their own binary already keeps them away from the 50 ms bounds of the disconnect tests,
/// because cargo runs test binaries one after another.
static SERIAL: Mutex<()> = Mutex::const_new(());

const MAX_BODY: u64 = 1024 * 1024;
/// `SO_RCVBUF` of a stalling client: its kernel absorbs little of the response.
const STALLED_RECV: u32 = 32 * 1024;
/// Bound on an upstream close that a stall of a few seconds should cause.
const CLOSE_LIMIT: Duration = Duration::from_secs(20);

/// One pool in front of `mock`, with `client_write_stall = stall` if given.
fn config(mock: &Mock, stall: Option<Duration>) -> String {
    let builder = ConfigBuilder::new()
        .default_pool("main")
        .pool("main", &[], &[mock.addr()])
        .max_body_bytes(MAX_BODY);
    match stall {
        Some(stall) => builder.client_write_stall(stall).build(),
        None => builder.build(),
    }
}

/// The steps of a response of `total` pattern bytes framed by `content-length`, written without
/// pacing, then a hold until the proxy closes.
fn raw_response(total: usize) -> Vec<Step> {
    let length = total.to_string();
    read_then(vec![
        Step::head(200, &[("content-length", &length)]),
        Step::EmitRaw {
            total,
            chunk: 64 * 1024,
            per_second: 0,
        },
        Step::Hold,
    ])
}

/// Whether the chunked body that follows the head in `data` ends with its terminating chunk.
///
/// # Errors
/// The bytes are not a head followed by chunked framing.
fn has_terminating_chunk(data: &[u8]) -> TestResult<bool> {
    let text_end = data
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .ok_or("no complete response head")?;
    let body = &data[text_end + 4..];
    let mut pos = 0;
    loop {
        let Some(line) = body[pos..].windows(2).position(|window| window == b"\r\n") else {
            return Ok(false);
        };
        let size = parse_chunk_size(&body[pos..pos + line], SizePadding::Rejected)??;
        if size == 0 {
            return Ok(true);
        }
        pos += line + 2 + size + 2;
        if pos > body.len() {
            return Ok(false);
        }
        if &body[pos - 2..pos] != b"\r\n" {
            return Err("chunk data not followed by CRLF".into());
        }
    }
}

// A client reading 10 B/s is evicted after `client_write_stall` (2 s), the upstream is reset, the
// request is `slow_reader`, and the client gets a truncated response. `t0` is the client's first
// byte; arming the clock takes about 70 KiB more, five chunks at 100 per second, so the close falls
// between `t0 + 2 s` and `t0 + 5 s`.
#[tokio::test]
async fn chaos_throttled_reader_is_evicted_and_upstream_reset() -> TestResult {
    const STALL: Duration = Duration::from_secs(2);
    let _serial = SERIAL.lock().await;
    let steps = read_then(vec![
        Step::SseHead,
        Step::Emit {
            total: 8 * 1024 * 1024,
            chunk: 16 * 1024,
            per_second: 100,
        },
        Step::Hold,
    ]);
    let mock = Mock::start(move |_| steps.clone());
    let proxy = start_proxy(&config(&mock, Some(STALL))).await;
    let mut client = RawClient::connect_with_recv_buffer(proxy.addr(), STALLED_RECV).await?;
    assert!(client.recv_buffer_size()? >= usize::try_from(STALLED_RECV)?);
    client
        .send(&RawClient::request(
            "POST",
            "/v1/chat/completions",
            &[("host", "p")],
            Some(br#"{"model":"m","stream":true}"#),
        ))
        .await?;

    // Ten bytes a second until the upstream closes; what was read stays in the client.
    let closed = tokio::select! {
        closed = mock.wait_closed(0, CLOSE_LIMIT) => closed.map_err(|_late| {
            format!("the upstream was not closed within {CLOSE_LIMIT:?}: no eviction")
        })?,
        read = client.read_paced(10, Duration::from_secs(1), usize::MAX) => {
            let error = read.err().map(|error| error.to_string());
            return Err(format!("the slow read ended before the upstream closed: {error:?}").into());
        }
    };

    let t0 = client
        .first_byte_at()
        .ok_or("the client received nothing")?;
    let after = closed.at.saturating_duration_since(t0);
    eprintln!("upstream closed {after:?} after the client's first byte");
    assert!(
        closed.at >= t0 + STALL && closed.at <= t0 + Duration::from_secs(5),
        "the upstream closed {after:?} after the first byte, expected 2 s to 5 s"
    );
    assert_eq!(mock.close_kind(0).await, CloseKind::Reset);
    counted_once(&proxy, Outcome::SlowReader).await?;
    in_flight_drained(&proxy).await?;
    eventually("the client connection is closed", || {
        proxy.metrics().connections_active() == 0
    })
    .await?;

    let (data, end) = client.read_until_end().await;
    eprintln!("client read {} bytes, end {end:?}", data.len());
    assert!(
        end.is_none_or(is_cut),
        "the client sees EOF or a cut connection, got {end:?}"
    );
    assert!(data.starts_with(b"HTTP/1.1 200"), "a relayed SSE response");
    assert!(
        !has_terminating_chunk(&data)?,
        "an evicted stream ends without its terminating chunk"
    );
    Ok(())
}

// While a client stalls, what the mock manages to write is bounded by the buffers on the path, and
// the flow stops (a plateau of at least 1 s before the close) instead of filling memory. The bound
// is the sum below, with the buffers of the mock and the client read from their sockets. Fails
// without the fixed send buffer of `tune_downstream`: the proxy's send buffer then grows with
// autotuning. Linux only: the byte limit is computed from Linux socket buffer behaviour; on macOS
// the actual buffer sizes let it be exceeded intermittently.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn chaos_memory_stays_bounded_while_stalled() -> TestResult {
    const RESPONSE: usize = 64 * 1024 * 1024;
    const STALL: Duration = Duration::from_secs(3);
    const KIB: usize = 1024;
    let _serial = SERIAL.lock().await;
    let steps = raw_response(RESPONSE);
    let mock = Mock::builder()
        .send_buffer(64 * 1024)
        .start(move |_| steps.clone());
    let proxy = start_proxy(&config(&mock, Some(STALL))).await;
    let mut client = RawClient::connect_with_recv_buffer(proxy.addr(), STALLED_RECV).await?;
    let client_recv = client.recv_buffer_size()?;
    assert!(client_recv >= usize::try_from(STALLED_RECV)?);

    client.send(&post_x(b"{}")).await?;
    let closed = mock.wait_closed(0, CLOSE_LIMIT).await.map_err(|_late| {
        format!("the upstream was not closed within {CLOSE_LIMIT:?}: no eviction")
    })?;

    let record = &mock.connections()[0];
    let last_write = record.last_write_at.ok_or("the mock wrote nothing")?;
    let plateau = closed.at.saturating_duration_since(last_write);
    let mock_send = record.send_buffer.ok_or("the mock's send buffer was set")?;
    let limit = mock_send
        // Upstream receive buffer the proxy sets, doubled by Linux.
        + 2 * 128 * KIB
        // hyper client's read buffer.
        + 64 * KIB
        // One upstream chunk in flight through the proxy.
        + 64 * KIB
        // hyper server's write buffer, `max_header_bytes`.
        + 16 * KIB
        // Its overshoot by one chunk.
        + 64 * KIB
        // Downstream send buffer the proxy sets, doubled by Linux.
        + 2 * 32 * KIB
        + client_recv
        // Margin for the response heads and socket accounting.
        + 64 * KIB;
    eprintln!(
        "mock emitted {} bytes, limit {limit} (mock SO_SNDBUF {mock_send}, client SO_RCVBUF \
         {client_recv}), plateau {plateau:?}",
        record.bytes_emitted
    );
    assert!(
        plateau >= Duration::from_secs(1),
        "the flow must stop well before the close, last write {plateau:?} before it"
    );
    assert!(
        record.bytes_emitted <= limit,
        "the mock emitted {} bytes, more than the {limit} the buffers on the path can hold",
        record.bytes_emitted
    );
    counted_once(&proxy, Outcome::SlowReader).await?;
    drop(client);
    Ok(())
}

// Smoke test: a client reading 64 KiB every 64 ms (1 MiB/s) a 25 MiB response with the default
// stall of 15 s is never evicted and gets every byte. Its receive buffer (256 KiB) keeps the
// proxy's writes blocked for most of the transfer. It does not fail under a flush-only progress
// rule: the guard against that rule is
// `a_1_mb_per_s_client_without_completed_flushes_is_not_evicted` (tests/stall/progress.rs).
#[tokio::test]
async fn chaos_healthy_client_at_1_mb_per_s_is_never_evicted() -> TestResult {
    const RESPONSE: usize = 25 * 1024 * 1024;
    const SLICE: usize = 64 * 1024;
    let _serial = SERIAL.lock().await;
    let steps = raw_response(RESPONSE);
    let mock = Mock::start(move |_| steps.clone());
    let proxy = start_proxy(&config(&mock, None)).await;
    let mut client = RawClient::connect_with_recv_buffer(proxy.addr(), 256 * 1024).await?;
    assert!(client.recv_buffer_size()? >= 256 * 1024);
    client.send(&post_x(b"{}")).await?;

    let started = Instant::now();
    let head = client.read_head().await?;
    let body = client
        .read_paced(SLICE, Duration::from_millis(64), RESPONSE)
        .await?;
    eprintln!("read {} bytes in {:?}", body.len(), started.elapsed());

    assert_eq!(head.status, 200);
    assert_eq!(pattern_mismatch(0, &body), None, "body byte for byte");
    counted_once(&proxy, Outcome::Completed).await?;
    assert_eq!(proxy.pools().requests(Outcome::SlowReader), 0);
    Ok(())
}
