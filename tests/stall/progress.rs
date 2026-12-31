//! What counts as progress on the connection path: the write calls that reach the socket, and the
//! rate above and below which a client is evicted.

use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use pinchline::metrics::Outcome;
use tokio::time::Instant;

use crate::common::{
    self, CloseKind, IO_TIMEOUT, TestResult, pattern_mismatch, post_x, read_fixed,
};
use crate::transports::{Counting, FlushLog, Throttle, WriteCounts};
use crate::{EVICTION_LIMIT, Served, connection_end, outcomes, raw_response, serve};

// Regression guard: through `serve_connection` a response reaches the socket in vectored writes of
// several slices, never in plain writes. Fails if `StallTimeoutIo` stops forwarding
// `is_write_vectored`: hyper then flattens every write into `poll_write`.
#[tokio::test]
async fn serve_connection_writes_responses_vectored() -> TestResult {
    const RESPONSE: usize = 256 * 1024;
    let mock = raw_response(RESPONSE);
    let counts = Arc::new(WriteCounts::default());
    let seen = Arc::clone(&counts);
    let Served {
        mut client,
        pools: _pools,
        _server,
        ..
    } = serve(&mock, Duration::from_secs(10), None, move |stream| {
        Ok(Counting {
            inner: stream,
            counts: seen,
        })
    })
    .await?;
    client.send(&post_x(b"{}")).await?;

    let (head, body) = read_fixed(&mut client).await?;

    assert_eq!(head.status, 200);
    assert_eq!(pattern_mismatch(0, &body), None, "body byte for byte");
    assert_eq!(body.len(), RESPONSE);
    let writes = counts.writes.load(Ordering::Relaxed);
    let vectored = counts.vectored.load(Ordering::Relaxed);
    let most_slices = counts.most_slices.load(Ordering::Relaxed);
    assert_eq!(writes, 0, "no plain write ({vectored} vectored)");
    assert!(
        most_slices > 1,
        "at least one vectored write of several slices, most was {most_slices}"
    );
    Ok(())
}

// Regression guard: a client accepting about 1 MB/s is never evicted although hyper completes no
// flush for longer than twice the stall, because it accepts far more than 32 KiB per stall. The
// longest stretch without a completed flush is asserted, so the test proves it exercises that case.
// Fails under a flush-only progress rule.
#[tokio::test]
async fn a_1_mb_per_s_client_without_completed_flushes_is_not_evicted() -> TestResult {
    const RESPONSE: usize = 4 * 1024 * 1024;
    const STALL: Duration = Duration::from_secs(1);
    let mock = raw_response(RESPONSE);
    let log = Arc::new(Mutex::new(FlushLog::default()));
    let throttle_log = Arc::clone(&log);
    let Served {
        mut client,
        pools,
        _server,
        ..
    } = serve(&mock, STALL, None, move |stream| {
        Ok(Throttle::new(stream, 1_000_000, 4096, throttle_log))
    })
    .await?;
    client.send(&post_x(b"{}")).await?;

    let read = read_fixed(&mut client).await;
    let end = Instant::now();
    let (head, body) = read?;

    assert_eq!(head.status, 200);
    assert_eq!(body.len(), RESPONSE);
    assert_eq!(pattern_mismatch(0, &body), None, "body byte for byte");
    let gap = log
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .longest_gap(end);
    eprintln!("longest stretch without a completed flush: {gap:?}");
    assert!(
        gap > 2 * STALL,
        "precondition: no completed flush for more than twice the stall, longest was {gap:?}"
    );
    common::eventually("the request is recorded", || {
        pools.requests(Outcome::Completed) == 1
    })
    .await?;
    assert_eq!(pools.requests(Outcome::SlowReader), 0, "never evicted");
    Ok(())
}

// A client accepting 8 KiB/s, below 32 KiB per 1 s stall, is evicted and recorded `slow_reader`;
// the upstream is reset and the client gets a truncated response.
#[tokio::test]
async fn an_8_kib_per_s_client_is_evicted_as_slow_reader() -> TestResult {
    const RESPONSE: usize = 256 * 1024;
    let mock = raw_response(RESPONSE);
    let log = Arc::new(Mutex::new(FlushLog::default()));
    let Served {
        mut client,
        connection,
        pools,
        _server,
    } = serve(&mock, Duration::from_secs(1), None, move |stream| {
        Ok(Throttle::new(stream, 8 * 1024, 512, log))
    })
    .await?;
    client.send(&post_x(b"{}")).await?;

    connection_end(connection, EVICTION_LIMIT).await?;

    assert_eq!(
        outcomes(&pools),
        (1, 0, 0),
        "(slow_reader, client_aborted, completed)"
    );
    mock.wait_closed(0, IO_TIMEOUT).await?;
    assert_eq!(mock.close_kind(0).await, CloseKind::Reset);
    let (data, _end) = client.read_until_end().await;
    assert!(
        data.len() < RESPONSE,
        "the response is cut short: {} bytes",
        data.len()
    );
    Ok(())
}
