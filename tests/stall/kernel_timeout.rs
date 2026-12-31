//! The kernel's `TCP_USER_TIMEOUT` firing on the downstream socket, with the stall clock armed or
//! not. Linux only.

use std::time::Duration;

use tokio::time::Instant;

use crate::common::{CloseKind, IO_TIMEOUT, Mock, RawClient, Step, TestResult, post_x, read_then};
use crate::{EVICTION_LIMIT, Served, connection_end, outcomes, raw_response, serve};

// On Linux the kernel's `TCP_USER_TIMEOUT` (1 s here) fires long before the stall clock (10 s),
// while that clock is armed: it is the same eviction, `slow_reader`. The upstream close within 5 s
// of the request proves the kernel acted, not the clock. Linux only: `TCP_USER_TIMEOUT` exists only
// there.
#[tokio::test]
async fn a_kernel_timeout_while_armed_is_slow_reader() -> TestResult {
    const RESPONSE: usize = 8 * 1024 * 1024;
    let mock = raw_response(RESPONSE);
    let Served {
        mut client,
        connection,
        pools,
        _server,
    } = serve(&mock, Duration::from_secs(10), Some(32 * 1024), |stream| {
        pinchline::io::tune_downstream(&stream, Duration::from_secs(1))?;
        Ok(stream)
    })
    .await?;
    let sent = Instant::now();
    client.send(&post_x(b"{}")).await?;

    let closed = mock.wait_closed(0, EVICTION_LIMIT).await?;
    let after = closed.at.saturating_duration_since(sent);
    eprintln!("upstream closed {after:?} after the request");
    assert!(
        after <= Duration::from_secs(5),
        "the upstream closed {after:?} after the request: the kernel did not act"
    );
    connection_end(connection, IO_TIMEOUT).await?;
    let (slow_reader, client_aborted, _) = outcomes(&pools);
    assert_eq!(
        (slow_reader, client_aborted),
        (1, 0),
        "(slow_reader, client_aborted)"
    );
    assert_eq!(mock.close_kind(0).await, CloseKind::Reset);
    drop(client);
    Ok(())
}

// Regression guard: data that waits behind a zero window while the proxy's writes keep succeeding
// never arms the clock, so the kernel's `ETIMEDOUT` is `client_aborted`. The SSE response (16 KiB,
// then the stream stays open) fits in the proxy's send buffer; the upstream close within 5 s of the
// request excludes `inter_token_idle` (15 s) and keepalive. Fails if every inner `TimedOut` is an
// eviction, armed or not. Linux only: `TCP_USER_TIMEOUT` exists only there.
#[tokio::test]
async fn a_kernel_timeout_before_arming_is_client_aborted() -> TestResult {
    const EVENT: usize = 16 * 1024;
    let mut event = b"data: ".to_vec();
    event.resize(EVENT - 2, b'x');
    event.extend_from_slice(b"\n\n");
    let steps = read_then(vec![Step::SseHead, Step::Chunk(event), Step::Hold]);
    let mock = Mock::start(move |_| steps.clone());
    let Served {
        mut client,
        connection,
        pools,
        _server,
    } = serve(&mock, Duration::from_secs(10), Some(4096), |stream| {
        pinchline::io::tune_downstream(&stream, Duration::from_secs(1))?;
        Ok(stream)
    })
    .await?;
    let sent = Instant::now();
    client
        .send(&RawClient::request(
            "POST",
            "/v1/chat/completions",
            &[("host", "p")],
            Some(br#"{"model":"m","stream":true}"#),
        ))
        .await?;

    let closed = mock.wait_closed(0, EVICTION_LIMIT).await?;
    let after = closed.at.saturating_duration_since(sent);
    eprintln!("upstream closed {after:?} after the request");
    assert!(
        after <= Duration::from_secs(5),
        "the upstream closed {after:?} after the request: the kernel did not act"
    );
    connection_end(connection, IO_TIMEOUT).await?;
    let (slow_reader, client_aborted, _) = outcomes(&pools);
    assert_eq!(
        (slow_reader, client_aborted),
        (0, 1),
        "(slow_reader, client_aborted)"
    );
    drop(client);
    Ok(())
}
