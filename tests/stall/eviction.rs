//! How a connection with blocked writes ends: which end is an eviction, the outcome it records and
//! what happens to the upstream.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use tokio::sync::Notify;
use tokio::time::timeout;

use crate::common::{
    CloseKind, IO_TIMEOUT, Mock, RawClient, Step, TestResult, pattern, post_x, read_then,
};
use crate::transports::{ArmSignal, BlockedWrites, Cutoff};
use crate::{EVICTION_LIMIT, Served, connection_end, outcomes, raw_response, serve};

// Regression guard: a client that resets while the proxy's writes are blocked is `client_aborted`.
// Only a `TimedOut` while the clock is armed is an eviction. The stall is 10 s and the socket has
// no `TCP_USER_TIMEOUT`, so nothing else can end the connection before the reset. Fails if every
// inner error while armed sets the mark.
#[tokio::test]
async fn a_client_that_resets_while_stalled_is_client_aborted() -> TestResult {
    const RESPONSE: usize = 8 * 1024 * 1024;
    let mock = raw_response(RESPONSE);
    let armed = Arc::new(Notify::new());
    let accepted = Arc::new(AtomicUsize::new(0));
    let signal = Arc::clone(&armed);
    let counted = Arc::clone(&accepted);
    let Served {
        mut client,
        connection,
        pools,
        _server,
    } = serve(&mock, Duration::from_secs(10), None, move |stream| {
        Ok(ArmSignal {
            inner: stream,
            armed: signal,
            signalled: false,
            accepted: counted,
        })
    })
    .await?;
    client.send(&post_x(b"{}")).await?;

    timeout(IO_TIMEOUT, armed.notified())
        .await
        .map_err(|_late| "the proxy's writes never blocked")?;
    eprintln!(
        "the socket accepted {} bytes before the first Pending",
        accepted.load(Ordering::Relaxed)
    );
    client.close_abrupt()?;

    connection_end(connection, IO_TIMEOUT).await?;
    let (slow_reader, client_aborted, _) = outcomes(&pools);
    assert_eq!(
        (slow_reader, client_aborted),
        (0, 1),
        "(slow_reader, client_aborted)"
    );
    Ok(())
}

// A response of known length whose last chunk hyper already holds is `completed` even when the
// client is evicted before it gets the tail. The transport takes 1024 bytes and then nothing; the
// 4096-byte body fits in hyper's write buffer.
#[tokio::test]
async fn an_eviction_after_the_last_chunk_records_completed() -> TestResult {
    let steps = read_then(
        Step::response(200, &[], &pattern(0, 4096))
            .into_iter()
            .chain([Step::Hold])
            .collect(),
    );
    let mock = Mock::start(move |_| steps.clone());
    let Served {
        mut client,
        connection,
        pools,
        _server,
    } = serve(&mock, Duration::from_secs(1), None, |stream| {
        Ok(Cutoff {
            inner: stream,
            allowance: 1024,
        })
    })
    .await?;
    client.send(&post_x(b"{}")).await?;

    connection_end(connection, EVICTION_LIMIT).await?;

    assert_eq!(
        outcomes(&pools),
        (0, 0, 1),
        "(slow_reader, client_aborted, completed)"
    );
    drop(client);
    Ok(())
}

// The end of a chunked response is the end of the upstream stream, which hyper asks for only while
// its write buffer has room. Sixteen chunks of 16 KiB fill that buffer behind a transport that
// takes 1024 bytes, so the end is never handed over: the eviction records `slow_reader`.
#[tokio::test]
async fn a_chunked_response_evicted_before_its_end_is_slow_reader() -> TestResult {
    const CHUNK: usize = 16 * 1024;
    let mut tail = vec![Step::head(
        200,
        &[
            ("content-type", "application/json"),
            ("transfer-encoding", "chunked"),
        ],
    )];
    tail.extend((0..16).map(|i| Step::Chunk(pattern(i * CHUNK, CHUNK))));
    tail.extend([Step::EndChunks, Step::Hold]);
    let steps = read_then(tail);
    let mock = Mock::start(move |_| steps.clone());
    let Served {
        mut client,
        connection,
        pools,
        _server,
    } = serve(&mock, Duration::from_secs(1), None, |stream| {
        Ok(Cutoff {
            inner: stream,
            allowance: 1024,
        })
    })
    .await?;
    client.send(&post_x(b"{}")).await?;

    connection_end(connection, EVICTION_LIMIT).await?;

    assert_eq!(
        outcomes(&pools),
        (1, 0, 0),
        "(slow_reader, client_aborted, completed)"
    );
    drop(client);
    Ok(())
}

// Regression guard: an eviction resets the upstream even when the proxy has nothing left to read
// from it. The engine declares 8192 bytes, sends half and holds, and the proxy has read every one
// of them when it closes: its upstream receive queue is empty, so the kernel would send a `FIN` on
// its own and the reset can only come from the zero linger of `UpstreamIo::drop`. Fails without
// that zero linger.
#[tokio::test]
async fn an_eviction_with_nothing_unread_upstream_resets_the_upstream() -> TestResult {
    const DECLARED: &str = "8192";
    const SENT: usize = 4096;
    let steps = read_then(vec![
        Step::head(200, &[("content-length", DECLARED)]),
        Step::Body(pattern(0, SENT)),
        Step::Hold,
    ]);
    let mock = Mock::start(move |_| steps.clone());
    let Served {
        mut client,
        connection,
        pools,
        _server,
    } = serve(&mock, Duration::from_secs(1), None, |stream| {
        Ok(Cutoff {
            inner: stream,
            allowance: 1024,
        })
    })
    .await?;
    client.send(&post_x(b"{}")).await?;

    connection_end(connection, EVICTION_LIMIT).await?;

    // Counted when the response body drops: the bytes it took from the upstream and handed on.
    assert_eq!(
        pools.response_bytes(),
        u64::try_from(SENT)?,
        "precondition: the proxy had read every byte the engine sent"
    );
    assert_eq!(
        outcomes(&pools),
        (1, 0, 0),
        "(slow_reader, client_aborted, completed)"
    );
    mock.wait_closed(0, IO_TIMEOUT).await?;
    assert_eq!(mock.close_kind(0).await, CloseKind::Reset);
    drop(client);
    Ok(())
}

// An eviction records `slow_reader` on a request that is still in its handler. The client announces
// a body with `expect: 100-continue` and never sends it, behind a transport that accepts nothing.
// hyper writes `100 Continue` only once the handler asks for the body, so that being all the
// transport was ever offered proves the handler was waiting for the body, with no response, when
// the stall expired. Fails if an unmarked request on an evicted connection records
// `client_aborted`.
#[tokio::test]
async fn an_eviction_while_the_handler_awaits_the_request_body_is_slow_reader() -> TestResult {
    const CONTINUE: &[u8] = b"HTTP/1.1 100 Continue\r\n\r\n";
    // Nothing should reach it: the proxy connects only once it holds the whole body.
    let mock = raw_response(0);
    let offered = Arc::new(Mutex::new(Vec::new()));
    let recorded = Arc::clone(&offered);
    let Served {
        mut client,
        connection,
        pools,
        _server,
    } = serve(&mock, Duration::from_secs(1), None, move |stream| {
        Ok(BlockedWrites {
            inner: Cutoff {
                inner: stream,
                allowance: 0,
            },
            offered: recorded,
        })
    })
    .await?;
    client
        .send(&RawClient::request(
            "POST",
            "/v1/x",
            &[
                ("host", "p"),
                ("expect", "100-continue"),
                ("content-length", "2"),
            ],
            None,
        ))
        .await?;

    connection_end(connection, EVICTION_LIMIT).await?;

    assert_eq!(
        *offered.lock().unwrap_or_else(PoisonError::into_inner),
        [CONTINUE],
        "precondition: the only blocked write is the `100 Continue`"
    );
    let (received, _end) = client.read_until_end().await;
    assert!(
        received.is_empty(),
        "precondition: the transport accepted nothing, the client got {received:?}"
    );
    assert_eq!(
        outcomes(&pools),
        (1, 0, 0),
        "(slow_reader, client_aborted, completed)"
    );
    assert_eq!(mock.connections().len(), 0, "no upstream connection");
    Ok(())
}
