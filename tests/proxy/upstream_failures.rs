//! Upstream failures before the response head, after it, and in a chunked non-SSE body.

use std::sync::Arc;

use crate::common::closed_port;
use crate::common::{
    CloseHow, IO_TIMEOUT, Mock, Step, TestResult, assert_chunk_cut, client_sending, counted_once,
    error_body, eventually, exchange, in_flight_drained, is_cut, post_x, proxy_toml, read_then,
    start_proxy,
};
use crate::{MAX_BODY, proxy_for};
use pinchline::metrics::Outcome;
use pinchline::reply;
use tokio::sync::Notify;

// A refused connection is 502 upstream_unavailable and counted UpstreamConnectFailed.
#[tokio::test]
async fn connect_refused_is_502_upstream_unavailable() -> TestResult {
    let refused = closed_port()?;
    let dead = refused.addr();
    let proxy = start_proxy(&proxy_toml(&[dead], MAX_BODY)).await;
    let request = post_x(b"{}");

    let (head, body) = exchange(&proxy, &request).await?;

    assert_eq!(head.status, 502);
    assert_eq!(body, error_body(reply::Error::UpstreamUnavailable));
    counted_once(&proxy, Outcome::UpstreamConnectFailed).await?;
    in_flight_drained(&proxy).await?;
    Ok(())
}

// An upstream that closes before any response head is 502 upstream_error.
#[tokio::test]
async fn upstream_closing_before_head_is_502_upstream_error() -> TestResult {
    let steps = read_then(vec![Step::Close(CloseHow::Fin)]);
    let mock = Mock::start(move |_| steps.clone());
    let proxy = proxy_for(&mock, MAX_BODY).await;
    let request = post_x(b"{}");

    let (head, body) = exchange(&proxy, &request).await?;

    assert_eq!(head.status, 502);
    assert_eq!(body, error_body(reply::Error::UpstreamError));
    counted_once(&proxy, Outcome::UpstreamError).await?;
    Ok(())
}

// ---------------------------------------------------------------------------------------
// Upstream failures after the head
// ---------------------------------------------------------------------------------------

// An upstream that resets half-way through a body is `upstream_error`, never `completed`, and gives
// its slot back. What the client sees is deliberately not pinned down: once the body returns `Err`
// hyper aborts the connection, and it may discard the head still in its write buffer, so the client
// can get the head and part of the body followed by a reset or a FIN, or nothing but a FIN. Only
// "never the whole response, never a hang, only a FIN or a reset" is asserted. The observed
// behaviour is a known gap (an error frame is impossible for a body with a fixed length).
#[tokio::test]
async fn upstream_failure_mid_body_is_recorded_and_never_looks_complete() -> TestResult {
    const RUNS: u64 = 10;
    const DECLARED: usize = 10;
    let steps = read_then(vec![
        Step::head(200, &[("content-length", "10")]),
        Step::Body(b"01234".to_vec()),
        Step::Close(CloseHow::Reset),
    ]);
    let mock = Mock::start(move |_| steps.clone());
    let proxy = proxy_for(&mock, MAX_BODY).await;
    let request = post_x(b"{}");

    for run in 0..RUNS {
        let mut client = client_sending(&proxy, &request).await?;
        let (body_bytes, end) = match client.read_head().await {
            Ok(head) => {
                assert_eq!(head.status, 200, "run {run}");
                let (rest, end) = client.read_until_end().await;
                (rest.len(), end)
            }
            // The head never left hyper's buffer: the client saw an end before any byte.
            Err(err) => {
                assert!(
                    is_cut(err.kind()),
                    "run {run}: the client connection must end by a FIN or a reset, got {err}"
                );
                (0, None)
            }
        };
        assert!(
            end.is_none_or(is_cut),
            "run {run}: the client connection must end by a FIN or a reset, got {end:?}"
        );
        assert!(
            body_bytes < DECLARED,
            "run {run}: the client got {body_bytes} of {DECLARED} body bytes, a truncated response must not look complete"
        );

        let expected = run + 1;
        eventually(&format!("run {run}: the failure is counted"), || {
            proxy.pools().requests(Outcome::UpstreamError) == expected
        })
        .await?;
        let pools = proxy.pools();
        eventually(&format!("run {run}: the slot is given back"), || {
            pools.in_flight() == 0
        })
        .await?;
        mock.wait_closed(usize::try_from(run)?, IO_TIMEOUT).await?;
        assert_eq!(
            proxy.pools().requests(Outcome::Completed),
            0,
            "run {run}: a response cut short is never completed"
        );
        assert_eq!(
            proxy.pools().requests(Outcome::ClientAborted),
            0,
            "run {run}: the client did not abort, the upstream failed"
        );
    }
    assert_eq!(mock.open_connections(), 0, "no upstream connection is left");
    Ok(())
}

// hyper's client buffer toward the upstream is bounded (`MAX_BUF`, 64 KiB), so a response head far
// beyond it is refused as `upstream_error` instead of being held in memory. The head is 200 KiB,
// not 80 KiB: hyper checks the bound after a read, and its reads overshoot it, so heads up to
// 110 KiB were still relayed (measured with the bound in place: 110 KiB relayed as 200, 120 KiB
// rejected). hyper's own default is about 400 KiB, which 200 KiB is below: without the bound the
// proxy would relay this head as a 200.
#[tokio::test]
async fn upstream_head_larger_than_the_client_buffer_is_rejected_502() -> TestResult {
    let huge = "a".repeat(200 * 1024);
    let steps = read_then(vec![
        Step::head(200, &[("x-huge", &huge), ("content-length", "0")]),
        Step::Hold,
    ]);
    let mock = Mock::start(move |_| steps.clone());
    let proxy = proxy_for(&mock, MAX_BODY).await;
    let request = post_x(b"{}");

    let (head, body) = exchange(&proxy, &request).await?;

    assert_eq!(head.status, 502);
    assert_eq!(body, error_body(reply::Error::UpstreamError));
    counted_once(&proxy, Outcome::UpstreamError).await?;
    in_flight_drained(&proxy).await?;
    assert_eq!(proxy.pools().requests(Outcome::Completed), 0);
    mock.wait_closed(0, IO_TIMEOUT).await?;
    Ok(())
}

// ---------------------------------------------------------------------------------------
// A non-SSE chunked response that fails after its head
// ---------------------------------------------------------------------------------------

/// The client reads two chunks of a non-SSE chunked response, then the upstream ends without the
/// terminating chunk. Non-SSE responses abort the connection rather than emitting an error frame,
/// so the client must see an error or an end of file, never `Ok(None)`: that is the clean end of a
/// chunked body, and it would make a cut response look complete. Mid-stream SSE failures are tested
/// in `tests/timeouts.rs` and `tests/chaos.rs`.
///
/// The mock closes only after the client holds both chunks (`WaitFor`), so what is asserted does
/// not depend on how much of the response the proxy managed to flush before the failure.
async fn chunked_stream_cut_by(how: CloseHow) -> TestResult {
    let release = Arc::new(Notify::new());
    let steps = read_then(vec![
        Step::head(
            200,
            &[
                ("content-type", "application/json"),
                ("transfer-encoding", "chunked"),
            ],
        ),
        Step::Chunk(b"data: one\n\n".to_vec()),
        Step::Chunk(b"data: two\n\n".to_vec()),
        Step::WaitFor(Arc::clone(&release)),
        Step::Close(how),
    ]);
    let mock = Mock::start(move |_| steps.clone());
    let proxy = proxy_for(&mock, MAX_BODY).await;

    let mut client = client_sending(&proxy, &post_x(b"{}")).await?;
    let head = client.read_head().await?;
    assert_eq!(head.status, 200, "{how:?}");
    assert_eq!(
        client.read_chunk().await?.as_deref(),
        Some(&b"data: one\n\n"[..]),
        "{how:?}"
    );
    assert_eq!(
        client.read_chunk().await?.as_deref(),
        Some(&b"data: two\n\n"[..]),
        "{how:?}"
    );
    release.notify_one();

    assert_chunk_cut(
        client.read_chunk().await,
        &format!("{how:?}: a failed stream"),
    )?;

    mock.wait_closed(0, IO_TIMEOUT).await?;
    counted_once(&proxy, Outcome::UpstreamError).await?;
    in_flight_drained(&proxy).await?;
    assert_eq!(
        proxy.pools().requests(Outcome::Completed),
        0,
        "{how:?}: a cut stream is never completed"
    );
    assert_eq!(
        proxy.pools().requests(Outcome::ClientAborted),
        0,
        "{how:?}: the client did not abort, the upstream failed"
    );
    Ok(())
}

// A chunked response that fails is never given its terminating chunk. An upstream reset mid-body
// must reach the client as an error or an end of file.
#[tokio::test]
async fn chunked_upstream_failure_mid_body_never_ends_cleanly() -> TestResult {
    chunked_stream_cut_by(CloseHow::Reset).await?;
    // The same with a `FIN` before the terminating chunk: hyper reports an incomplete message.
    chunked_stream_cut_by(CloseHow::Fin).await
}
