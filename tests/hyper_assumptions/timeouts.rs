//! `header_read_timeout`, on a head in progress and on an idle keep-alive connection.

use std::convert::Infallible;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::time::Duration;

use bytes::Bytes;
use http_body_util::{Empty, Full};
use hyper::body::Incoming;
use hyper::server::conn::http1 as server_http1;
use hyper::service::service_fn;
use hyper::{Request, Response};
use hyper_util::rt::{TokioIo, TokioTimer};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::time::{Instant, timeout};

use crate::support::{GET_A, Res, TestResult, WAIT, pair, panic_message};

// ---------------------------------------------------------------------------------------
// header_read_timeout
// ---------------------------------------------------------------------------------------

/// With a timer and an explicit value, a head that is never completed closes the connection after
/// that value. Mutation: dropping the explicit value falls back to hyper's 30 s default and the 5 s
/// wait elapses.
#[tokio::test]
async fn header_read_timeout_is_honoured_when_set() -> TestResult {
    let (mut client, server) = pair().await?;
    let delay = Duration::from_millis(200);
    let conn = server_http1::Builder::new()
        .half_close(false)
        .timer(TokioTimer::new())
        .header_read_timeout(delay)
        .serve_connection(
            TokioIo::new(server),
            service_fn(|_request: Request<Incoming>| async {
                Ok::<_, Infallible>(Response::new(Empty::<Bytes>::new()))
            }),
        );

    // The head is started and never finished; the client keeps its socket open.
    client.write_all(b"GET / HTTP/1.1\r\nhost: t\r\n").await?;
    let started = Instant::now();
    let err = timeout(WAIT, conn)
        .await?
        .expect_err("a head that never completes must fail the connection");
    assert!(err.is_timeout(), "unexpected error: {err}");
    assert!(
        started.elapsed() >= delay,
        "the connection ended before the configured {delay:?}"
    );
    drop(client);
    Ok(())
}

/// An explicit `header_read_timeout` without a timer panics when the connection is created (hyper
/// `common/time.rs`, `Time::check`), which is why the proxy installs the timer next to every
/// explicit value. A default value without a timer only warns.
#[tokio::test]
async fn header_read_timeout_without_timer_panics() -> TestResult {
    let (_client, server) = pair().await?;
    let panicked = catch_unwind(AssertUnwindSafe(|| {
        drop(
            server_http1::Builder::new()
                .header_read_timeout(Duration::from_millis(200))
                .serve_connection(
                    TokioIo::new(server),
                    service_fn(|_request: Request<Incoming>| async {
                        Ok::<_, Infallible>(Response::new(Empty::<Bytes>::new()))
                    }),
                ),
        );
    }));
    let payload = panicked.expect_err("an explicit timeout without a timer must panic");
    let message = panic_message(payload.as_ref());
    assert!(
        message.contains("header_read_timeout") && message.contains("no timer"),
        "unexpected panic: {message}"
    );

    // Contrast: the untouched default has no value to enforce and only logs a warning.
    let (_client, server) = pair().await?;
    drop(server_http1::Builder::new().serve_connection(
        TokioIo::new(server),
        service_fn(|_request: Request<Incoming>| async {
            Ok::<_, Infallible>(Response::new(Empty::<Bytes>::new()))
        }),
    ));
    Ok(())
}

// ---------------------------------------------------------------------------------------
// Idle keep-alive connection under header_read_timeout
// ---------------------------------------------------------------------------------------

/// `header_read_timeout` also bounds an idle keep-alive connection after a completed exchange.
/// Source: `proto/h1/conn.rs` (`State::idle` sets `notify_read = true` when
/// `h1_header_read_timeout.is_some()`, so `poll_read_head` arms the timeout).
#[tokio::test]
async fn header_read_timeout_closes_idle_keep_alive_connection() -> TestResult {
    let (mut client, server) = pair().await?;
    let delay = Duration::from_millis(200);
    let mut conn = Box::pin(
        server_http1::Builder::new()
            .half_close(false)
            .keep_alive(true)
            .timer(TokioTimer::new())
            .header_read_timeout(delay)
            .serve_connection(
                TokioIo::new(server),
                service_fn(|_request: Request<Incoming>| async {
                    Ok::<_, Infallible>(Response::new(Full::new(Bytes::from_static(b"ok"))))
                }),
            ),
    );

    // Complete one keep-alive exchange so hyper transitions to `State::idle`.
    let started = Instant::now();
    client.write_all(GET_A).await?;
    let mut got = Vec::new();
    let mut buf = [0_u8; 1024];
    let first_response = async {
        while !got.ends_with(b"ok") {
            let n = client.read(&mut buf).await?;
            if n == 0 {
                return Err("closed before the first keep-alive response finished".into());
            }
            got.extend_from_slice(&buf[..n]);
        }
        Res::Ok(())
    };
    timeout(WAIT, async {
        tokio::select! {
            res = conn.as_mut() => {
                Err(format!("connection ended before the first response finished: {res:?}").into())
            }
            res = first_response => res,
        }
    })
    .await??;
    assert!(got.starts_with(b"HTTP/1.1 200"));

    // Leave the connection idle past `header_read_timeout`; hyper must time it out.
    let err = timeout(WAIT, conn.as_mut())
        .await?
        .expect_err("an idle keep-alive connection must fail after header_read_timeout");
    assert!(err.is_timeout(), "unexpected error: {err}");
    assert!(
        started.elapsed() >= delay,
        "the idle connection ended before the configured {delay:?}"
    );
    drop(conn);

    let mut extra = Vec::new();
    let n = timeout(WAIT, client.read_to_end(&mut extra)).await??;
    assert_eq!(n, 0, "the server must close without writing extra bytes");
    Ok(())
}
