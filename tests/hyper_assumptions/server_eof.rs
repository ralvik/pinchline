//! The server side of a client EOF.

use std::convert::Infallible;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use bytes::Bytes;
use http_body_util::{BodyExt, Empty};
use hyper::body::Incoming;
use hyper::server::conn::http1 as server_http1;
use hyper::service::service_fn;
use hyper::{Request, Response};
use hyper_util::rt::TokioIo;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;
use tokio::sync::Notify;
use tokio::time::timeout;

use crate::support::{BoxedConn, GET_A, Res, TestResult, WAIT, pair};

/// How long a "must not happen" event is watched. Loopback delivers an EOF in microseconds
/// and the control run proves the detection is armed, so this only has to be generous
/// against scheduler hiccups, not against the network.
const NEGATIVE_WINDOW: Duration = Duration::from_millis(300);

/// Sets a flag when dropped: the stand-in for a pending service future's resources.
struct Sentinel(Arc<AtomicBool>);

impl Drop for Sentinel {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

/// Observation points of the never-answering service.
#[derive(Clone)]
struct ServiceObserver {
    dropped: Arc<AtomicBool>,
    started: Arc<Notify>,
}

impl ServiceObserver {
    fn new() -> Self {
        Self {
            dropped: Arc::new(AtomicBool::new(false)),
            started: Arc::new(Notify::new()),
        }
    }

    fn is_dropped(&self) -> bool {
        self.dropped.load(Ordering::SeqCst)
    }
}

/// A hyper server connection whose service future optionally drains the request body and then
/// never resolves, holding a [`Sentinel`].
///
/// The sentinel and the `started` signal are created inside the future, after the drain, so that
/// `started` means the body has been consumed; neither exists until hyper has polled the future.
fn serve_pending(
    stream: TcpStream,
    observer: &ServiceObserver,
    half_close: bool,
    drain_body: bool,
) -> BoxedConn {
    let observer = observer.clone();
    Box::pin(
        server_http1::Builder::new()
            .half_close(half_close)
            .serve_connection(
                TokioIo::new(stream),
                service_fn(move |request: Request<Incoming>| {
                    let observer = observer.clone();
                    async move {
                        if drain_body {
                            let mut body = request.into_body();
                            while let Some(frame) = body.frame().await {
                                if frame.is_err() {
                                    break;
                                }
                            }
                        }
                        let sentinel = Sentinel(Arc::clone(&observer.dropped));
                        observer.started.notify_one();
                        let _sentinel = sentinel;
                        std::future::pending::<Result<Response<Empty<Bytes>>, Infallible>>().await
                    }
                }),
            ),
    )
}

/// A client that has sent `bytes` and a server connection whose service is now pending.
struct Session {
    client: TcpStream,
    conn: BoxedConn,
    observer: ServiceObserver,
}

async fn start_session(bytes: &[u8], half_close: bool) -> Res<Session> {
    start_session_with_drain(bytes, half_close, false).await
}

async fn start_session_with_drain(
    bytes: &[u8],
    half_close: bool,
    drain_body: bool,
) -> Res<Session> {
    let (mut client, server) = pair().await?;
    let observer = ServiceObserver::new();
    let mut conn = serve_pending(server, &observer, half_close, drain_body);
    client.write_all(bytes).await?;
    timeout(WAIT, async {
        tokio::select! {
            res = conn.as_mut() => Err(format!("connection ended before the service ran: {res:?}")),
            () = observer.started.notified() => Ok(()),
        }
    })
    .await??;
    Ok(Session {
        client,
        conn,
        observer,
    })
}

// ---------------------------------------------------------------------------------------
// Client EOF while the service future is pending
// ---------------------------------------------------------------------------------------

/// How the client ends its side of the connection.
#[derive(Clone, Copy, Debug)]
enum Close {
    /// The socket is dropped: both directions close.
    Full,
    /// `shutdown(Write)` only: the read half stays open, the server just sees EOF.
    WriteHalf,
}

/// Closes the client as `how` says and returns the stream to keep alive, if any.
async fn close_client(client: TcpStream, how: Close) -> Res<Option<TcpStream>> {
    match how {
        Close::Full => Ok(None),
        Close::WriteHalf => {
            let mut client = client;
            client.shutdown().await?;
            Ok(Some(client))
        }
    }
}

async fn eof_drops_pending_future(how: Close) -> TestResult {
    let Session {
        client,
        mut conn,
        observer,
    } = start_session(GET_A, false).await?;
    assert!(
        !observer.is_dropped(),
        "service future dropped before any EOF"
    );

    let _keep = close_client(client, how).await?;

    // hyper's server read path (`mid_message_detect_eof`, proto/h1/conn.rs): with
    // `half_close(false)` and an empty read buffer it reads, sees EOF and fails the
    // connection with `incomplete message`.
    let outcome = timeout(WAIT, conn.as_mut()).await?;
    let err = outcome.expect_err("an EOF mid-exchange must end the connection with an error");
    assert!(err.is_incomplete_message(), "unexpected error: {err}");

    // The connection future is dropped as a connection task does once it completes; the
    // service future it holds goes with it.
    drop(conn);
    assert!(
        observer.is_dropped(),
        "service future survived the connection"
    );
    Ok(())
}

/// With `half_close(false)` a client EOF drops the pending service future. A mutation to
/// `half_close(true)` leaves the connection pending until the timeout.
#[tokio::test]
async fn client_eof_drops_pending_service_future() -> TestResult {
    eof_drops_pending_future(Close::Full).await?;
    eof_drops_pending_future(Close::WriteHalf).await
}

/// Known limit: extra bytes in the read buffer disable EOF detection.
///
/// Characterisation of hyper: `mid_message_detect_eof` (`proto/h1/conn.rs`) returns `Pending`
/// without reading while `read_buf` is not empty. It documents a known limitation, it is not a
/// feature: when hyper starts detecting EOF here, this test fails and the limitation no longer
/// applies.
#[tokio::test]
async fn pipelined_bytes_disable_eof_detection() -> TestResult {
    // Control: the same server and request without extra bytes does detect the EOF, so a
    // silent connection below means "disabled", not "the detection never worked here".
    let Session {
        client,
        mut conn,
        observer,
    } = start_session(GET_A, false).await?;
    drop(client);
    timeout(WAIT, conn.as_mut())
        .await?
        .expect_err("control: the EOF must end the connection");
    drop(conn);
    assert!(observer.is_dropped(), "control: service future survived");

    // Pipelined: a second request, cut in the middle, sits in the read buffer.
    let mut bytes = GET_A.to_vec();
    bytes.extend_from_slice(b"GET /b HTTP/1.1\r\nho");
    let Session {
        client,
        mut conn,
        observer,
    } = start_session(&bytes, false).await?;
    drop(client);
    let observed = timeout(NEGATIVE_WINDOW, conn.as_mut()).await;
    assert!(
        observed.is_err(),
        "EOF was detected with pipelined bytes buffered: {observed:?}; hyper now notices a disconnect behind buffered bytes"
    );
    assert!(
        !observer.is_dropped(),
        "service future dropped despite buffered bytes"
    );
    drop(conn);
    Ok(())
}

/// Any bytes left in hyper's read buffer after a complete request body (such as a trailing `\r\n`
/// per RFC 9112 §2.2, arbitrary stray bytes, or a pipelined request) disable EOF detection even
/// after the body has been fully consumed.
#[tokio::test]
async fn trailing_bytes_after_post_body_disable_eof_detection() -> TestResult {
    const CONTENT_LENGTH_POST: &[u8] =
        b"POST /v1/chat/completions HTTP/1.1\r\nhost: t\r\ncontent-length: 2\r\n\r\n{}";
    const CHUNKED_POST: &[u8] = b"POST /v1/chat/completions HTTP/1.1\r\nhost: t\r\n\
         transfer-encoding: chunked\r\n\r\n2\r\n{}\r\n0\r\n\r\n";

    let bodies: &[(&str, &[u8])] = &[
        ("content-length", CONTENT_LENGTH_POST),
        ("chunked", CHUNKED_POST),
    ];
    let suffixes: &[(&str, &[u8])] = &[
        ("trailing CRLF", b"\r\n"),
        ("stray bytes", b"zz"),
        ("pipelined GET", b"GET /b HTTP/1.1\r\nhost: t\r\n\r\n"),
    ];

    for &(framing, request) in bodies {
        // Control: once the body is drained with no trailing bytes, both Full and WriteHalf
        // closes surface EOF immediately.
        for how in [Close::Full, Close::WriteHalf] {
            let Session {
                client,
                mut conn,
                observer,
            } = start_session_with_drain(request, false, true).await?;
            let _keep = close_client(client, how).await?;
            let err = timeout(WAIT, conn.as_mut())
                .await?
                .expect_err("control: EOF after a complete POST body must end the connection");
            assert!(err.is_incomplete_message(), "unexpected error: {err:?}");
            drop(conn);
            assert!(
                observer.is_dropped(),
                "{framing} control ({how:?}): service future survived"
            );
        }

        // Trailing bytes left in hyper's read buffer after the consumed body disable EOF
        // detection.
        for &(label, suffix) in suffixes {
            for how in [Close::Full, Close::WriteHalf] {
                let mut bytes = request.to_vec();
                bytes.extend_from_slice(suffix);
                let Session {
                    client,
                    mut conn,
                    observer,
                } = start_session_with_drain(&bytes, false, true).await?;
                let _keep = close_client(client, how).await?;
                let observed = timeout(NEGATIVE_WINDOW, conn.as_mut()).await;
                assert!(
                    observed.is_err(),
                    "{framing} / {label} ({how:?}): EOF was detected with trailing bytes \
                     buffered: {observed:?}; hyper now notices a disconnect behind buffered bytes"
                );
                assert!(
                    !observer.is_dropped(),
                    "{framing} / {label} ({how:?}): service future dropped despite buffered \
                     trailing bytes"
                );
                drop(conn);
            }
        }
    }
    Ok(())
}
