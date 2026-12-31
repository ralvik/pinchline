//! Server buffer limits and the handling of request and response bodies.

use std::convert::Infallible;
use std::panic::catch_unwind;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use bytes::Bytes;
use http_body_util::{Empty, Full};
use hyper::body::Incoming;
use hyper::server::conn::http1 as server_http1;
use hyper::service::service_fn;
use hyper::{Request, Response};
use hyper_util::rt::TokioIo;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::timeout;

use crate::support::{
    BoxedConn, CountingBody, Res, TestResult, WAIT, count_occurrences, pair, panic_message,
    recorded,
};

/// Runs the server connection `conn` while `client` reads until `FIN`; returns how the
/// connection ended and the bytes the client got.
///
/// # Errors
/// Either side did not finish within [`WAIT`], or the client's read failed.
async fn serve_until_fin(
    conn: impl Future<Output = hyper::Result<()>>,
    client: &mut TcpStream,
) -> Res<(hyper::Result<()>, Vec<u8>)> {
    let (ended, response) = tokio::join!(timeout(WAIT, conn), async {
        let mut got = Vec::new();
        timeout(WAIT, client.read_to_end(&mut got)).await??;
        Res::Ok(got)
    });
    Ok((ended?, response?))
}

// ---------------------------------------------------------------------------------------
// max_buf_size
// ---------------------------------------------------------------------------------------

/// Serves one `Connection: close` request on `stream` and answers `200`, flagging the call.
fn serve_ok(stream: TcpStream, max_buf: usize, called: &Arc<AtomicBool>) -> BoxedConn {
    let called = Arc::clone(called);
    Box::pin(
        server_http1::Builder::new()
            .half_close(false)
            .max_buf_size(max_buf)
            .serve_connection(
                TokioIo::new(stream),
                service_fn(move |_request: Request<Incoming>| {
                    called.store(true, Ordering::SeqCst);
                    async { Ok::<_, Infallible>(Response::new(Empty::<Bytes>::new())) }
                }),
            ),
    )
}

/// 8192 is the smallest `max_buf_size` and serves a request; one byte less panics (hyper
/// `server::conn::http1::Builder::max_buf_size`, an `assert!`).
///
/// The panic is raised by the setter itself, before any connection exists. `catch_unwind`
/// is used here only to observe the library's contract, never to continue after a panic.
#[tokio::test]
async fn minimum_max_buf_size_serves_a_request() -> TestResult {
    let (mut client, server) = pair().await?;
    let called = Arc::new(AtomicBool::new(false));
    let conn = serve_ok(server, 8192, &called);
    client
        .write_all(b"GET / HTTP/1.1\r\nhost: t\r\nconnection: close\r\n\r\n")
        .await?;
    let (ended, response) = serve_until_fin(conn, &mut client).await?;
    ended.expect("a request must be served at the minimum max_buf_size");
    assert!(response.starts_with(b"HTTP/1.1 200"));
    assert!(called.load(Ordering::SeqCst));

    let panicked = catch_unwind(|| {
        server_http1::Builder::new().max_buf_size(8191);
    });
    let payload = panicked.expect_err("max_buf_size(8191) must panic");
    let message = panic_message(payload.as_ref());
    assert!(
        message.contains("max_buf_size"),
        "unexpected panic: {message}"
    );
    Ok(())
}

/// A head larger than `max_buf_size` is refused by hyper itself, the service is never called, and
/// no JSON body is produced.
///
/// hyper answers `431` and closes while bytes are still unread, so the client may see the reset
/// instead of the response; both are accepted, a body is not.
#[tokio::test]
async fn oversized_request_head_is_rejected_by_hyper() -> TestResult {
    let (mut client, server) = pair().await?;
    let called = Arc::new(AtomicBool::new(false));
    let conn = serve_ok(server, 16384, &called);

    let mut head = b"GET / HTTP/1.1\r\nhost: t\r\nx-big: ".to_vec();
    head.extend(std::iter::repeat_n(b'a', 20 * 1024));
    head.extend_from_slice(b"\r\n\r\n");

    let (ended, received) = tokio::join!(timeout(WAIT, conn), async {
        client.write_all(&head).await?;
        let mut got = Vec::new();
        // A reset after the response is an error here; what arrived before it counts.
        let read = timeout(WAIT, client.read_to_end(&mut got)).await?;
        Res::Ok((got, read.err().map(|err| err.kind())))
    });
    let err = ended?.expect_err("an oversized head must fail the connection");
    assert!(err.is_parse_too_large(), "unexpected error: {err}");
    assert!(
        !called.load(Ordering::SeqCst),
        "the service saw an oversized request"
    );

    let (got, _read_error) = received?;
    if !got.is_empty() {
        assert!(
            got.starts_with(b"HTTP/1.1 431"),
            "unexpected response: {:?}",
            String::from_utf8_lossy(&got)
        );
        assert!(
            !got.contains(&b'{'),
            "hyper's own error response carries no JSON body"
        );
    }
    Ok(())
}

// ---------------------------------------------------------------------------------------
// Server stops polling a known-length body after its last byte
// ---------------------------------------------------------------------------------------

/// hyper's server stops polling a body of known length once its last byte is queued, so the body
/// never reports its end. This is why the proxy marks the exchange complete on the last chunk.
/// Source: `proto/h1/dispatch.rs` `poll_write` (`!can_write_body()` clears the body). Mutation:
/// expecting a final `Ready(None)` poll fails the assertion on `end_seen`.
#[tokio::test]
async fn server_stops_polling_a_known_length_body_after_its_last_byte() -> TestResult {
    let polls = Arc::new(AtomicUsize::new(0));
    let end_seen = Arc::new(AtomicBool::new(false));
    let dropped = Arc::new(AtomicBool::new(false));
    let chunks = vec![
        Bytes::from_static(b"one "),
        Bytes::from_static(b"two "),
        Bytes::from_static(b"three"),
    ];
    let total: u64 = chunks.iter().map(|chunk| chunk.len() as u64).sum();

    let (mut client, server) = pair().await?;
    let body_polls = Arc::clone(&polls);
    let body_end = Arc::clone(&end_seen);
    let body_dropped = Arc::clone(&dropped);
    let conn = server_http1::Builder::new()
        .half_close(false)
        .serve_connection(
            TokioIo::new(server),
            service_fn(move |_request: Request<Incoming>| {
                let body = CountingBody {
                    chunks: chunks.clone(),
                    polls: Arc::clone(&body_polls),
                    end_seen: Arc::clone(&body_end),
                    dropped: Arc::clone(&body_dropped),
                    left: total,
                };
                async move { Ok::<_, Infallible>(Response::new(body)) }
            }),
        );

    client
        .write_all(b"GET / HTTP/1.1\r\nhost: t\r\nconnection: close\r\n\r\n")
        .await?;
    let (ended, got) = serve_until_fin(conn, &mut client).await?;
    ended.expect("the exchange must complete");
    assert!(got.starts_with(b"HTTP/1.1 200"));
    assert!(
        got.windows(b"content-length: 13".len())
            .any(|window| window == b"content-length: 13"),
        "the body must be framed by its known length"
    );
    assert!(got.ends_with(b"one two three"));

    assert_eq!(
        polls.load(Ordering::SeqCst),
        3,
        "exactly one poll per chunk, none after the last byte"
    );
    assert!(
        !end_seen.load(Ordering::SeqCst),
        "the body was polled again after its last byte and saw its end"
    );
    assert!(
        dropped.load(Ordering::SeqCst),
        "the body is dropped once its last byte is queued"
    );
    Ok(())
}

// ---------------------------------------------------------------------------------------
// Server drops a body in the poll_write that ends it
// ---------------------------------------------------------------------------------------

/// What the stuck transport and the body under test saw, shared between them.
#[derive(Default)]
struct Observed {
    /// The body was dropped.
    dropped: AtomicBool,
    /// The body was polled after its end and answered `Ready(None)`.
    end_seen: AtomicBool,
    /// Calls of the body's `poll_frame`.
    polls: AtomicUsize,
    /// Calls of `poll_write` or `poll_write_vectored`; every one is `Pending`, so none
    /// accepts a byte.
    write_attempts: AtomicUsize,
    /// Calls of `poll_flush`; every one is `Pending`.
    flush_attempts: AtomicUsize,
    /// Writes and flushes attempted while the body was still alive.
    io_before_drop: AtomicUsize,
}

impl Observed {
    fn io_attempted(&self) {
        if !self.dropped.load(Ordering::SeqCst) {
            self.io_before_drop.fetch_add(1, Ordering::SeqCst);
        }
    }
}

/// An in-memory server transport that hands over one request and then never makes progress:
/// reads stay `Pending`, and no write or flush is ever accepted, so a client that never reads
/// is modelled without a socket and without a large body.
struct StuckTransport {
    request: &'static [u8],
    seen: Arc<Observed>,
}

impl tokio::io::AsyncRead for StuckTransport {
    fn poll_read(
        mut self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        if self.request.is_empty() {
            // Neither data nor end of file: with `half_close(false)` an end of file would end
            // the connection for a reason other than the one under test.
            return Poll::Pending;
        }
        let take = self.request.len().min(buf.remaining());
        buf.put_slice(&self.request[..take]);
        self.request = &self.request[take..];
        Poll::Ready(Ok(()))
    }
}

impl tokio::io::AsyncWrite for StuckTransport {
    fn poll_write(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        _buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        self.seen.write_attempts.fetch_add(1, Ordering::SeqCst);
        self.seen.io_attempted();
        Poll::Pending
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        _bufs: &[std::io::IoSlice<'_>],
    ) -> Poll<std::io::Result<usize>> {
        self.seen.write_attempts.fetch_add(1, Ordering::SeqCst);
        self.seen.io_attempted();
        Poll::Pending
    }

    fn is_write_vectored(&self) -> bool {
        true
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        self.seen.flush_attempts.fetch_add(1, Ordering::SeqCst);
        self.seen.io_attempted();
        Poll::Pending
    }

    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Poll::Pending
    }
}

/// How the body under test ends.
#[derive(Clone, Copy)]
enum Ending {
    /// Two data frames; `is_end_stream()` turns true with the second.
    EndStreamOnLastFrame,
    /// An error at the first poll.
    ErrorFirst,
}

/// A response body of unknown length, so hyper frames it chunked, that records its polls, its
/// end and its drop.
struct EndingBody {
    frames: Vec<Bytes>,
    ending: Ending,
    seen: Arc<Observed>,
}

impl Drop for EndingBody {
    fn drop(&mut self) {
        self.seen.dropped.store(true, Ordering::SeqCst);
    }
}

impl hyper::body::Body for EndingBody {
    type Data = Bytes;
    type Error = std::io::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
    ) -> Poll<Option<Result<hyper::body::Frame<Bytes>, std::io::Error>>> {
        self.seen.polls.fetch_add(1, Ordering::SeqCst);
        if let Ending::ErrorFirst = self.ending {
            return Poll::Ready(Some(Err(std::io::Error::other("the upstream failed"))));
        }
        if self.frames.is_empty() {
            self.seen.end_seen.store(true, Ordering::SeqCst);
            return Poll::Ready(None);
        }
        let chunk = self.frames.remove(0);
        Poll::Ready(Some(Ok(hyper::body::Frame::data(chunk))))
    }

    fn is_end_stream(&self) -> bool {
        matches!(self.ending, Ending::EndStreamOnLastFrame) && self.frames.is_empty()
    }
}

/// A request the stuck transport hands over in its first read.
const STUCK_REQUEST: &[u8] = b"GET / HTTP/1.1\r\nhost: t\r\n\r\n";

/// Serves [`STUCK_REQUEST`] over a [`StuckTransport`] with an [`EndingBody`] and polls the
/// connection once; returns that poll and what was observed.
///
/// One poll by hand, with a waker that does nothing: whatever hyper does with the body, it
/// does in that poll, and nothing outside it can move the connection on.
fn serve_once(ending: Ending) -> (Poll<hyper::Result<()>>, Arc<Observed>, BoxedConn) {
    let seen = Arc::new(Observed::default());
    let transport = StuckTransport {
        request: STUCK_REQUEST,
        seen: Arc::clone(&seen),
    };
    let body_seen = Arc::clone(&seen);
    let mut conn: BoxedConn = Box::pin(
        server_http1::Builder::new()
            .half_close(false)
            .serve_connection(
                TokioIo::new(transport),
                service_fn(move |_request: Request<Incoming>| {
                    let body = EndingBody {
                        frames: vec![Bytes::from_static(b"one "), Bytes::from_static(b"two")],
                        ending,
                        seen: Arc::clone(&body_seen),
                    };
                    async move { Ok::<_, Infallible>(Response::new(body)) }
                }),
            ),
    );
    let poll = conn
        .as_mut()
        .poll(&mut Context::from_waker(std::task::Waker::noop()));
    (poll, seen, conn)
}

/// hyper's server drops a chunked response body in the `poll_write` that queues its last frame,
/// before any flush and without waiting for the client to read. Source: hyper
/// `proto/h1/dispatch.rs`, `Dispatcher::poll_write` (`is_end_stream()` after a data frame sets the
/// clear flag and `write_body_and_end` queues the terminating chunk) and `Drop for OptGuard` (the
/// body is dropped at the end of that scope). This is why the relay gives a failure verdict in the
/// poll that ends the body and why a client that does not read cannot hold the `Slot`. Mutation:
/// deferring the drop to a later `Ready(None)` or to a completed flush fails `dropped` or
/// `end_seen`.
#[test]
fn server_drops_chunked_body_on_end_stream_before_client_reads() {
    let (poll, seen, mut conn) = serve_once(Ending::EndStreamOnLastFrame);

    assert!(poll.is_pending(), "the transport never accepts a byte");
    assert!(
        seen.dropped.load(Ordering::SeqCst),
        "the body is dropped with its last frame"
    );
    assert!(
        !seen.end_seen.load(Ordering::SeqCst),
        "the body is never asked for a `Ready(None)`"
    );
    assert_eq!(seen.polls.load(Ordering::SeqCst), 2, "one poll per frame");
    assert_eq!(
        seen.io_before_drop.load(Ordering::SeqCst),
        0,
        "no write or flush was attempted while the body was alive"
    );
    assert_eq!(
        seen.flush_attempts.load(Ordering::SeqCst),
        0,
        "no flush was ever reached"
    );

    // A second poll changes nothing for the body: it is gone.
    assert!(
        conn.as_mut()
            .poll(&mut Context::from_waker(std::task::Waker::noop()))
            .is_pending()
    );
    assert_eq!(seen.polls.load(Ordering::SeqCst), 2);
    assert!(!seen.end_seen.load(Ordering::SeqCst));
    assert_eq!(seen.flush_attempts.load(Ordering::SeqCst), 0);
}

/// hyper's server drops a response body whose `poll_frame` returns an error in that same
/// `poll_write`, which ends the connection with the error, before any write or flush. Source: hyper
/// `proto/h1/dispatch.rs`, `Dispatcher::poll_write` (the error sets the clear flag and is returned
/// with `?`) and `Drop for OptGuard`.
#[test]
fn server_drops_body_on_frame_error() {
    let (poll, seen, _conn) = serve_once(Ending::ErrorFirst);

    assert!(
        matches!(poll, Poll::Ready(Err(_))),
        "a body error ends the connection with an error"
    );
    assert!(
        seen.dropped.load(Ordering::SeqCst),
        "the body is dropped with its error"
    );
    assert!(!seen.end_seen.load(Ordering::SeqCst));
    assert_eq!(
        seen.polls.load(Ordering::SeqCst),
        1,
        "polled once, no retry"
    );
    assert_eq!(seen.io_before_drop.load(Ordering::SeqCst), 0);
    assert_eq!(
        seen.write_attempts.load(Ordering::SeqCst),
        0,
        "the queued head is never written"
    );
    assert_eq!(seen.flush_attempts.load(Ordering::SeqCst), 0);
}

// ---------------------------------------------------------------------------------------
// An unread request body is never parsed as a request
// ---------------------------------------------------------------------------------------

/// Text of a request that the guard tests hide inside a request body.
const SMUGGLED: &[u8] = b"GET /smuggled HTTP/1.1\r\nhost: t\r\n\r\n";

/// A hyper server connection whose service answers `ok` at once without touching the request
/// body, and records the target of every request it is called with.
fn serve_recording(stream: TcpStream, targets: &Arc<Mutex<Vec<String>>>) -> BoxedConn {
    let targets = Arc::clone(targets);
    Box::pin(
        server_http1::Builder::new()
            .half_close(false)
            .serve_connection(
                TokioIo::new(stream),
                service_fn(move |request: Request<Incoming>| {
                    targets
                        .lock()
                        .expect("the recorder is never poisoned: nothing panics while holding it")
                        .push(request.uri().to_string());
                    // The request, and with it the body, is dropped unread.
                    drop(request);
                    async {
                        Ok::<_, Infallible>(Response::new(Full::new(Bytes::from_static(b"ok"))))
                    }
                }),
            ),
    )
}

/// Safety of answering before reading the body, without `Connection: close` (e.g. `400
/// unsupported_request` for `Transfer-Encoding: gzip, chunked`): bytes of an unread body are never
/// parsed as a request. Source: `proto/h1/dispatch.rs` (`poll_read`, the branch "body receiver
/// dropped before eof") and `Conn::poll_drain_or_close_read` in `proto/h1/conn.rs`: hyper polls the
/// body once; if it ended in that poll the connection goes on at the right byte boundary, otherwise
/// reading stops and the connection closes.
///
/// Here the whole body is already in the read buffer, so that one poll ends it: the second
/// request is parsed after the body, the connection is reused, and `/smuggled` never reaches
/// the service.
#[tokio::test]
async fn unread_body_already_buffered_is_skipped_not_parsed_as_a_request() -> TestResult {
    let (mut client, server) = pair().await?;
    let targets = Arc::new(Mutex::new(Vec::new()));
    let conn = serve_recording(server, &targets);

    let mut bytes = format!(
        "POST /first HTTP/1.1\r\nhost: t\r\ncontent-length: {}\r\n\r\n",
        SMUGGLED.len()
    )
    .into_bytes();
    bytes.extend_from_slice(SMUGGLED);
    bytes.extend_from_slice(b"GET /second HTTP/1.1\r\nhost: t\r\nconnection: close\r\n\r\n");
    // One write, before the server connection is first polled: everything is in one read.
    client.write_all(&bytes).await?;

    let (ended, got) = serve_until_fin(conn, &mut client).await?;
    ended.expect("the connection must end cleanly after the `Connection: close` request");

    assert_eq!(
        recorded(&targets),
        ["/first", "/second"],
        "the service must see the two real requests and never the hidden one"
    );
    assert_eq!(
        count_occurrences(&got, b"HTTP/1.1 200"),
        2,
        "two responses expected, got {:?}",
        String::from_utf8_lossy(&got)
    );
    Ok(())
}

/// Same safety as above for a body that is still arriving: the one poll finds data but not the
/// end, so hyper stops reading and closes after the response. Bytes written later are never
/// parsed (`Conn::poll_drain_or_close_read`: "If still in `Reading::Body`, just give up").
#[tokio::test]
async fn unread_body_still_arriving_closes_the_connection_and_is_never_parsed() -> TestResult {
    let (mut client, server) = pair().await?;
    let targets = Arc::new(Mutex::new(Vec::new()));
    let mut conn = serve_recording(server, &targets);

    let mut bytes =
        b"POST /first HTTP/1.1\r\nhost: t\r\ntransfer-encoding: chunked\r\n\r\n".to_vec();
    bytes.extend_from_slice(format!("{:x}\r\n", SMUGGLED.len()).as_bytes());
    bytes.extend_from_slice(SMUGGLED);
    bytes.extend_from_slice(b"\r\n");
    client.write_all(&bytes).await?;

    // The server connection ends once the exchange is over; the client sees the response first.
    let client_side = async {
        let mut got = Vec::new();
        let mut buf = [0_u8; 1024];
        while !got.ends_with(b"ok") {
            let n = timeout(WAIT, client.read(&mut buf)).await??;
            if n == 0 {
                return Err("closed before the response was complete".into());
            }
            got.extend_from_slice(&buf[..n]);
        }
        // Only now more bytes arrive; the connection may already be closed, so a failed write
        // is acceptable.
        let _ = client.write_all(SMUGGLED).await;
        let mut rest = Vec::new();
        match timeout(WAIT, client.read_to_end(&mut rest)).await? {
            Ok(_) => {}
            Err(err) if err.kind() == std::io::ErrorKind::ConnectionReset => {}
            Err(err) => return Err(err.into()),
        }
        Res::Ok((got, rest))
    };
    let (ended, received) = tokio::join!(timeout(WAIT, conn.as_mut()), client_side);
    // Whether hyper reports an error or a clean end here is not what is guarded.
    let _ = ended?;
    let (got, rest) = received?;

    assert!(got.starts_with(b"HTTP/1.1 200"));
    assert!(
        rest.is_empty(),
        "no second response may follow: {:?}",
        String::from_utf8_lossy(&rest)
    );
    assert_eq!(
        recorded(&targets),
        ["/first"],
        "the bytes written after the response must never be parsed as a request"
    );
    Ok(())
}

// ---------------------------------------------------------------------------------------
// The transport is shut down after the flushed answer, and the connection waits for it
// ---------------------------------------------------------------------------------------

/// What a [`ShutdownRecorder`] did for hyper, and what the test lets it do.
#[derive(Default)]
struct Recorded {
    /// Bytes accepted from hyper, in order.
    written: Vec<u8>,
    /// Length of `written` at the last completed flush.
    flushed: usize,
    /// Reads since the first call of `poll_shutdown`.
    reads_after_shutdown: usize,
    /// Calls of `poll_shutdown`.
    shutdowns: usize,
    /// Lengths of `written` and `flushed` at the first call of `poll_shutdown`.
    at_shutdown: Option<(usize, usize)>,
    /// Whether a flush completes; it is pending until then.
    flush_open: bool,
    /// Whether the shutdown completes; it is pending until then.
    shutdown_open: bool,
}

/// An in-memory server transport that hands over the start of a request, then never the rest of its
/// body, and records the calls of hyper. The test polls by hand, so it wakes nobody.
struct ShutdownRecorder {
    request: &'static [u8],
    seen: Arc<Mutex<Recorded>>,
}

fn lock(seen: &Mutex<Recorded>) -> std::sync::MutexGuard<'_, Recorded> {
    seen.lock()
        .expect("the record is never poisoned: nothing panics while holding it")
}

impl tokio::io::AsyncRead for ShutdownRecorder {
    fn poll_read(
        mut self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        {
            let mut seen = lock(&self.seen);
            if seen.shutdowns > 0 {
                seen.reads_after_shutdown += 1;
            }
        }
        if self.request.is_empty() {
            return Poll::Pending;
        }
        let take = self.request.len().min(buf.remaining());
        buf.put_slice(&self.request[..take]);
        self.request = &self.request[take..];
        Poll::Ready(Ok(()))
    }
}

impl tokio::io::AsyncWrite for ShutdownRecorder {
    fn poll_write(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        lock(&self.seen).written.extend_from_slice(buf);
        Poll::Ready(Ok(buf.len()))
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        let mut seen = lock(&self.seen);
        if !seen.flush_open {
            return Poll::Pending;
        }
        seen.flushed = seen.written.len();
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        let mut seen = lock(&self.seen);
        seen.shutdowns += 1;
        let lengths = (seen.written.len(), seen.flushed);
        seen.at_shutdown.get_or_insert(lengths);
        if seen.shutdown_open {
            Poll::Ready(Ok(()))
        } else {
            Poll::Pending
        }
    }
}

/// hyper's server shuts the transport down only once the whole response has been flushed to it,
/// reads nothing after that, and stays pending until the shutdown completes.
///
/// The proxy waits for its client to close inside `poll_shutdown`, which is right only if the
/// answer is already sent and hyper neither takes the bytes left nor ends the connection meanwhile.
/// Source: hyper `proto/h1/dispatch.rs` `poll_inner` and `proto/h1/io.rs`
/// `Buffered::poll_shutdown`, which flushes first.
///
/// A refused request with `Upgrade` is the second case because up to hyper 1.13.0 its connection
/// ended as if it were upgraded, with no shutdown at all (`should_cancel_upgrade`,
/// `proto/h1/role.rs`).
#[test]
fn shutdown_follows_the_flushed_reply_and_holds_the_connection() {
    // Each declares a body and delivers only its start, so hyper gives up on the rest.
    const PLAIN: &[u8] = b"POST / HTTP/1.1\r\nhost: t\r\ncontent-length: 1000\r\n\r\nstart";
    const UPGRADE: &[u8] = b"POST / HTTP/1.1\r\nhost: t\r\nconnection: upgrade\r\nupgrade: h2c\r\n\
        content-length: 1000\r\n\r\nstart";
    const REFUSAL: &[u8] = b"refused";

    for (what, request) in [("a plain request", PLAIN), ("a refused upgrade", UPGRADE)] {
        let seen = Arc::new(Mutex::new(Recorded::default()));
        let transport = ShutdownRecorder {
            request,
            seen: Arc::clone(&seen),
        };
        let mut conn: BoxedConn = Box::pin(
            server_http1::Builder::new()
                .half_close(false)
                .serve_connection(
                    TokioIo::new(transport),
                    service_fn(|_request: Request<Incoming>| async {
                        let mut refusal = Response::new(Full::new(Bytes::from_static(REFUSAL)));
                        *refusal.status_mut() = hyper::StatusCode::PAYLOAD_TOO_LARGE;
                        Ok::<_, Infallible>(refusal)
                    }),
                ),
        );
        let mut poll = || {
            conn.as_mut()
                .poll(&mut Context::from_waker(std::task::Waker::noop()))
        };

        for _ in 0..3 {
            assert!(poll().is_pending(), "{what}: the answer is not flushed yet");
            assert_eq!(
                lock(&seen).shutdowns,
                0,
                "{what}: shut down before the flush"
            );
        }

        lock(&seen).flush_open = true;
        for _ in 0..3 {
            let ended = poll();
            assert!(
                ended.is_pending(),
                "{what}: the connection must wait for the shutdown, got {ended:?}"
            );
        }
        let recorded = lock(&seen);
        let answer = String::from_utf8_lossy(&recorded.written);
        assert!(answer.starts_with("HTTP/1.1 413 "), "{what}: {answer}");
        assert!(answer.ends_with("\r\n\r\nrefused"), "{what}: {answer}");
        let whole = recorded.written.len();
        assert_eq!(
            recorded.at_shutdown,
            Some((whole, whole)),
            "{what}: bytes written and flushed at the first shutdown"
        );
        assert_eq!(recorded.reads_after_shutdown, 0, "{what}: reads after it");
        drop(recorded);

        lock(&seen).shutdown_open = true;
        let ended = poll();
        assert!(
            matches!(ended, Poll::Ready(Ok(()))),
            "{what}: expected the end of the connection, got {ended:?}"
        );
        assert_eq!(
            lock(&seen).reads_after_shutdown,
            0,
            "{what}: reads after it"
        );
    }
}
