//! Regression guards for the hyper write path that the client stall wrapper relies on: when a flush
//! reaches the transport, and vectored writes.
//!
//! These tests exercise `hyper` and `hyper-util` only, never `pinchline`: they pass from the start
//! and fail when a library upgrade changes a behaviour the proxy relies on. The sources are hyper's
//! `proto/h1/io.rs` (`Buffered::new` picks the Queue strategy when the transport is vectored;
//! `Buffered::poll_flush` writes the queue with `poll_write_vectored` and reaches the transport's
//! `poll_flush` only once it is empty; `WriteBuf::can_buffer`) and `proto/h1/dispatch.rs`
//! (`poll_loop` reads, writes and flushes in turn; `poll_write` refills the queue from the body
//! while it can buffer, before flushing).
//!
//! No socket: a scripted vectored transport accepts at most [`K`] bytes per call and then returns
//! `Pending` once, waking its task at once, like a socket that drains a little at a time. The
//! server uses `max_buf_size` 16 KiB and `half_close(false)`, as in production. Time is never
//! paused and nothing sleeps; every connection is bounded by [`WAIT`].

use std::convert::Infallible;
use std::io::{self, IoSlice};
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Context, Poll, Waker};

use bytes::Bytes;
use hyper::body::{Body, Frame, SizeHint};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response};
use hyper_util::rt::TokioIo;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::time::timeout;

use crate::support::{TestResult, WAIT};

/// Most bytes the transport accepts per call; below [`MAX_BUF`], so one call never drains
/// hyper's write queue.
const K: usize = 4 * 1024;

/// hyper's `max_buf_size`, as production sets it from the default `max_header_bytes`.
const MAX_BUF: usize = 16 * 1024;

/// Size of every body chunk.
const CHUNK: usize = 8 * 1024;

static CHUNK_BYTES: [u8; CHUNK] = [b'x'; CHUNK];

/// One request, after which hyper closes the connection, so the connection future ends.
const REQUEST: &[u8] = b"GET / HTTP/1.1\r\nhost: t\r\nconnection: close\r\n\r\n";

/// State of the connection at one call of the transport's `poll_flush`.
#[derive(Clone, Copy, Debug)]
struct FlushSeen {
    /// Bytes the transport had received.
    received: usize,
    /// Whether the service had returned the response, so its head was in hyper's hands.
    head_handed: bool,
    /// Body bytes hyper had taken from the body.
    body_yielded: usize,
}

/// What the transport and the body saw, shared with the test.
#[derive(Debug, Default)]
struct Wire {
    request_offset: usize,
    received: Vec<u8>,
    write_calls: usize,
    writev_calls: usize,
    /// Vectored writes given more than one non-empty slice.
    multi_slice_writevs: usize,
    pendings: usize,
    flushes: Vec<FlushSeen>,
    head_handed: bool,
    body_yielded: usize,
    body_waker: Option<Waker>,
}

#[derive(Clone, Debug, Default)]
struct Shared(Arc<Mutex<Wire>>);

impl Shared {
    fn wire(&self) -> MutexGuard<'_, Wire> {
        self.0
            .lock()
            .expect("the wire lock is poisoned: a test panicked while holding it")
    }
}

/// The scripted client transport: delivers [`REQUEST`], then reads are `Pending` forever.
#[derive(Debug)]
struct Transport {
    shared: Shared,
    /// Whether the next write is accepted; it alternates with a self-waking `Pending`.
    ready: bool,
}

impl Transport {
    fn new(shared: &Shared) -> Self {
        Self {
            shared: shared.clone(),
            ready: true,
        }
    }

    /// Accepts up to [`K`] bytes from `bufs`, or returns `Pending` and wakes the task.
    fn write(&mut self, cx: &Context<'_>, bufs: &[IoSlice<'_>]) -> Poll<io::Result<usize>> {
        let mut wire = self.shared.wire();
        if !self.ready {
            self.ready = true;
            wire.pendings += 1;
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        self.ready = false;
        let mut taken = 0;
        for slice in bufs {
            let take = slice.len().min(K - taken);
            wire.received.extend_from_slice(&slice[..take]);
            taken += take;
            if taken == K {
                break;
            }
        }
        Poll::Ready(Ok(taken))
    }
}

impl AsyncRead for Transport {
    fn poll_read(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let mut wire = self.shared.wire();
        let rest = &REQUEST[wire.request_offset..];
        if rest.is_empty() {
            // Neither data nor end of file: with `half_close(false)` an end of file would
            // abort the response.
            return Poll::Pending;
        }
        let take = rest.len().min(buf.remaining());
        buf.put_slice(&rest[..take]);
        wire.request_offset += take;
        Poll::Ready(Ok(()))
    }
}

impl AsyncWrite for Transport {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        this.shared.wire().write_calls += 1;
        this.write(cx, &[IoSlice::new(buf)])
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        {
            let mut wire = this.shared.wire();
            wire.writev_calls += 1;
            if bufs.iter().filter(|slice| !slice.is_empty()).count() > 1 {
                wire.multi_slice_writevs += 1;
            }
        }
        this.write(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        true
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let mut wire = self.shared.wire();
        let seen = FlushSeen {
            received: wire.received.len(),
            head_handed: wire.head_handed,
            body_yielded: wire.body_yielded,
        };
        wire.flushes.push(seen);
        if let Some(waker) = wire.body_waker.take() {
            waker.wake();
        }
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

/// When the body hands hyper its next chunk.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Pace {
    /// Every poll: the body always has data ready.
    AlwaysReady,
    /// Only after the transport's `poll_flush` was called since the previous chunk, so that
    /// flushes happen between chunks and not only at the end.
    AfterFlush,
}

/// A response body of `chunks` × [`CHUNK`] bytes, with an exact size hint.
#[derive(Debug)]
struct TestBody {
    shared: Shared,
    chunks: usize,
    pace: Pace,
    flushes_at_last_chunk: Option<usize>,
}

impl Body for TestBody {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Infallible>>> {
        let this = self.get_mut();
        if this.chunks == 0 {
            return Poll::Ready(None);
        }
        let mut wire = this.shared.wire();
        let flushes = wire.flushes.len();
        if this.pace == Pace::AfterFlush && this.flushes_at_last_chunk == Some(flushes) {
            wire.body_waker = Some(cx.waker().clone());
            return Poll::Pending;
        }
        this.flushes_at_last_chunk = Some(flushes);
        this.chunks -= 1;
        wire.body_yielded += CHUNK;
        Poll::Ready(Some(Ok(Frame::data(Bytes::from_static(&CHUNK_BYTES)))))
    }

    fn is_end_stream(&self) -> bool {
        self.chunks == 0
    }

    fn size_hint(&self) -> SizeHint {
        SizeHint::with_exact((self.chunks * CHUNK) as u64)
    }
}

/// Serves [`REQUEST`] over a fresh transport with a body of `chunks` chunks, until hyper
/// closes the connection; returns what the transport saw.
async fn serve(chunks: usize, pace: Pace) -> Result<Shared, Box<dyn std::error::Error>> {
    let shared = Shared::default();
    let for_service = shared.clone();
    let service = service_fn(move |_request: Request<hyper::body::Incoming>| {
        let shared = for_service.clone();
        async move {
            shared.wire().head_handed = true;
            let body = TestBody {
                shared: shared.clone(),
                chunks,
                pace,
                flushes_at_last_chunk: None,
            };
            Ok::<_, Infallible>(Response::new(body))
        }
    });
    let mut http = http1::Builder::new();
    http.half_close(false)
        .max_buf_size(MAX_BUF)
        .keep_alive(true);
    let connection = http.serve_connection(TokioIo::new(Transport::new(&shared)), service);
    timeout(WAIT, connection).await??;
    Ok(shared)
}

/// Length of the response head in `received`.
fn head_len(received: &[u8]) -> Result<usize, Box<dyn std::error::Error>> {
    let end = received
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .ok_or("no complete response head was received")?;
    Ok(end + 4)
}

/// Checks that the whole body arrived after its head.
fn assert_complete(wire: &Wire, total: usize) -> TestResult {
    let body = &wire.received[head_len(&wire.received)?..];
    assert_eq!(body.len(), total, "body bytes received");
    assert!(body.iter().all(|&byte| byte == b'x'), "body bytes intact");
    Ok(())
}

// In Queue mode the transport's `poll_flush` is reached only once hyper's write queue is empty, so
// a completed flush means every byte handed to hyper was accepted, which is why the stall wrapper
// may stop its clock there. At each flush the transport must already hold the head and every body
// byte taken so far.
#[tokio::test]
async fn flush_only_after_buffer_drained() -> TestResult {
    let chunks = 8;
    let shared = serve(chunks, Pace::AfterFlush).await?;
    let wire = shared.wire();
    let head = head_len(&wire.received)?;

    for (i, seen) in wire.flushes.iter().enumerate() {
        let handed = if seen.head_handed {
            head + seen.body_yielded
        } else {
            0
        };
        assert_eq!(
            seen.received, handed,
            "flush #{i} reached the transport with hyper's queue not drained: {seen:?}"
        );
    }
    let mid_body = wire
        .flushes
        .iter()
        .filter(|seen| seen.body_yielded > 0 && seen.body_yielded < chunks * CHUNK)
        .count();
    assert!(
        mid_body >= chunks - 1,
        "only {mid_body} flushes between chunks: the check above proved little"
    );
    assert!(wire.pendings > 0, "the transport never pushed back");
    assert_complete(&wire, chunks * CHUNK)
}

// While the body always has data ready and the client is the bottleneck, hyper refills its queue
// before flushing, so the transport's `poll_flush` is never reached before the body is exhausted.
// This is why counting completed flushes alone would evict a healthy client.
#[tokio::test]
async fn flush_never_completes_while_body_always_ready() -> TestResult {
    let chunks = 64;
    let total = chunks * CHUNK;
    let shared = serve(chunks, Pace::AlwaysReady).await?;
    let wire = shared.wire();
    assert_complete(&wire, total)?;

    assert!(
        !wire.flushes.is_empty(),
        "the end of the response is flushed"
    );
    for (i, seen) in wire.flushes.iter().enumerate() {
        assert_eq!(
            seen.body_yielded, total,
            "flush #{i} completed while the body still had data ready: {seen:?}"
        );
    }
    assert!(
        wire.pendings >= total / K / 2,
        "only {} Pending writes: the client was not the bottleneck",
        wire.pendings
    );
    Ok(())
}

// hyper's Queue strategy, chosen because the transport is vectored, writes only through
// `poll_write_vectored`, head and body chunks as separate slices, with no copy into one buffer. The
// stall wrapper counts progress on that path, so it must be the path in use.
#[tokio::test]
async fn queue_mode_never_calls_poll_write() -> TestResult {
    let chunks = 8;
    let shared = serve(chunks, Pace::AlwaysReady).await?;
    let wire = shared.wire();
    assert_complete(&wire, chunks * CHUNK)?;

    assert_eq!(wire.write_calls, 0, "hyper called poll_write in Queue mode");
    assert!(wire.writev_calls > 0, "hyper never wrote vectored");
    assert!(
        wire.multi_slice_writevs > 0,
        "no vectored write carried more than one slice: the queue was flattened"
    );
    Ok(())
}
