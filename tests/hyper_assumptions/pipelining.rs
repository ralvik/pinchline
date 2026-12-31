//! When a pipelined request reaches its handler, over an in-memory transport.

use std::convert::Infallible;
use std::future::poll_fn;
use std::io::{self, IoSlice};
use std::pin::{Pin, pin};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Context, Poll, Waker};

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::server::conn::http1 as server_http1;
use hyper::service::service_fn;
use hyper::{Request, Response};
use hyper_util::rt::TokioIo;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::sync::Notify;
use tokio::time::timeout;

use crate::support::{BoxedConn, CountingBody, TestResult, WAIT, count_occurrences, recorded};

// ---------------------------------------------------------------------------------------
// A pipelined request waits for the first response to be flushed
// ---------------------------------------------------------------------------------------

/// Two pipelined requests. The first has a body, as an inference request does.
const PIPELINED: &[u8] = b"POST /first HTTP/1.1\r\nhost: t\r\ncontent-length: 5\r\n\r\nhello\
GET /second HTTP/1.1\r\nhost: t\r\n\r\n";

#[derive(Default)]
struct GateState {
    input: &'static [u8],
    /// Bytes of `input` already handed to hyper.
    read: usize,
    /// Bytes of `input` hyper may read so far; the rest arrives on [`Gate::deliver_rest`].
    readable: usize,
    open: bool,
    blocked_writes: usize,
    written: Vec<u8>,
    writer: Option<Waker>,
}

/// Vectored transport that delivers its input and accepts no byte until it is opened.
#[derive(Clone)]
struct Gate(Arc<Mutex<GateState>>);

impl Gate {
    /// Delivers the whole of `input` at once.
    fn new(input: &'static [u8]) -> Self {
        Self::staged(input, input.len())
    }

    /// Delivers `input[..first]`, then nothing until [`Self::deliver_rest`].
    fn staged(input: &'static [u8], first: usize) -> Self {
        Self(Arc::new(Mutex::new(GateState {
            input,
            readable: first,
            ..GateState::default()
        })))
    }

    /// Makes the rest of the input readable. Wakes nobody: the tests that stage their input
    /// poll the connection by hand.
    fn deliver_rest(&self) {
        let mut state = self.state();
        state.readable = state.input.len();
    }

    fn state(&self) -> MutexGuard<'_, GateState> {
        self.0
            .lock()
            .expect("the gate is never poisoned: nothing panics while holding it")
    }

    fn open(&self) {
        let writer = {
            let mut state = self.state();
            state.open = true;
            state.writer.take()
        };
        if let Some(writer) = writer {
            writer.wake();
        }
    }

    fn accept(&self, cx: &Context<'_>, bufs: &[IoSlice<'_>]) -> Poll<io::Result<usize>> {
        let mut state = self.state();
        if !state.open {
            state.blocked_writes += 1;
            state.writer = Some(cx.waker().clone());
            return Poll::Pending;
        }
        let before = state.written.len();
        for buf in bufs {
            state.written.extend_from_slice(buf);
        }
        Poll::Ready(Ok(state.written.len() - before))
    }
}

impl AsyncRead for Gate {
    fn poll_read(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let mut state = self.state();
        let input = state.input;
        let rest = &input[state.read..state.readable];
        if rest.is_empty() {
            // The client stays connected and says nothing more, so no wake-up is owed.
            return Poll::Pending;
        }
        let take = rest.len().min(buf.remaining());
        buf.put_slice(&rest[..take]);
        state.read += take;
        Poll::Ready(Ok(()))
    }
}

impl AsyncWrite for Gate {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.accept(cx, &[IoSlice::new(buf)])
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        self.accept(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        true
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

/// A pipelined second request does not enter its handler while the first response is unflushed.
/// Source: hyper `proto/h1/conn.rs` (`can_read_head` needs `Reading::Init`; once the request body
/// has been read, only `Conn::poll_flush` calls `try_keep_alive`, and only after the buffered write
/// completed).
///
/// The scope is a first request whose body the service reads before answering, as the proxy does
/// before it forwards a request.
///
/// The preconditions make the silence meaningful: both requests are already in hyper's
/// hands, and the whole first response is queued with only its write outstanding. The end of
/// the test is the control: once the write completes, the second handler runs.
#[tokio::test]
async fn pipelined_request_waits_until_the_first_response_is_flushed() -> TestResult {
    let gate = Gate::new(PIPELINED);
    let targets = Arc::new(Mutex::new(Vec::new()));
    let first_body_dropped = Arc::new(AtomicBool::new(false));
    let second_entered = Arc::new(Notify::new());

    let seen = Arc::clone(&targets);
    let body_dropped = Arc::clone(&first_body_dropped);
    let entered = Arc::clone(&second_entered);
    let service = service_fn(move |request: Request<Incoming>| {
        let target = request.uri().to_string();
        let first = target == "/first";
        seen.lock()
            .expect("the recorder is never poisoned: nothing panics while holding it")
            .push(target);
        if !first {
            entered.notify_one();
        }
        // Only the first response's drop is observed.
        let dropped = if first {
            Arc::clone(&body_dropped)
        } else {
            Arc::default()
        };
        async move {
            request.into_body().collect().await?;
            let reply = Bytes::from_static(if first { b"one" } else { b"two" });
            Ok::<_, hyper::Error>(Response::new(CountingBody {
                left: reply.len() as u64,
                chunks: vec![reply],
                polls: Arc::default(),
                end_seen: Arc::default(),
                dropped,
            }))
        }
    });
    let mut conn = pin!(
        server_http1::Builder::new()
            .half_close(false)
            .keep_alive(true)
            .serve_connection(TokioIo::new(gate.clone()), service)
    );

    // Manual polls: each returns once hyper can go no further, so nothing has to be timed.
    // Repeating them shows that further polls do not let the second request through.
    let mut cx = Context::from_waker(Waker::noop());
    for _ in 0..4 {
        assert!(conn.as_mut().poll(&mut cx).is_pending());
    }
    let (read, blocked_writes, written) = {
        let state = gate.state();
        (state.read, state.blocked_writes, state.written.len())
    };
    assert_eq!(
        read,
        PIPELINED.len(),
        "precondition: the second request must already be buffered by hyper"
    );
    assert!(
        blocked_writes > 0,
        "precondition: hyper must be trying to write the first response"
    );
    assert_eq!(written, 0, "precondition: nothing has left yet");
    assert!(
        first_body_dropped.load(Ordering::SeqCst),
        "precondition: the first response must be queued in full"
    );
    assert_eq!(
        recorded(&targets),
        ["/first"],
        "the second request entered its handler while the first response was unflushed"
    );

    gate.open();
    timeout(WAIT, async {
        tokio::select! {
            res = conn.as_mut() => Err(format!("connection ended early: {res:?}")),
            () = second_entered.notified() => Ok(()),
        }
    })
    .await??;
    assert_eq!(recorded(&targets), ["/first", "/second"]);
    let written = gate.state().written.clone();
    assert!(written.starts_with(b"HTTP/1.1 200"));
    assert_eq!(
        count_occurrences(&written, b"one"),
        1,
        "the first response body must be written exactly once"
    );
    Ok(())
}

/// A `HEAD` with an empty chunked body, then a second request. Only the head of the first
/// request is readable at first; the body arrives after the reply is queued.
const PIPELINED_HEAD: &[u8] =
    b"HEAD /first HTTP/1.1\r\nhost: t\r\ntransfer-encoding: chunked\r\n\r\n\
0\r\n\r\nGET /second HTTP/1.1\r\nhost: t\r\n\r\n";

/// Serves `gate` with a service that answers `/first` without reading its body and records,
/// for any other request, how many bytes the gate had accepted from hyper when its handler was
/// first polled.
fn serve_head_probe(
    gate: &Gate,
    targets: &Arc<Mutex<Vec<String>>>,
    polled_at: &Arc<Mutex<Option<usize>>>,
) -> BoxedConn {
    let seen = Arc::clone(targets);
    let polled_at = Arc::clone(polled_at);
    let observed = gate.clone();
    let service = service_fn(move |request: Request<Incoming>| {
        let target = request.uri().to_string();
        let first = target == "/first";
        seen.lock()
            .expect("the recorder is never poisoned: nothing panics while holding it")
            .push(target);
        let polled_at = Arc::clone(&polled_at);
        let observed = observed.clone();
        async move {
            if first {
                // Answered unread, as the proxy's early replies are: the body receiver drops when
                // hyper polls this future, with the reply.
                drop(request);
                return Ok::<_, Infallible>(Response::new(Full::new(Bytes::from_static(b"one"))));
            }
            let written = observed.state().written.len();
            *polled_at
                .lock()
                .expect("the probe is never poisoned: nothing panics while holding it") =
                Some(written);
            Ok(Response::new(Full::new(Bytes::from_static(b"two"))))
        }
    });
    Box::pin(
        server_http1::Builder::new()
            .half_close(false)
            .keep_alive(true)
            .serve_connection(TokioIo::new(gate.clone()), service),
    )
}

/// The exception to the test above: a service answers a `HEAD` without reading its chunked body,
/// and the body ends in hyper's one drain poll after the reply is queued. The second request's
/// handler is then polled while the reply head is still unwritten. Source: hyper
/// `proto/h1/dispatch.rs` (`poll_read` drains the body of a dropped receiver once,
/// `Conn::poll_drain_or_close_read`) and `proto/h1/conn.rs` (the end of the body calls
/// `State::try_keep_alive`, which goes idle with the write unflushed; `can_write_head` checks only
/// the body queue, and a reply to `HEAD` leaves only its head, in the headers buffer).
///
/// Precondition: hyper's queued write strategy, which it picks for a vectored transport such as
/// [`Gate`] (`proto/h1/io.rs`). There a reply with a body queues it, so the second handler waits
/// for the flush: with `GET` in place of `HEAD` this test fails. The end of the test is the
/// control: once the gate opens, both heads are written in order.
#[tokio::test]
async fn head_reply_can_be_unwritten_when_the_next_pipelined_handler_is_polled() -> TestResult {
    let first_head = PIPELINED_HEAD
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .ok_or("the first request has a head")?
        + 4;
    let gate = Gate::staged(PIPELINED_HEAD, first_head);
    let targets = Arc::new(Mutex::new(Vec::new()));
    let second_polled_at = Arc::new(Mutex::new(None));
    let mut conn = serve_head_probe(&gate, &targets, &second_polled_at);

    // Exactly one poll before the body arrives: a second one would drain the body while it is
    // still missing, and hyper would close the read side instead.
    let mut cx = Context::from_waker(Waker::noop());
    assert!(conn.as_mut().poll(&mut cx).is_pending());
    let (read, blocked_writes, written) = {
        let state = gate.state();
        (state.read, state.blocked_writes, state.written.len())
    };
    assert_eq!(
        read, first_head,
        "precondition: only the first head has been read"
    );
    assert!(
        blocked_writes > 0,
        "precondition: hyper must be trying to write the reply"
    );
    assert_eq!(written, 0, "precondition: nothing has left yet");
    assert_eq!(recorded(&targets), ["/first"]);

    gate.deliver_rest();
    for _ in 0..4 {
        assert!(conn.as_mut().poll(&mut cx).is_pending());
    }
    let (read, written) = {
        let state = gate.state();
        (state.read, state.written.len())
    };
    assert_eq!(
        read,
        PIPELINED_HEAD.len(),
        "precondition: the body and the second request must be read"
    );
    assert_eq!(
        written, 0,
        "precondition: the reply head is still unwritten"
    );
    assert_eq!(recorded(&targets), ["/first", "/second"]);
    assert_eq!(
        *second_polled_at
            .lock()
            .expect("the probe is never poisoned: nothing panics while holding it"),
        Some(0),
        "the second handler was not polled before the reply head was written"
    );

    gate.open();
    timeout(
        WAIT,
        poll_fn(|cx| {
            if let Poll::Ready(res) = conn.as_mut().poll(cx) {
                return Poll::Ready(Err(format!("connection ended early: {res:?}")));
            }
            if count_occurrences(&gate.state().written, b"two") == 1 {
                Poll::Ready(Ok(()))
            } else {
                // The gate wakes nobody when it opens: poll again until the bytes are out.
                cx.waker().wake_by_ref();
                Poll::Pending
            }
        }),
    )
    .await??;
    let written = gate.state().written.clone();
    assert!(written.starts_with(b"HTTP/1.1 200"));
    assert_eq!(count_occurrences(&written, b"HTTP/1.1 200"), 2);
    assert_eq!(
        count_occurrences(&written, b"one"),
        0,
        "a reply to HEAD carries no body"
    );
    assert!(
        written.ends_with(b"two"),
        "the second response must follow the first"
    );
    Ok(())
}
