//! Stubs and helpers that more than one topic module uses.

use std::convert::Infallible;
use std::future::poll_fn;
use std::net::SocketAddr;
use std::pin::{Pin, pin};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use http_body_util::BodyExt;
use hyper::body::{Body, Frame, Incoming, SizeHint};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;

pub(crate) type Res<T> = Result<T, Box<dyn std::error::Error>>;
pub(crate) type TestResult = Res<()>;
pub(crate) type BoxedConn = Pin<Box<dyn Future<Output = hyper::Result<()>>>>;

/// Outer bound for every wait: tells "never" from "late", nothing more.
pub(crate) const WAIT: Duration = Duration::from_secs(5);

pub(crate) const GET_A: &[u8] = b"GET /a HTTP/1.1\r\nhost: t\r\n\r\n";

// ---------------------------------------------------------------------------------------
// Shared helpers
// ---------------------------------------------------------------------------------------

pub(crate) async fn bind() -> Res<(TcpListener, SocketAddr)> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    Ok((listener, addr))
}

/// Connected pair: the client side and the accepted server side.
pub(crate) async fn pair() -> Res<(TcpStream, TcpStream)> {
    let (listener, addr) = bind().await?;
    let client = TcpStream::connect(addr).await?;
    let (server, _) = listener.accept().await?;
    Ok((client, server))
}

/// Extracts the message of a caught panic payload.
pub(crate) fn panic_message(payload: &(dyn std::any::Any + Send)) -> String {
    if let Some(text) = payload.downcast_ref::<&str>() {
        (*text).to_owned()
    } else if let Some(text) = payload.downcast_ref::<String>() {
        text.clone()
    } else {
        "<non-string panic payload>".to_owned()
    }
}

/// Drives a hyper client connection from the caller's task and keeps it, finished or not.
///
/// This is the shape the proxy uses: once the connection completes it is fused, never polled again,
/// and kept alive so that the transport it owns is not dropped.
pub(crate) struct Driver {
    conn: BoxedConn,
    pub(crate) outcome: Option<hyper::Result<()>>,
}

impl Driver {
    pub(crate) fn new(conn: impl Future<Output = hyper::Result<()>> + 'static) -> Self {
        Self {
            conn: Box::pin(conn),
            outcome: None,
        }
    }

    pub(crate) fn is_finished(&self) -> bool {
        self.outcome.is_some()
    }

    /// Polls the connection unless it has completed, and keeps what it returned.
    fn poll_conn(&mut self, cx: &mut Context<'_>) {
        if self.outcome.is_none()
            && let Poll::Ready(result) = self.conn.as_mut().poll(cx)
        {
            self.outcome = Some(result);
        }
    }

    /// Polls the connection first, then `fut`, until `fut` resolves.
    ///
    /// # Panics
    /// `fut` does not resolve within [`WAIT`]: a broken assumption must fail the test, not hang
    /// it. Wrap the call in its own `timeout` to get an error instead of a panic.
    pub(crate) async fn run<F: Future>(&mut self, fut: F) -> F::Output {
        let mut fut = pin!(fut);
        timeout(
            WAIT,
            poll_fn(|cx: &mut Context<'_>| {
                self.poll_conn(cx);
                fut.as_mut().poll(cx)
            }),
        )
        .await
        .expect("the driven future did not resolve within WAIT")
    }

    /// Keeps polling the connection until it completes.
    pub(crate) async fn wait_finished(&mut self) {
        poll_fn(|cx: &mut Context<'_>| {
            self.poll_conn(cx);
            if self.is_finished() {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        })
        .await;
    }
}

/// An error and its sources, outermost first, joined with `: `.
pub(crate) fn chain(err: &(dyn std::error::Error + 'static)) -> String {
    let mut text = err.to_string();
    let mut source = err.source();
    while let Some(inner) = source {
        text.push_str(": ");
        text.push_str(&inner.to_string());
        source = inner.source();
    }
    text
}

/// Reads frames until the end or an error, returning the data and whether an error ended it.
pub(crate) async fn collect_body(
    driver: &mut Driver,
    body: &mut Incoming,
) -> (Vec<u8>, Option<String>) {
    let mut data = Vec::new();
    loop {
        match driver.run(body.frame()).await {
            None => return (data, None),
            Some(Ok(frame)) => {
                if let Ok(chunk) = frame.into_data() {
                    data.extend_from_slice(&chunk);
                }
            }
            Some(Err(err)) => return (data, Some(chain(&err))),
        }
    }
}

/// A request body of known length that is large enough to outlast a tiny socket buffer.
pub(crate) struct BigBody {
    remaining: usize,
    chunk: Bytes,
}

impl BigBody {
    pub(crate) fn new(len: usize) -> Self {
        Self {
            remaining: len,
            chunk: Bytes::from(vec![b'x'; 16 * 1024]),
        }
    }
}

impl Body for BigBody {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Infallible>>> {
        if self.remaining == 0 {
            return Poll::Ready(None);
        }
        let take = self.remaining.min(self.chunk.len());
        self.remaining -= take;
        Poll::Ready(Some(Ok(Frame::data(self.chunk.slice(..take)))))
    }

    fn size_hint(&self) -> SizeHint {
        SizeHint::with_exact(self.remaining as u64)
    }
}

/// A response body with a known length that counts its polls and notices its own end.
///
/// `is_end_stream` is left at its default (`false`) on purpose: the point is that the length alone
/// makes hyper stop.
pub(crate) struct CountingBody {
    pub(crate) chunks: Vec<Bytes>,
    pub(crate) polls: Arc<AtomicUsize>,
    pub(crate) end_seen: Arc<AtomicBool>,
    pub(crate) dropped: Arc<AtomicBool>,
    pub(crate) left: u64,
}

impl Drop for CountingBody {
    fn drop(&mut self) {
        self.dropped.store(true, Ordering::SeqCst);
    }
}

impl Body for CountingBody {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Infallible>>> {
        self.polls.fetch_add(1, Ordering::SeqCst);
        if self.chunks.is_empty() {
            self.end_seen.store(true, Ordering::SeqCst);
            return Poll::Ready(None);
        }
        let chunk = self.chunks.remove(0);
        self.left -= chunk.len() as u64;
        Poll::Ready(Some(Ok(Frame::data(chunk))))
    }

    fn size_hint(&self) -> SizeHint {
        SizeHint::with_exact(self.left)
    }
}

pub(crate) fn recorded(targets: &Arc<Mutex<Vec<String>>>) -> Vec<String> {
    targets
        .lock()
        .expect("the recorder is never poisoned: nothing panics while holding it")
        .clone()
}

pub(crate) fn count_occurrences(haystack: &[u8], needle: &[u8]) -> usize {
    haystack
        .windows(needle.len())
        .filter(|window| *window == needle)
        .count()
}
