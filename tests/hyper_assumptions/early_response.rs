//! An early response behind a failing client write, over an in-memory transport.

use std::io::{self, IoSlice};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::task::{Context, Poll};

use hyper::Request;
use hyper::client::conn::http1 as client_http1;
use hyper_util::rt::TokioIo;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::time::timeout;

use crate::support::{BigBody, Driver, Res, TestResult, WAIT, chain, collect_body};

// ---------------------------------------------------------------------------------------
// Deferring peer-closed write errors lets hyper read a buffered early response
// ---------------------------------------------------------------------------------------

const EARLY_413: &[u8] =
    b"HTTP/1.1 413 Payload Too Large\r\ncontent-length: 5\r\nconnection: close\r\n\r\nsorry";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum EarlyWritePhase {
    /// Accept 1 byte so hyper leaves `Writing::Init` (`can_read_head()` becomes true).
    Partial,
    /// Return `Pending` once on the second write in poll 1 and wake the task for poll 2.
    PauseOnce,
    /// Stay `Pending` for the rest of poll 1 until poll 2 runs `poll_read`.
    AwaitRead,
    /// Poll 2's `poll_read` returned `Pending` (`read_blocked = true`); next write hits
    /// `BrokenPipe` and exposes `EARLY_413` on read.
    FailWrite,
    /// Deferral active: peer-closed write errors are accepted and discarded.
    Deferred,
}

#[derive(Default)]
struct EarlyProbe {
    read_pending_before_error: AtomicBool,
    broken_pipe_hit: AtomicBool,
    defer_wakes: AtomicUsize,
}

/// Minimal test-only transport guarding what write-error deferral needs from hyper.
struct EarlyResponseIo {
    defer: bool,
    phase: EarlyWritePhase,
    response_ready: bool,
    response_pos: usize,
    probe: Arc<EarlyProbe>,
}

impl EarlyResponseIo {
    fn new(defer: bool, probe: Arc<EarlyProbe>) -> Self {
        Self {
            defer,
            phase: EarlyWritePhase::Partial,
            response_ready: false,
            response_pos: 0,
            probe,
        }
    }

    fn handle_write(&mut self, cx: &mut Context<'_>, len: usize) -> Poll<io::Result<usize>> {
        match self.phase {
            EarlyWritePhase::Partial => {
                self.phase = EarlyWritePhase::PauseOnce;
                Poll::Ready(Ok(len.min(1)))
            }
            EarlyWritePhase::PauseOnce => {
                self.phase = EarlyWritePhase::AwaitRead;
                cx.waker().wake_by_ref();
                Poll::Pending
            }
            EarlyWritePhase::AwaitRead => Poll::Pending,
            EarlyWritePhase::FailWrite => {
                self.response_ready = true;
                self.probe.broken_pipe_hit.store(true, Ordering::SeqCst);
                if self.defer {
                    self.phase = EarlyWritePhase::Deferred;
                    self.probe.defer_wakes.fetch_add(1, Ordering::SeqCst);
                    cx.waker().wake_by_ref();
                    Poll::Ready(Ok(len))
                } else {
                    Poll::Ready(Err(io::Error::from(io::ErrorKind::BrokenPipe)))
                }
            }
            EarlyWritePhase::Deferred => Poll::Ready(Ok(len)),
        }
    }
}

impl AsyncRead for EarlyResponseIo {
    fn poll_read(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if !this.response_ready {
            if this.phase == EarlyWritePhase::AwaitRead {
                this.phase = EarlyWritePhase::FailWrite;
                this.probe
                    .read_pending_before_error
                    .store(true, Ordering::SeqCst);
            }
            return Poll::Pending;
        }
        let rest = &EARLY_413[this.response_pos..];
        let take = rest.len().min(buf.remaining());
        buf.put_slice(&rest[..take]);
        this.response_pos += take;
        Poll::Ready(Ok(()))
    }
}

impl AsyncWrite for EarlyResponseIo {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.get_mut().handle_write(cx, buf.len())
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let total = bufs
            .iter()
            .fold(0_usize, |acc, slice| acc.saturating_add(slice.len()));
        self.get_mut().handle_write(cx, total)
    }

    fn is_write_vectored(&self) -> bool {
        true
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        if self.phase == EarlyWritePhase::Deferred {
            Poll::Ready(Ok(()))
        } else {
            Poll::Ready(Err(io::Error::from(io::ErrorKind::NotConnected)))
        }
    }
}

fn has_broken_pipe(err: &(dyn std::error::Error + 'static)) -> bool {
    let mut source = Some(err);
    while let Some(current) = source {
        if current
            .downcast_ref::<io::Error>()
            .is_some_and(|io_err| io_err.kind() == io::ErrorKind::BrokenPipe)
        {
            return true;
        }
        source = current.source();
    }
    false
}

async fn handshake_early_io(
    defer: bool,
) -> Res<(client_http1::SendRequest<BigBody>, Driver, Arc<EarlyProbe>)> {
    let probe = Arc::new(EarlyProbe::default());
    let io = EarlyResponseIo::new(defer, Arc::clone(&probe));
    let (sender, conn) = client_http1::Builder::new()
        .max_buf_size(8192)
        .writev(true)
        .handshake::<_, BigBody>(TokioIo::new(io))
        .await?;
    Ok((sender, Driver::new(conn), probe))
}

fn large_post() -> Res<Request<BigBody>> {
    Ok(Request::post("/")
        .header("host", "t")
        .header("connection", "close")
        .body(BigBody::new(512 * 1024))?)
}

/// Deferring peer-closed write errors with a single self-wake and deferred `poll_shutdown` lets
/// hyper finish draining its write queue and deliver a buffered early response even after
/// `poll_read` set `read_blocked = true`.
///
/// Negative control: with deferral disabled, `BrokenPipe` fails `send_request` without polling
/// read again, losing the buffered `413`.
#[tokio::test]
async fn deferred_peer_closed_write_error_lets_hyper_read_early_response() -> TestResult {
    // Negative control: deferral off -> `send_request` fails with the `BrokenPipe` write error.
    let (mut sender, mut driver, probe) = handshake_early_io(false).await?;
    let err = timeout(WAIT, driver.run(sender.send_request(large_post()?)))
        .await?
        .expect_err("without deferral, BrokenPipe must fail send_request");
    assert!(
        probe.read_pending_before_error.load(Ordering::SeqCst),
        "poll_read must return Pending after exiting Writing::Init before BrokenPipe"
    );
    assert!(probe.broken_pipe_hit.load(Ordering::SeqCst));
    assert_eq!(probe.defer_wakes.load(Ordering::SeqCst), 0);
    assert!(
        has_broken_pipe(&err),
        "expected BrokenPipe write error, got: {}",
        chain(&err)
    );

    // Deferred run: single `wake_by_ref()` on the write-error transition lets hyper re-poll read
    // after `read_blocked = true` and deliver the complete `413` response cleanly.
    let (mut sender, mut driver, probe) = handshake_early_io(true).await?;
    let response = timeout(WAIT, driver.run(sender.send_request(large_post()?))).await??;
    assert_eq!(response.status().as_u16(), 413);
    let mut body = response.into_body();
    let (data, body_error) = timeout(WAIT, collect_body(&mut driver, &mut body)).await?;
    assert_eq!(data, b"sorry");
    assert_eq!(body_error, None);
    timeout(WAIT, driver.wait_finished()).await?;
    assert!(
        matches!(driver.outcome, Some(Ok(()))),
        "driver must finish cleanly with deferred shutdown: {:?}",
        driver.outcome
    );
    assert!(
        probe.read_pending_before_error.load(Ordering::SeqCst),
        "poll_read must return Pending after exiting Writing::Init before BrokenPipe"
    );
    assert!(probe.broken_pipe_hit.load(Ordering::SeqCst));
    assert_eq!(
        probe.defer_wakes.load(Ordering::SeqCst),
        1,
        "deferral must self-wake once on the write-error transition"
    );
    Ok(())
}
