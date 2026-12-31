//! Socket tuning and I/O wrappers for client and upstream TCP transports.
//!
//! Both sides get `TCP_NODELAY` and keepalive; the client side also gets a fixed send buffer
//! (and `TCP_USER_TIMEOUT` on Linux), the upstream side a receive buffer set before `connect`.
//! [`StallTimeoutIo`] wraps the client transport: it evicts a client that accepts less than
//! 32 KiB per `client_write_stall` while writes are blocked, and sets the connection's
//! [`StallMark`] so the request is recorded `slow_reader`. When the connection closes while its
//! [`UnreadMark`] says that a request body was left unread, it also waits a bounded time for the
//! client to close, so that the kernel does not send a reset in place of the answer.
//!
//! [`UpstreamIo`] resets the upstream socket at drop with a zero linger unless its
//! [`CleanMark`] is set, so an engine never keeps generating for a client that is gone. It also
//! defers peer-closed write and shutdown errors so hyper can drain its write queue and read any
//! buffered early response.

use std::io::{self, ErrorKind, IoSlice};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;

use socket2::{SockRef, TcpKeepalive};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpSocket, TcpStream};

mod stall;

#[doc(inline)]
pub use stall::{StallMark, StallTimeoutIo, UnreadMark};

/// Idle time before the first keepalive probe.
const KEEPALIVE_IDLE: Duration = Duration::from_secs(15);

/// Gap between keepalive probes.
///
/// A vanished peer is detected in `15 + 3 * 5` s on platforms without `TCP_USER_TIMEOUT` and on
/// the upstream side; on Linux downstream, `TCP_USER_TIMEOUT` overrides `KEEPALIVE_PROBES` once
/// probing starts, closing at `~max(20 s, client_write_stall)`.
const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(5);

/// Unanswered probes before the kernel drops the connection.
const KEEPALIVE_PROBES: u32 = 3;

/// Fixed downstream send buffer: stops autotuning from growing it for stalled streams.
const DOWNSTREAM_SNDBUF: usize = 32 * 1024;

/// Upstream receive buffer, set before `connect` so the window scale of the handshake reflects it.
const UPSTREAM_RCVBUF: usize = 128 * 1024;

/// Builds the shared TCP keepalive settings (15 s idle, 5 s interval, 3 probes).
fn keepalive() -> TcpKeepalive {
    TcpKeepalive::new()
        .with_time(KEEPALIVE_IDLE)
        .with_interval(KEEPALIVE_INTERVAL)
        .with_retries(KEEPALIVE_PROBES)
}

/// Tunes an accepted client socket for low-latency streaming and stall detection.
///
/// Enables `TCP_NODELAY` and TCP keepalive (15 s idle, 5 s interval, 3 probes), pins the send
/// buffer to 32 KiB so kernel autotuning cannot buffer large stalled streams, and on Linux sets
/// `TCP_USER_TIMEOUT` to `client_write_stall`.
///
/// # Errors
///
/// Returns the OS error of the first option that cannot be set; the caller closes the connection.
pub fn tune_downstream(stream: &TcpStream, client_write_stall: Duration) -> io::Result<()> {
    stream.set_nodelay(true)?;
    let sock = SockRef::from(stream);
    sock.set_tcp_keepalive(&keepalive())?;
    sock.set_send_buffer_size(DOWNSTREAM_SNDBUF)?;
    // The kernel gives up on unacknowledged data after this long, which backs the stall clock
    // of the write wrapper when the client has vanished.
    #[cfg(target_os = "linux")]
    sock.set_tcp_user_timeout(Some(client_write_stall))?;
    #[cfg(not(target_os = "linux"))]
    let _ = client_write_stall;
    Ok(())
}

/// Tunes an upstream socket before `connect`.
///
/// Enables `TCP_NODELAY`, TCP keepalive (15 s idle, 5 s interval, 3 probes), and a 128 KiB
/// receive buffer. Must run before `connect` so the TCP handshake advertises the window scale.
///
/// # Errors
///
/// Returns the OS error of the first option that cannot be set.
pub fn tune_upstream(socket: &TcpSocket) -> io::Result<()> {
    socket.set_nodelay(true)?;
    let sock = SockRef::from(socket);
    sock.set_tcp_keepalive(&keepalive())?;
    sock.set_recv_buffer_size(UPSTREAM_RCVBUF)?;
    Ok(())
}

/// Shared flag: the upstream exchange completed, so the close may be a `FIN`.
#[derive(Clone, Debug)]
pub struct CleanMark(Arc<AtomicBool>);

impl CleanMark {
    /// Creates a mark that is not yet set.
    #[must_use]
    pub fn new() -> Self {
        Self(Arc::new(AtomicBool::new(false)))
    }

    /// Records that the upstream finished its response cleanly.
    pub fn mark(&self) {
        // The flag guards no other data, so no ordering is needed.
        self.0.store(true, Ordering::Relaxed);
    }

    /// Whether [`CleanMark::mark`] has been called on this mark or a clone of it.
    #[must_use]
    pub fn is_set(&self) -> bool {
        self.0.load(Ordering::Relaxed)
    }
}

impl Default for CleanMark {
    fn default() -> Self {
        Self::new()
    }
}

/// Upstream socket that resets unclean closes and defers peer-closed write errors.
///
/// Sets a zero linger on drop unless its [`CleanMark`] is set. After a peer-closed write or
/// shutdown error, subsequent writes succeed as discarded so hyper drains its write queue and lets
/// the read side deliver any buffered early response.
#[derive(Debug)]
pub struct UpstreamIo {
    stream: TcpStream,
    clean: CleanMark,
    /// Latched after a peer-closed write or shutdown error so hyper drains its write queue and
    /// lets the read side deliver any buffered early response.
    write_failed: bool,
}

impl UpstreamIo {
    /// Wraps a connected upstream stream; `clean` decides how the drop closes it.
    #[must_use]
    pub fn new(stream: TcpStream, clean: CleanMark) -> Self {
        Self {
            stream,
            clean,
            write_failed: false,
        }
    }
}

impl Drop for UpstreamIo {
    fn drop(&mut self) {
        // Abort is the default: only a proven complete exchange closes with a FIN.
        // `setsockopt` on an open fd never blocks, so it is allowed in `Drop`. A failure leaves
        // the ordinary close, which is the safe side, so it is ignored.
        if !self.clean.is_set() {
            let _ = self.stream.set_zero_linger();
        }
    }
}

fn is_closed_write(kind: ErrorKind) -> bool {
    matches!(
        kind,
        ErrorKind::BrokenPipe | ErrorKind::ConnectionReset | ErrorKind::ConnectionAborted
    )
}

fn is_closed_shutdown(kind: ErrorKind) -> bool {
    is_closed_write(kind) || kind == ErrorKind::NotConnected
}

fn total_len(bufs: &[IoSlice<'_>]) -> usize {
    let mut total = 0_usize;
    for slice in bufs {
        total = total.saturating_add(slice.len());
    }
    total
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Written {
    Bytes(usize),
    Discarded,
}

/// Runs `write`, retrying `Interrupted` and deferring peer-closed errors.
///
/// Once `write_failed` latches, returns [`Written::Discarded`] without touching the inner stream.
/// The caller maps that to the length it was given, so a normal write never computes it.
fn write_deferred(
    write_failed: &mut bool,
    cx: &mut Context<'_>,
    mut write: impl FnMut(&mut Context<'_>) -> Poll<io::Result<usize>>,
) -> Poll<io::Result<Written>> {
    if *write_failed {
        return Poll::Ready(Ok(Written::Discarded));
    }
    loop {
        match write(cx) {
            Poll::Ready(Err(err)) if err.kind() == ErrorKind::Interrupted => {}
            Poll::Ready(Err(err)) if is_closed_write(err.kind()) => {
                *write_failed = true;
                // hyper's `poll_read_from_io` already set `read_blocked` earlier in this poll,
                // suppressing `Conn::maybe_notify`; wake once so the driver re-polls the read side
                // to deliver any buffered early response or surface read EOF/reset.
                cx.waker().wake_by_ref();
                return Poll::Ready(Ok(Written::Discarded));
            }
            Poll::Ready(Ok(written)) => return Poll::Ready(Ok(Written::Bytes(written))),
            Poll::Ready(Err(err)) => return Poll::Ready(Err(err)),
            Poll::Pending => return Poll::Pending,
        }
    }
}

fn shutdown_deferred(
    write_failed: &mut bool,
    cx: &mut Context<'_>,
    shutdown: impl FnOnce(&mut Context<'_>) -> Poll<io::Result<()>>,
) -> Poll<io::Result<()>> {
    if *write_failed {
        return Poll::Ready(Ok(()));
    }
    match shutdown(cx) {
        Poll::Ready(Err(err)) if is_closed_shutdown(err.kind()) => {
            *write_failed = true;
            // No self-wake on shutdown: hyper calls `poll_shutdown` after it has already finished
            // reading an early response, not while blocked on the read side.
            Poll::Ready(Ok(()))
        }
        other => other,
    }
}

impl AsyncRead for UpstreamIo {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().stream).poll_read(cx, buf)
    }
}

impl AsyncWrite for UpstreamIo {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        write_deferred(&mut this.write_failed, cx, |cx| {
            Pin::new(&mut this.stream).poll_write(cx, buf)
        })
        .map_ok(|written| match written {
            Written::Bytes(n) => n,
            Written::Discarded => buf.len(),
        })
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        write_deferred(&mut this.write_failed, cx, |cx| {
            Pin::new(&mut this.stream).poll_write_vectored(cx, bufs)
        })
        .map_ok(|written| match written {
            Written::Bytes(n) => n,
            Written::Discarded => total_len(bufs),
        })
    }

    fn is_write_vectored(&self) -> bool {
        self.stream.is_write_vectored()
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if this.write_failed {
            return Poll::Ready(Ok(()));
        }
        Pin::new(&mut this.stream).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        shutdown_deferred(&mut this.write_failed, cx, |cx| {
            Pin::new(&mut this.stream).poll_shutdown(cx)
        })
    }
}

#[cfg(test)]
mod tests;
