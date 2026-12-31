//! Client transport wrapper that evicts slow readers and lingers on close, and its two flags.
//!
//! Closing a socket with received bytes unread makes the kernel send a reset, which can fail the
//! writes of a client still sending its body, or drop an answer still being retransmitted. After
//! an answer given before the body was read, the shutdown therefore sends the `FIN`, then
//! discards what still arrives until the client closes or a bound is reached (RFC 9112 §9.6).

use std::io::{self, IoSlice};
use std::mem::MaybeUninit;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll, ready};
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::time::{Instant, Sleep, sleep_until};

/// Bytes the socket must accept within `client_write_stall` while writes are blocked.
///
/// A completed flush cannot be the only sign of progress: hyper refills its write buffer before it
/// flushes, so with a slow but live client a flush may never complete.
///
/// Raising this threshold evicts healthy slow links sooner; lowering it lets trickling readers
/// keep their buffers longer.
const PROGRESS: usize = 32 * 1024;

/// Longest that a client can prolong a lingering close, however it sends.
///
/// Raising it helps clients that upload a large refused body over a slow link; it also lets each
/// of them hold its connection, and a drain, for that much longer.
const LINGER_TOTAL: Duration = Duration::from_secs(5);

/// How long a lingering close waits for the next byte.
///
/// It frees the connection of a client that keeps it open and sends nothing, such as a pool that
/// has not noticed the `FIN`. Everything received has been read by then, so closing sends no
/// reset.
const LINGER_IDLE: Duration = Duration::from_secs(1);

/// Bytes after which a lingering close stops discarding.
///
/// It bounds the CPU spent on a client that sends without end on a fast link, and is several
/// times the default `max_body_bytes`, so that a body refused for its size can still end.
const LINGER_BYTES: usize = 64 * 1024 * 1024;

/// Most reads in one poll of a lingering close.
///
/// With 16 KiB each they take tens of microseconds. Without the limit, a client that always has
/// data ready would keep the worker thread from its other tasks: tokio's cooperative budget
/// allows 128 reads, and only on tokio's own transports.
const LINGER_READS: usize = 8;

/// Size of the stack buffer that discarded bytes are read into.
const DISCARD: usize = 16 * 1024;

/// Shared flag recording that a connection was evicted as a slow reader.
#[derive(Clone, Debug, Default)]
pub struct StallMark(Arc<AtomicBool>);

impl StallMark {
    /// Creates a mark that is not yet set.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Records that the connection was evicted as a slow reader.
    pub fn mark(&self) {
        // The flag guards no other data, and it is set and read in the connection task (the
        // wrapper is polled by hyper's connection future, which also drops the request), so no
        // ordering is needed.
        self.0.store(true, Ordering::Relaxed);
    }

    /// Whether [`StallMark::mark`] has been called on this mark or a clone of it.
    #[must_use]
    pub fn is_set(&self) -> bool {
        self.0.load(Ordering::Relaxed)
    }
}

/// Shared flag telling whether the last request of a connection left body bytes unread.
#[derive(Clone, Debug, Default)]
pub struct UnreadMark(Arc<AtomicBool>);

impl UnreadMark {
    /// Creates a mark that is not set.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Records whether the request body still has bytes to read.
    pub fn set(&self, unread: bool) {
        // The flag guards no other data, and it is set and read in the connection task, which
        // also runs the request handler, so no ordering is needed.
        self.0.store(unread, Ordering::Relaxed);
    }

    /// The value last given to [`UnreadMark::set`] on this mark or a clone of it.
    #[must_use]
    pub fn is_set(&self) -> bool {
        self.0.load(Ordering::Relaxed)
    }
}

/// Client transport wrapper that evicts slow readers and can linger on close.
///
/// A client is evicted when it accepts < 32 KiB per `client_write_stall` while writes are
/// blocked.
///
/// An eviction sets the [`StallMark`]: when the clock expires, a write or flush returns
/// `io::ErrorKind::TimedOut`; a `TimedOut` of the inner transport while the clock is armed is
/// passed on unchanged. Other inner errors, and a `TimedOut` while the clock is idle, leave
/// the mark unset.
///
/// With [`StallTimeoutIo::lingering`], a shutdown while the [`UnreadMark`] is set also waits for
/// the client to close, discarding what it sends, for at most 5 s, 1 s without a byte, or 64 MiB.
#[derive(Debug)]
pub struct StallTimeoutIo<I> {
    inner: I,
    stall: Duration,
    mark: StallMark,
    /// Created at the first arming and reused for the life of the connection; its deadline is
    /// never later than the armed clock's `since + stall`.
    sleep: Option<Pin<Box<Sleep>>>,
    clock: Clock,
    unread: Option<UnreadMark>,
    /// Set once the write half is shut down with the request body unread.
    linger: Option<Linger>,
}

impl<I> StallTimeoutIo<I> {
    /// Wraps the client transport `inner`; an eviction after `stall` sets `mark`.
    ///
    /// # Panics
    ///
    /// A later poll panics if `stall` is too large for the deadline to be represented; the
    /// configuration caps it at 24 h.
    #[must_use]
    pub fn new(inner: I, stall: Duration, mark: StallMark) -> Self {
        Self {
            inner,
            stall,
            mark,
            sleep: None,
            clock: Clock::Idle,
            unread: None,
            linger: None,
        }
    }

    /// Makes the shutdown linger if `unread` is set once the write half is shut down.
    ///
    /// Without this call the wrapper never lingers.
    #[must_use]
    pub fn lingering(mut self, unread: UnreadMark) -> Self {
        self.unread = Some(unread);
        self
    }

    fn finish_write(
        &mut self,
        poll: Poll<io::Result<usize>>,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<usize>> {
        match poll {
            Poll::Ready(Ok(n)) => {
                self.count(n);
                Poll::Ready(Ok(n))
            }
            Poll::Ready(Err(err)) => {
                self.check(&err);
                Poll::Ready(Err(err))
            }
            Poll::Pending => self.poll_stall(cx).map(Err),
        }
    }

    /// Adds bytes the socket accepted while writes are blocked; at [`PROGRESS`] the clock
    /// restarts from zero. Bytes accepted while idle are not counted.
    fn count(&mut self, n: usize) {
        if let Clock::Armed { since, accepted } = &mut self.clock {
            *accepted = accepted.saturating_add(n);
            if *accepted >= PROGRESS {
                *since = Instant::now();
                *accepted = 0;
            }
        }
    }

    /// Marks an inner `TimedOut` received while the clock is armed: the kernel's write timeout
    /// fired before the wrapper's, and it is the same eviction.
    fn check(&self, err: &io::Error) {
        if err.kind() == io::ErrorKind::TimedOut && matches!(self.clock, Clock::Armed { .. }) {
            self.mark.mark();
        }
    }

    /// Arms the clock if it is idle and polls its `Sleep`, called only once the inner transport
    /// returned `Pending`; `Ready` is the eviction, with the mark already set.
    fn poll_stall(&mut self, cx: &mut Context<'_>) -> Poll<io::Error> {
        let since = match self.clock {
            Clock::Armed { since, .. } => since,
            Clock::Idle => {
                let now = Instant::now();
                self.clock = Clock::Armed {
                    since: now,
                    accepted: 0,
                };
                now
            }
        };
        let due = deadline(since, self.stall);
        // A deadline left from an earlier arming is never later than this one, because `since`
        // only moves forward.
        let sleep = self.sleep.get_or_insert_with(|| Box::pin(sleep_until(due)));
        ready!(poll_due(sleep.as_mut(), due, cx));
        self.mark.mark();
        Poll::Ready(io::ErrorKind::TimedOut.into())
    }
}

/// `Ready` once `due` has passed; `sleep` must not be set to a later deadline.
///
/// Progress moves `due` without touching the timer, so a `sleep` that fires before `due` is
/// re-armed here, not at every byte.
fn poll_due(mut sleep: Pin<&mut Sleep>, due: Instant, cx: &mut Context<'_>) -> Poll<()> {
    // `Sleep::reset` does not register the waker, so re-poll after every reset.
    while sleep.as_mut().poll(cx).is_ready() {
        // Because `due` is fixed for this call, requiring `due > sleep.deadline()` guarantees at
        // most one reset even if timer-wheel rounding makes the reset sleep fire immediately.
        if due > Instant::now() && due > sleep.deadline() {
            sleep.as_mut().reset(due);
        } else {
            return Poll::Ready(());
        }
    }
    Poll::Pending
}

fn deadline(since: Instant, stall: Duration) -> Instant {
    since
        .checked_add(stall)
        .expect("the stall deadline overflows Instant: client_write_stall exceeds the 24 h cap")
}

/// State of the write-stall clock.
#[derive(Clone, Copy, Debug)]
enum Clock {
    /// No write or flush is blocked.
    Idle,
    /// `since` is a `tokio::time::Instant`, so that paused time drives it.
    Armed { since: Instant, accepted: usize },
}

/// A close in progress: the write half is shut down and what the client still sends is discarded.
#[derive(Debug)]
struct Linger {
    /// When it ends even if the client keeps sending.
    until: Instant,
    last_byte: Instant,
    /// Bytes still to discard before it ends.
    left: usize,
    /// Its deadline is never later than the nearer of the two time bounds.
    sleep: Pin<Box<Sleep>>,
}

impl Linger {
    fn start() -> Self {
        let now = Instant::now();
        Self {
            until: now + LINGER_TOTAL,
            last_byte: now,
            left: LINGER_BYTES,
            sleep: Box::pin(sleep_until(now + LINGER_IDLE)),
        }
    }

    /// Discards from `inner`; `Ready` at the client's end of file, a read error or a bound.
    ///
    /// An error is not reported: the answer is already sent, and the connection ends either way.
    // Out of line so that the buffer takes stack only while a connection lingers, not in every
    // poll of the connection future this could be inlined into.
    #[inline(never)]
    fn poll_discard<I: AsyncRead + Unpin>(
        &mut self,
        inner: &mut I,
        cx: &mut Context<'_>,
    ) -> Poll<()> {
        let mut storage = [MaybeUninit::<u8>::uninit(); DISCARD];
        for _ in 0..LINGER_READS {
            let mut buf = ReadBuf::uninit(&mut storage);
            match Pin::new(&mut *inner).poll_read(cx, &mut buf) {
                Poll::Ready(Ok(())) if !buf.filled().is_empty() => {
                    let now = Instant::now();
                    self.last_byte = now;
                    self.left = self.left.saturating_sub(buf.filled().len());
                    // Checked here too: while data is always ready, the timer is never polled.
                    if self.left == 0 || now >= self.until {
                        return Poll::Ready(());
                    }
                }
                Poll::Ready(_) => return Poll::Ready(()),
                Poll::Pending => {
                    let due = self.until.min(self.last_byte + LINGER_IDLE);
                    return poll_due(self.sleep.as_mut(), due, cx);
                }
            }
        }
        // The last read was ready, so it registered no waker.
        cx.waker().wake_by_ref();
        Poll::Pending
    }
}

impl<I: AsyncRead + Unpin> AsyncRead for StallTimeoutIo<I> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        let poll = Pin::new(&mut this.inner).poll_read(cx, buf);
        if let Poll::Ready(Err(err)) = &poll {
            this.check(err);
        }
        poll
    }
}

// The inner transport is always polled before the timer: at expiry the socket gets one
// more chance to accept before the client is evicted.
impl<I: AsyncRead + AsyncWrite + Unpin> AsyncWrite for StallTimeoutIo<I> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        let poll = Pin::new(&mut this.inner).poll_write(cx, buf);
        this.finish_write(poll, cx)
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        let poll = Pin::new(&mut this.inner).poll_write_vectored(cx, bufs);
        this.finish_write(poll, cx)
    }

    // Without forwarding this, hyper flattens every chunk into its own buffer.
    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        match Pin::new(&mut this.inner).poll_flush(cx) {
            Poll::Ready(Ok(())) => {
                this.clock = Clock::Idle;
                Poll::Ready(Ok(()))
            }
            Poll::Ready(Err(err)) => {
                this.check(&err);
                Poll::Ready(Err(err))
            }
            Poll::Pending => this.poll_stall(cx).map(Err),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if this.linger.is_none() {
            ready!(Pin::new(&mut this.inner).poll_shutdown(cx))?;
            if !this.unread.as_ref().is_some_and(UnreadMark::is_set) {
                return Poll::Ready(Ok(()));
            }
        }
        // From here on the write half is closed: it must not be shut down a second time.
        this.linger
            .get_or_insert_with(Linger::start)
            .poll_discard(&mut this.inner, cx)
            .map(Ok)
    }
}

#[cfg(test)]
mod tests;
