//! Test transports: wrappers of the client socket that count, throttle or stop what it accepts, so
//! that a test controls the progress `StallTimeoutIo` sees.

use std::io::{self, IoSlice};
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll};
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::sync::Notify;
use tokio::time::{Instant, Sleep, sleep_until};

/// Most slices a test transport passes on in one vectored write; hyper uses at most 64.
const MAX_SLICES: usize = 64;

/// Total length of `bufs`.
fn total_len(bufs: &[IoSlice<'_>]) -> usize {
    bufs.iter().map(|buf| buf.len()).sum()
}

/// Copies into `out` the leading slices of `bufs` that hold at most `limit` bytes, the last one
/// cut short; returns how many slices it filled.
fn limit_slices<'a>(
    bufs: &'a [IoSlice<'a>],
    limit: usize,
    out: &mut [IoSlice<'a>; MAX_SLICES],
) -> usize {
    let mut left = limit;
    let mut count = 0;
    for buf in bufs.iter().filter(|buf| !buf.is_empty()) {
        if left == 0 || count == MAX_SLICES {
            break;
        }
        let bytes: &'a [u8] = buf;
        let take = bytes.len().min(left);
        out[count] = IoSlice::new(&bytes[..take]);
        left -= take;
        count += 1;
    }
    count
}

/// What [`Counting`] saw.
#[derive(Debug, Default)]
pub(crate) struct WriteCounts {
    pub(crate) writes: AtomicUsize,
    pub(crate) vectored: AtomicUsize,
    pub(crate) most_slices: AtomicUsize,
}

/// Passes everything on and counts the write calls hyper makes.
pub(crate) struct Counting<T> {
    pub(crate) inner: T,
    pub(crate) counts: Arc<WriteCounts>,
}

impl<T: AsyncRead + Unpin> AsyncRead for Counting<T> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_read(cx, buf)
    }
}

impl<T: AsyncWrite + Unpin> AsyncWrite for Counting<T> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        this.counts.writes.fetch_add(1, Ordering::Relaxed);
        Pin::new(&mut this.inner).poll_write(cx, buf)
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        this.counts.vectored.fetch_add(1, Ordering::Relaxed);
        let slices = bufs.iter().filter(|buf| !buf.is_empty()).count();
        this.counts.most_slices.fetch_max(slices, Ordering::Relaxed);
        Pin::new(&mut this.inner).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_shutdown(cx)
    }
}

/// When [`Throttle`] wrote first and when its inner flushes completed.
#[derive(Debug, Default)]
pub(crate) struct FlushLog {
    first_write: Option<Instant>,
    flushes: Vec<Instant>,
}

impl FlushLog {
    /// Longest stretch without a completed flush between the first write and `end`.
    pub(crate) fn longest_gap(&self, end: Instant) -> Duration {
        let Some(start) = self.first_write else {
            return Duration::ZERO;
        };
        let mut previous = start;
        let mut longest = Duration::ZERO;
        for at in self.flushes.iter().copied().chain([end]) {
            longest = longest.max(at.saturating_duration_since(previous));
            previous = previous.max(at);
        }
        longest
    }
}

/// A client link of `rate` bytes per second, with its own timer.
///
/// Both a single call and the time saved up while nobody writes are capped, so no burst can empty
/// hyper's write buffer (16 KiB): with the body always ready, hyper then never reaches a flush,
/// which is the case the 32 KiB progress rule exists for.
pub(crate) struct Throttle<T> {
    inner: T,
    /// Bytes per second.
    rate: u64,
    /// Most bytes one call passes on; at most two of them are saved up.
    quantum: usize,
    /// When the link has sent, at `rate`, every byte it accepted so far.
    busy_until: Instant,
    sleep: Pin<Box<Sleep>>,
    log: Arc<Mutex<FlushLog>>,
}

impl<T> Throttle<T> {
    pub(crate) fn new(inner: T, rate: u64, quantum: usize, log: Arc<Mutex<FlushLog>>) -> Self {
        let now = Instant::now();
        Self {
            inner,
            rate,
            quantum,
            busy_until: now,
            sleep: Box::pin(sleep_until(now)),
            log,
        }
    }

    /// Time the link takes to send `bytes`.
    fn cost(&self, bytes: usize) -> Duration {
        let bytes = u64::try_from(bytes).unwrap_or(u64::MAX);
        Duration::from_nanos(bytes.saturating_mul(1_000_000_000) / self.rate)
    }

    /// Bytes the next write may pass on: `Ready` once the link can take a quantum (or all of
    /// `wanted`, if less), else `Pending` with the timer armed for that moment.
    fn grant(&mut self, cx: &mut Context<'_>, wanted: usize) -> Poll<usize> {
        let target = wanted.min(self.quantum);
        let burst = self.cost(2 * self.quantum);
        loop {
            let now = Instant::now();
            let base = self.busy_until.max(now);
            let saved = (now + burst).saturating_duration_since(base);
            let affordable = saved.as_nanos() * u128::from(self.rate) / 1_000_000_000;
            let affordable = usize::try_from(affordable).unwrap_or(usize::MAX);
            if affordable >= target {
                return Poll::Ready(affordable.min(self.quantum).min(wanted));
            }
            // Later than `now`, because `affordable < target`.
            let ready_at = base + self.cost(target) - burst;
            self.sleep.as_mut().reset(ready_at);
            // `reset` registers no waker; polling the timer does, and a timer already due
            // loops back to count the time it saved.
            if self.sleep.as_mut().poll(cx).is_pending() {
                return Poll::Pending;
            }
        }
    }

    fn spend(&mut self, written: usize) {
        self.busy_until = self.busy_until.max(Instant::now()) + self.cost(written);
        let mut log = self.log.lock().unwrap_or_else(PoisonError::into_inner);
        log.first_write.get_or_insert_with(Instant::now);
    }
}

impl<T: AsyncRead + Unpin> AsyncRead for Throttle<T> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_read(cx, buf)
    }
}

impl<T: AsyncWrite + Unpin> AsyncWrite for Throttle<T> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        if buf.is_empty() {
            return Pin::new(&mut this.inner).poll_write(cx, buf);
        }
        let Poll::Ready(allowed) = this.grant(cx, buf.len()) else {
            return Poll::Pending;
        };
        let poll = Pin::new(&mut this.inner).poll_write(cx, &buf[..allowed]);
        if let Poll::Ready(Ok(written)) = poll {
            this.spend(written);
        }
        poll
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        let wanted = total_len(bufs);
        if wanted == 0 {
            return Pin::new(&mut this.inner).poll_write_vectored(cx, bufs);
        }
        let Poll::Ready(allowed) = this.grant(cx, wanted) else {
            return Poll::Pending;
        };
        let mut limited = [IoSlice::new(&[]); MAX_SLICES];
        let count = limit_slices(bufs, allowed, &mut limited);
        let poll = Pin::new(&mut this.inner).poll_write_vectored(cx, &limited[..count]);
        if let Poll::Ready(Ok(written)) = poll {
            this.spend(written);
        }
        poll
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        let poll = Pin::new(&mut this.inner).poll_flush(cx);
        if let Poll::Ready(Ok(())) = poll {
            let mut log = this.log.lock().unwrap_or_else(PoisonError::into_inner);
            log.flushes.push(Instant::now());
        }
        poll
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_shutdown(cx)
    }
}

/// Passes everything on and signals the first `Pending` of the inner vectored write: the
/// moment a `StallTimeoutIo` around it arms its clock.
pub(crate) struct ArmSignal<T> {
    pub(crate) inner: T,
    pub(crate) armed: Arc<Notify>,
    pub(crate) signalled: bool,
    /// Bytes the socket accepted before the first `Pending`.
    pub(crate) accepted: Arc<AtomicUsize>,
}

impl<T: AsyncRead + Unpin> AsyncRead for ArmSignal<T> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_read(cx, buf)
    }
}

impl<T: AsyncWrite + Unpin> AsyncWrite for ArmSignal<T> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().inner).poll_write(cx, buf)
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        let poll = Pin::new(&mut this.inner).poll_write_vectored(cx, bufs);
        match poll {
            Poll::Pending if !this.signalled => {
                this.signalled = true;
                this.armed.notify_one();
            }
            Poll::Ready(Ok(written)) if !this.signalled => {
                this.accepted.fetch_add(written, Ordering::Relaxed);
            }
            _ => {}
        }
        poll
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_shutdown(cx)
    }
}

/// Accepts `allowance` bytes, then stays `Pending` for good without registering a waker: only
/// a timer of the wrapper around it can wake the connection again.
pub(crate) struct Cutoff<T> {
    pub(crate) inner: T,
    pub(crate) allowance: usize,
}

impl<T: AsyncRead + Unpin> AsyncRead for Cutoff<T> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_read(cx, buf)
    }
}

impl<T: AsyncWrite + Unpin> AsyncWrite for Cutoff<T> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        if this.allowance == 0 && !buf.is_empty() {
            return Poll::Pending;
        }
        let take = buf.len().min(this.allowance);
        let poll = Pin::new(&mut this.inner).poll_write(cx, &buf[..take]);
        if let Poll::Ready(Ok(written)) = poll {
            this.allowance -= written;
        }
        poll
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        if this.allowance == 0 && total_len(bufs) > 0 {
            return Poll::Pending;
        }
        let mut limited = [IoSlice::new(&[]); MAX_SLICES];
        let count = limit_slices(bufs, this.allowance, &mut limited);
        let poll = Pin::new(&mut this.inner).poll_write_vectored(cx, &limited[..count]);
        if let Poll::Ready(Ok(written)) = poll {
            this.allowance -= written;
        }
        poll
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_shutdown(cx)
    }
}

/// Passes everything on and keeps the bytes offered by each write the inner transport left
/// `Pending`, a retry of the same bytes once.
pub(crate) struct BlockedWrites<T> {
    pub(crate) inner: T,
    pub(crate) offered: Arc<Mutex<Vec<Vec<u8>>>>,
}

impl<T> BlockedWrites<T> {
    fn record(&self, bytes: Vec<u8>) {
        let mut offered = self.offered.lock().unwrap_or_else(PoisonError::into_inner);
        if offered.last() != Some(&bytes) {
            offered.push(bytes);
        }
    }
}

impl<T: AsyncRead + Unpin> AsyncRead for BlockedWrites<T> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_read(cx, buf)
    }
}

impl<T: AsyncWrite + Unpin> AsyncWrite for BlockedWrites<T> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        let poll = Pin::new(&mut this.inner).poll_write(cx, buf);
        if poll.is_pending() {
            this.record(buf.to_vec());
        }
        poll
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        let poll = Pin::new(&mut this.inner).poll_write_vectored(cx, bufs);
        if poll.is_pending() {
            this.record(bufs.iter().flat_map(|buf| buf.iter().copied()).collect());
        }
        poll
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_shutdown(cx)
    }
}
