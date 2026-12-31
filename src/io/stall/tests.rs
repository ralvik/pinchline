//! Paused-time tests of `StallTimeoutIo`: its stall clock here, its lingering shutdown in
//! `linger`, which shares the scripted transport of this module.
//!
//! The inner transport is scripted and never wakes the task: each call takes the next result
//! from a queue the test fills, and an empty queue is `Pending` with no waker registered, like a
//! socket whose peer has stopped reading. The wrapper's own `Sleep` is therefore the only thing
//! that can wake a stalled or lingering task. Every asynchronous test runs under [`GUARD`], so an
//! implementation that never polls its `Sleep` fails instead of hanging, and under the real-time
//! bound of [`run_bounded`], for a poll that never returns. No sockets, nothing platform specific.
//!
//! The constants are restated here rather than imported, so a change to one of the wrapper's own
//! is caught. Waiting for an eviction is bounded by [`PATIENCE`], so a missing one fails
//! on an assertion that says so.
//!
//! Single polls run on the test task, so they spend tokio's cooperative budget, under which an
//! elapsed `Sleep` can still return `Pending`. Every test therefore yields (`advance`) after a
//! few polls, far below the budget.

use std::collections::VecDeque;
use std::fmt::Debug;
use std::future::poll_fn;
use std::io::{self, ErrorKind, IoSlice};
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::time::{Instant, advance, timeout};

use super::{StallMark, StallTimeoutIo};
use crate::test_support::{WakeCount, run_bounded};

mod linger;

/// `client_write_stall` of every test; long enough to place events at fractions of it.
const STALL: Duration = Duration::from_secs(10);

/// Bytes accepted within the stall that restart the clock.
const PROGRESS: usize = 32 * 1024;

/// Resolution of tokio's timer wheel: a deadline fires up to this much after the instant set.
const TICK: Duration = Duration::from_millis(1);

/// How long a test waits for an eviction it expects: three stalls, so a late eviction is told
/// from a missing one.
const PATIENCE: Duration = Duration::from_secs(30);

/// Outer bound of every test, in virtual time: only tells "never woken" from "done".
const GUARD: Duration = Duration::from_secs(3600);

/// Payload of every scripted inner error, so a test can tell the inner error from one the
/// wrapper made up.
const INNER_ERROR: &str = "scripted inner error";

/// Source of the bytes written; its content does not matter.
static DATA: [u8; 2 * PROGRESS] = [0; 2 * PROGRESS];

/// One scripted result of a write, a read, a flush or a shutdown.
#[derive(Clone, Copy, Debug)]
enum Step {
    /// Accept up to this many bytes (writes), or return this many bytes of data (reads); a
    /// flush or a shutdown completes.
    Ready(usize),
    /// Fail with an error of this kind and [`INNER_ERROR`] as payload.
    Fail(ErrorKind),
}

/// Calls the wrapper made to the inner transport.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Calls {
    write: usize,
    write_vectored: usize,
    flush: usize,
    shutdown: usize,
    read: usize,
}

/// What the inner transport returns next and what it has seen. An empty queue is `Pending`.
#[derive(Debug, Default)]
struct Script {
    vectored: bool,
    writes: VecDeque<Step>,
    flushes: VecDeque<Step>,
    reads: VecDeque<Step>,
    /// Once `reads` is empty, a read fills the whole buffer it is given instead of being pending.
    endless: bool,
    shutdowns: VecDeque<Step>,
    calls: Calls,
    /// Bytes accepted by writes of either kind.
    accepted: usize,
    /// Bytes returned by reads.
    received: usize,
}

/// Scripted inner transport; clones share the script, so the test keeps a handle while the
/// wrapper owns the transport.
#[derive(Clone, Debug, Default)]
struct Inner(Arc<Mutex<Script>>);

impl Inner {
    fn script(&self) -> MutexGuard<'_, Script> {
        self.0
            .lock()
            .expect("the script lock is poisoned: a test panicked while holding it")
    }

    /// The next write accepts up to `n` bytes.
    fn accept(&self, n: usize) {
        self.script().writes.push_back(Step::Ready(n));
    }

    fn fail_write(&self, kind: ErrorKind) {
        self.script().writes.push_back(Step::Fail(kind));
    }

    fn complete_flush(&self) {
        self.script().flushes.push_back(Step::Ready(0));
    }

    fn fail_flush(&self, kind: ErrorKind) {
        self.script().flushes.push_back(Step::Fail(kind));
    }

    /// The next read returns `n` bytes, or end of file if `n` is zero.
    fn deliver(&self, n: usize) {
        self.script().reads.push_back(Step::Ready(n));
    }

    fn fail_read(&self, kind: ErrorKind) {
        self.script().reads.push_back(Step::Fail(kind));
    }

    fn complete_shutdown(&self) {
        self.script().shutdowns.push_back(Step::Ready(0));
    }

    fn fail_shutdown(&self, kind: ErrorKind) {
        self.script().shutdowns.push_back(Step::Fail(kind));
    }

    fn calls(&self) -> Calls {
        self.script().calls
    }

    fn accepted(&self) -> usize {
        self.script().accepted
    }

    /// Takes the next write step, accepting at most `offered` bytes.
    fn write_step(&self, offered: usize) -> Poll<io::Result<usize>> {
        let mut script = self.script();
        match script.writes.pop_front() {
            None => Poll::Pending,
            Some(Step::Fail(kind)) => Poll::Ready(Err(inner_error(kind))),
            Some(Step::Ready(n)) => {
                let taken = n.min(offered);
                script.accepted += taken;
                Poll::Ready(Ok(taken))
            }
        }
    }
}

fn inner_error(kind: ErrorKind) -> io::Error {
    io::Error::new(kind, INNER_ERROR)
}

/// Takes the next step of a flush or a shutdown queue.
fn completion(queue: &mut VecDeque<Step>) -> Poll<io::Result<()>> {
    match queue.pop_front() {
        None => Poll::Pending,
        Some(Step::Ready(_)) => Poll::Ready(Ok(())),
        Some(Step::Fail(kind)) => Poll::Ready(Err(inner_error(kind))),
    }
}

impl AsyncRead for Inner {
    fn poll_read(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let mut script = self.script();
        script.calls.read += 1;
        match script.reads.pop_front() {
            None if script.endless => {
                let n = buf.remaining();
                buf.initialize_unfilled().fill(b'x');
                buf.advance(n);
                script.received += n;
                Poll::Ready(Ok(()))
            }
            None => Poll::Pending,
            Some(Step::Fail(kind)) => Poll::Ready(Err(inner_error(kind))),
            Some(Step::Ready(n)) => {
                script.received += n;
                buf.put_slice(&b"scripted read data"[..n]);
                Poll::Ready(Ok(()))
            }
        }
    }
}

impl AsyncWrite for Inner {
    fn poll_write(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.script().calls.write += 1;
        self.write_step(buf.len())
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        self.script().calls.write_vectored += 1;
        self.write_step(bufs.iter().map(|slice| slice.len()).sum())
    }

    fn is_write_vectored(&self) -> bool {
        self.script().vectored
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let mut script = self.script();
        script.calls.flush += 1;
        completion(&mut script.flushes)
    }

    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let mut script = self.script();
        script.calls.shutdown += 1;
        completion(&mut script.shutdowns)
    }
}

type Io = StallTimeoutIo<Inner>;

/// A wrapper over a fresh script with `STALL`, the script handle and the mark.
fn wrapper() -> (Io, Inner, StallMark) {
    let inner = Inner::default();
    let mark = StallMark::new();
    let io = StallTimeoutIo::new(inner.clone(), STALL, mark.clone());
    (io, inner, mark)
}

/// Runs a test body under [`GUARD`], on the paused runtime of [`run_bounded`].
fn guarded<Fut: Future<Output = ()>>(body: impl FnOnce() -> Fut + Send + 'static) {
    run_bounded(|| async {
        timeout(GUARD, body())
            .await
            .expect("the test outlived its guard: it waits for a wake that never comes");
    });
}

/// The operations that arm the clock.
#[derive(Clone, Copy, Debug)]
enum Op {
    /// `poll_write` offering `len` bytes.
    Write(usize),
    /// `poll_write_vectored` offering `len` bytes in two slices.
    WriteVectored(usize),
    Flush,
}

impl Op {
    /// Polls the operation once; a write's byte count becomes `Ok(n)`, a flush's `Ok(0)`.
    fn poll(self, io: &mut Io, cx: &mut Context<'_>) -> Poll<io::Result<usize>> {
        let io = Pin::new(io);
        match self {
            Self::Write(len) => io.poll_write(cx, &DATA[..len]),
            Self::WriteVectored(len) => {
                let (first, second) = DATA[..len].split_at(len / 2);
                io.poll_write_vectored(cx, &[IoSlice::new(first), IoSlice::new(second)])
            }
            Self::Flush => io.poll_flush(cx).map_ok(|()| 0),
        }
    }

    /// Polls the operation once with a waker that does nothing.
    fn once(self, io: &mut Io) -> Poll<io::Result<usize>> {
        self.poll(io, &mut Context::from_waker(Waker::noop()))
    }
}

/// A write of a size that every scripted acceptance below fits in.
const WRITE: Op = Op::Write(2 * PROGRESS);

fn assert_pending<T: Debug>(poll: &Poll<io::Result<T>>, what: &str) {
    assert!(poll.is_pending(), "{what}: expected Pending, got {poll:?}");
}

fn assert_accepted(poll: Poll<io::Result<usize>>, n: usize, what: &str) {
    match poll {
        Poll::Ready(Ok(written)) => assert_eq!(written, n, "{what}: bytes accepted"),
        other => panic!("{what}: expected Ready(Ok({n})), got {other:?}"),
    }
}

/// Asserts that `poll` carries the scripted inner error of `kind`, unchanged.
fn assert_inner_error<T: Debug>(poll: Poll<io::Result<T>>, kind: ErrorKind, what: &str) {
    let Poll::Ready(Err(err)) = poll else {
        panic!("{what}: expected the inner {kind:?} error, got {poll:?}");
    };
    assert_eq!(err.kind(), kind, "{what}: error kind");
    assert_eq!(
        err.get_ref().map(ToString::to_string).as_deref(),
        Some(INNER_ERROR),
        "{what}: the inner error must be passed on unchanged, got {err:?}"
    );
}

/// Asserts that `poll` is the wrapper's own eviction.
fn assert_evicted<T: Debug>(poll: Poll<io::Result<T>>, what: &str) {
    match poll {
        Poll::Ready(Err(err)) => assert_eq!(err.kind(), ErrorKind::TimedOut, "{what}: {err:?}"),
        other => panic!("{what}: expected the eviction, a TimedOut error, got {other:?}"),
    }
}

/// Polls `op` from the test task until it is ready and returns the instant it was evicted.
///
/// Panics if nothing happens within [`PATIENCE`] of virtual time, or if the operation ends
/// other than with the wrapper's `TimedOut`.
async fn eviction_time(io: &mut Io, op: Op) -> Instant {
    let result = timeout(PATIENCE, poll_fn(|cx| op.poll(io, cx)))
        .await
        .unwrap_or_else(|_| {
            panic!(
                "{op:?}: no eviction within {PATIENCE:?}: the wrapper's Sleep never woke the task"
            )
        });
    assert_evicted(Poll::Ready(result), &format!("{op:?}"));
    Instant::now()
}

/// Asserts that what the timer ended at `at` was due at `deadline`, within its resolution.
fn assert_at(at: Instant, deadline: Instant, what: &str) {
    assert!(
        at >= deadline,
        "{what}: ended {:?} before the deadline",
        deadline - at
    );
    assert!(
        at <= deadline + TICK,
        "{what}: ended {:?} after the deadline",
        at - deadline
    );
}

/// Deadline of the wrapper's `Sleep`, read from its private state.
fn sleep_deadline(io: &Io) -> Instant {
    io.sleep
        .as_ref()
        .map(|sleep| sleep.deadline())
        .expect("the clock is armed, but the wrapper has no Sleep")
}

#[test]
fn writes_that_complete_never_arm_the_clock() {
    guarded(|| async {
        let (mut io, inner, mark) = wrapper();
        for _ in 0..10 {
            inner.accept(1000);
            assert_accepted(WRITE.once(&mut io), 1000, "a completed write");
        }

        advance(2 * STALL).await;
        let first_block = WRITE.once(&mut io);
        assert_pending(&first_block, "the first blocked write, 2 stalls later");
        assert!(!mark.is_set(), "completed writes armed the clock");
    });
}

#[test]
fn a_pending_write_arms_and_expires_after_client_write_stall() {
    guarded(|| async {
        let (mut io, _inner, mark) = wrapper();
        let armed = Instant::now();
        assert_pending(&WRITE.once(&mut io), "a blocked write");

        advance(STALL.saturating_sub(TICK)).await;
        assert_pending(&WRITE.once(&mut io), "just before the deadline");
        assert!(!mark.is_set(), "marked before the deadline");

        let at = eviction_time(&mut io, WRITE).await;
        assert_at(at, armed + STALL, "a blocked write");
        assert!(mark.is_set(), "an eviction sets the mark");
    });
}

#[test]
fn a_pending_flush_arms_the_clock_like_a_write() {
    guarded(|| async {
        let (mut io, inner, mark) = wrapper();
        let armed = Instant::now();
        assert_pending(&Op::Flush.once(&mut io), "a blocked flush");

        let at = eviction_time(&mut io, Op::Flush).await;
        assert_at(at, armed + STALL, "a blocked flush");
        assert!(mark.is_set(), "an eviction sets the mark");
        assert_eq!(inner.calls().write, 0, "only flushes were polled");
    });
}

#[test]
fn a_pending_while_armed_does_not_move_the_arming_instant() {
    guarded(|| async {
        let (mut io, _inner, mark) = wrapper();
        let armed = Instant::now();
        assert_pending(&WRITE.once(&mut io), "the write that arms");

        advance(STALL * 3 / 10).await;
        assert_pending(&WRITE.once(&mut io), "a later blocked write");
        assert_pending(&Op::Flush.once(&mut io), "a later blocked flush");
        assert_pending(
            &Op::WriteVectored(PROGRESS).once(&mut io),
            "a later blocked vectored write",
        );
        advance(STALL * 3 / 10).await;
        assert_pending(&Op::Flush.once(&mut io), "another blocked flush");

        let at = eviction_time(&mut io, WRITE).await;
        assert_at(at, armed + STALL, "eviction counted from the first Pending");
        assert!(mark.is_set());
    });
}

#[test]
fn a_completed_flush_clears_the_clock_and_the_progress_count() {
    guarded(|| async {
        let (mut io, inner, mark) = wrapper();
        assert_pending(&WRITE.once(&mut io), "the write that arms");
        advance(Duration::from_secs(1)).await;
        inner.accept(20 * 1024);
        assert_accepted(
            WRITE.once(&mut io),
            20 * 1024,
            "progress below the threshold",
        );
        inner.complete_flush();
        assert!(
            matches!(Op::Flush.once(&mut io), Poll::Ready(Ok(_))),
            "the scripted flush completes"
        );

        advance(Duration::from_secs(4)).await;
        let rearmed = Instant::now();
        assert_pending(&WRITE.once(&mut io), "the write that arms again");
        advance(Duration::from_secs(1)).await;
        // With the first 20 KiB still counted, this would reach 32 KiB and restart the clock.
        inner.accept(20 * 1024);
        assert_accepted(WRITE.once(&mut io), 20 * 1024, "progress after the flush");

        let at = eviction_time(&mut io, WRITE).await;
        assert_at(at, rearmed + STALL, "the deadline of the new arming");
        assert!(mark.is_set());
    });
}

#[test]
fn accepting_32_kib_restarts_the_clock_from_zero() {
    guarded(|| async {
        let (mut io, inner, mark) = wrapper();
        let armed = Instant::now();
        assert_pending(&WRITE.once(&mut io), "the write that arms");

        // 32 KiB in two writes: the threshold is reached by the sum, at its exact value.
        advance(Duration::from_secs(2)).await;
        inner.accept(PROGRESS / 2);
        assert_accepted(WRITE.once(&mut io), PROGRESS / 2, "the first half");
        assert_pending(&WRITE.once(&mut io), "blocked after the first half");
        advance(Duration::from_secs(2)).await;
        let restarted = Instant::now();
        inner.accept(PROGRESS / 2);
        assert_accepted(WRITE.once(&mut io), PROGRESS / 2, "the second half");
        assert_pending(&WRITE.once(&mut io), "blocked after the restart");

        advance(armed + STALL - Instant::now()).await;
        assert_pending(&WRITE.once(&mut io), "at the original deadline");
        assert!(!mark.is_set(), "evicted at the original deadline");

        // From zero: 16 KiB more must not restart the clock a second time.
        inner.accept(PROGRESS / 2);
        assert_accepted(
            WRITE.once(&mut io),
            PROGRESS / 2,
            "progress after the restart",
        );

        let at = eviction_time(&mut io, WRITE).await;
        assert_at(at, restarted + STALL, "the deadline of the restart");
        assert!(mark.is_set());
    });
}

#[test]
fn accepting_just_under_32_kib_within_the_stall_is_evicted() {
    guarded(|| async {
        let (mut io, inner, mark) = wrapper();
        let armed = Instant::now();
        assert_pending(&WRITE.once(&mut io), "the write that arms");

        // Eight writes, one per second, 32 KiB minus one byte in all.
        for second in 1..=8 {
            advance(Duration::from_secs(1)).await;
            let n = if second == 8 { 4095 } else { 4096 };
            inner.accept(n);
            assert_accepted(WRITE.once(&mut io), n, "a write below the threshold");
            assert_pending(&WRITE.once(&mut io), "blocked again");
        }
        assert_eq!(inner.accepted(), PROGRESS - 1);

        let at = eviction_time(&mut io, WRITE).await;
        assert_at(at, armed + STALL, "32 KiB minus one byte");
        assert!(mark.is_set());
    });
}

#[test]
fn a_10_bytes_per_second_trickle_is_evicted_at_the_deadline() {
    guarded(|| async {
        let (mut io, inner, mark) = wrapper();
        let armed = Instant::now();
        assert_pending(&WRITE.once(&mut io), "the write that arms");

        let seconds = STALL.as_secs();
        for second in 1..=seconds {
            advance(Duration::from_secs(1)).await;
            // The inner write is tried first, so the trickle is still accepted at the deadline.
            inner.accept(10);
            assert_accepted(WRITE.once(&mut io), 10, "the trickle");
            let blocked = WRITE.once(&mut io);
            if second < seconds {
                assert_pending(&blocked, "blocked before the deadline");
                assert!(!mark.is_set(), "marked {second} s after arming");
            } else {
                assert_eq!(Instant::now(), armed + STALL);
                assert_evicted(blocked, "the first blocked write at the deadline");
            }
        }
        assert!(mark.is_set());
    });
}

#[test]
fn a_steady_1_mb_per_second_without_flush_is_never_evicted() {
    guarded(|| async {
        let (mut io, inner, mark) = wrapper();
        assert_pending(&WRITE.once(&mut io), "the write that arms");

        // 10 000 bytes every 10 ms is 1 MB/s; 6000 steps are 60 s, six stalls. No flush ever
        // completes, as with hyper's buffer refilled before every flush.
        let step = Duration::from_millis(10);
        for _ in 0..6000 {
            advance(step).await;
            inner.accept(10_000);
            assert_accepted(WRITE.once(&mut io), 10_000, "a 1 MB/s client");
            let blocked = WRITE.once(&mut io);
            assert_pending(&blocked, "a 1 MB/s client blocked between writes");
        }
        assert!(!mark.is_set(), "a 1 MB/s client was evicted");
    });
}

#[test]
fn expiry_retries_the_inner_write_before_evicting() {
    guarded(|| async {
        let (mut io, inner, mark) = wrapper();
        assert_pending(&WRITE.once(&mut io), "the write that arms");
        advance(STALL).await;
        inner.accept(100);
        assert_accepted(WRITE.once(&mut io), 100, "a write accepted at the deadline");
        assert!(!mark.is_set(), "evicted a write the socket accepted");

        let (mut io, inner, mark) = wrapper();
        assert_pending(&Op::Flush.once(&mut io), "the flush that arms");
        advance(STALL).await;
        inner.complete_flush();
        assert!(
            matches!(Op::Flush.once(&mut io), Poll::Ready(Ok(_))),
            "a flush that completes at the deadline completes"
        );
        assert!(!mark.is_set(), "evicted a flush that completed");
    });
}

#[test]
fn expiry_wakes_a_task_the_inner_io_never_wakes() {
    guarded(|| async {
        let (mut io, _inner, mark) = wrapper();
        let (count, waker) = WakeCount::waker();
        let blocked = WRITE.poll(&mut io, &mut Context::from_waker(&waker));
        assert_pending(&blocked, "the write that arms");

        advance(STALL).await;
        assert!(
            count.get() >= 1,
            "nothing woke the task at the deadline: the wrapper's Sleep was not polled"
        );
        assert_evicted(WRITE.once(&mut io), "the poll after the wake");
        assert!(mark.is_set());
    });
}

#[test]
fn the_timer_never_fires_after_the_true_deadline() {
    guarded(|| async {
        // After a restart.
        let (mut io, inner, _mark) = wrapper();
        assert_pending(&WRITE.once(&mut io), "the write that arms");
        advance(Duration::from_secs(3)).await;
        let restarted = Instant::now();
        inner.accept(PROGRESS);
        assert_accepted(WRITE.once(&mut io), PROGRESS, "the restart");
        assert_pending(&WRITE.once(&mut io), "blocked after the restart");
        assert!(
            sleep_deadline(&io) <= restarted + STALL,
            "after the restart"
        );
        // The original deadline passes inside the wait and the wrapper re-arms there; what is
        // checked is the deadline of the restart. Whether the `Sleep` is polled again after
        // `reset` cannot be observed: with tokio's traditional timer the poll that returned
        // `Ready` leaves its waker registered and `reset` keeps it (`StateCell::poll` and
        // `TimerEntry::reset` in `runtime/time/entry.rs`), so the task is woken either way. That
        // second poll is defensive.
        let at = eviction_time(&mut io, WRITE).await;
        assert_at(at, restarted + STALL, "after a restart");

        // After a disarm and a new arming.
        let (mut io, inner, _mark) = wrapper();
        assert_pending(&WRITE.once(&mut io), "the write that arms");
        advance(Duration::from_secs(2)).await;
        inner.complete_flush();
        assert!(matches!(Op::Flush.once(&mut io), Poll::Ready(Ok(_))));
        advance(Duration::from_secs(3)).await;
        let rearmed = Instant::now();
        assert_pending(&WRITE.once(&mut io), "the write that arms again");
        assert!(
            sleep_deadline(&io) <= rearmed + STALL,
            "after the new arming"
        );
        // The stale deadline of the first arming passes inside the wait: a wake-up to re-arm,
        // never an eviction.
        let at = eviction_time(&mut io, WRITE).await;
        assert_at(at, rearmed + STALL, "after a disarm and a new arming");
    });
}

#[test]
fn progress_does_not_reset_the_timer_per_write() {
    guarded(|| async {
        let (mut io, inner, mark) = wrapper();
        let armed = Instant::now();
        assert_pending(&WRITE.once(&mut io), "the write that arms");
        let first = sleep_deadline(&io);
        assert_eq!(first, armed + STALL, "the first deadline");

        // Writes below the threshold, then the one that reaches it: none touches the timer.
        for (second, n) in [(1, 8192), (2, 8192), (3, 8192), (4, 8192)] {
            advance(Duration::from_secs(1)).await;
            inner.accept(n);
            assert_accepted(WRITE.once(&mut io), n, "progress");
            assert_pending(&WRITE.once(&mut io), "blocked again");
            assert_eq!(
                sleep_deadline(&io),
                first,
                "the deadline moved after the write at {second} s"
            );
        }
        let restarted = armed + Duration::from_secs(4);

        // Lazy re-arm: only when it fires is the timer moved, to the restart's deadline.
        advance(first - Instant::now()).await;
        assert_pending(&WRITE.once(&mut io), "when the first deadline passes");
        assert_eq!(sleep_deadline(&io), restarted + STALL, "the lazy re-arm");
        assert!(!mark.is_set());

        let at = eviction_time(&mut io, WRITE).await;
        assert_at(at, restarted + STALL, "the re-armed deadline");
        assert!(mark.is_set());
    });
}

#[test]
fn vectored_writes_are_forwarded_and_count_as_progress() {
    guarded(|| async {
        let (mut io, inner, mark) = wrapper();
        let writev = Op::WriteVectored(PROGRESS);
        assert_pending(&writev.once(&mut io), "the vectored write that arms");

        advance(STALL * 9 / 10).await;
        inner.accept(PROGRESS);
        // One call takes both slices: the default `poll_write_vectored` takes only the first.
        assert_accepted(writev.once(&mut io), PROGRESS, "32 KiB in two slices");
        assert_pending(&writev.once(&mut io), "blocked after the restart");

        advance(STALL / 2).await;
        assert_pending(&writev.once(&mut io), "past the original deadline");
        assert!(
            !mark.is_set(),
            "vectored bytes were not counted as progress"
        );

        let calls = inner.calls();
        assert_eq!(calls.write, 0, "a vectored write went through poll_write");
        assert_eq!(calls.write_vectored, 4);
        assert_eq!(inner.accepted(), PROGRESS);
    });
}

#[test]
fn is_write_vectored_mirrors_the_inner_io() {
    for vectored in [true, false] {
        let (io, inner, _mark) = wrapper();
        inner.script().vectored = vectored;
        assert_eq!(
            AsyncWrite::is_write_vectored(&io),
            vectored,
            "inner is_write_vectored = {vectored}"
        );
    }
}

#[test]
fn reads_and_shutdown_are_forwarded() {
    guarded(|| async {
        let (mut io, inner, mark) = wrapper();
        let mut cx = Context::from_waker(Waker::noop());
        let mut storage = [0_u8; 64];

        let mut buf = ReadBuf::new(&mut storage);
        let poll = Pin::new(&mut io).poll_read(&mut cx, &mut buf);
        assert!(poll.is_pending(), "an inner Pending read: {poll:?}");

        inner.script().reads.push_back(Step::Ready(8));
        let poll = Pin::new(&mut io).poll_read(&mut cx, &mut buf);
        assert!(matches!(poll, Poll::Ready(Ok(()))), "a read: {poll:?}");
        assert_eq!(buf.filled(), b"scripted", "the bytes of the inner read");

        inner.script().reads.push_back(Step::Ready(0));
        let mut eof = ReadBuf::new(&mut storage);
        let poll = Pin::new(&mut io).poll_read(&mut cx, &mut eof);
        assert!(matches!(poll, Poll::Ready(Ok(()))), "end of file: {poll:?}");
        assert!(eof.filled().is_empty(), "end of file reads nothing");
        assert_eq!(inner.calls().read, 3);

        let poll = Pin::new(&mut io).poll_shutdown(&mut cx);
        assert!(poll.is_pending(), "an inner Pending shutdown: {poll:?}");
        inner.script().shutdowns.push_back(Step::Ready(0));
        let poll = Pin::new(&mut io).poll_shutdown(&mut cx);
        assert!(matches!(poll, Poll::Ready(Ok(()))), "a shutdown: {poll:?}");
        inner
            .script()
            .shutdowns
            .push_back(Step::Fail(ErrorKind::NotConnected));
        let poll = Pin::new(&mut io).poll_shutdown(&mut cx);
        assert_inner_error(poll, ErrorKind::NotConnected, "a failed shutdown");
        assert_eq!(inner.calls().shutdown, 3);
        assert!(!mark.is_set());
    });
}

#[test]
fn an_inner_timed_out_read_while_armed_marks_slow_reader() {
    guarded(|| async {
        let (mut io, inner, mark) = wrapper();
        assert_pending(&WRITE.once(&mut io), "the write that arms");

        inner
            .script()
            .reads
            .push_back(Step::Fail(ErrorKind::TimedOut));
        let mut storage = [0_u8; 64];
        let mut buf = ReadBuf::new(&mut storage);
        let poll = Pin::new(&mut io).poll_read(&mut Context::from_waker(Waker::noop()), &mut buf);
        assert_inner_error(poll, ErrorKind::TimedOut, "a kernel timeout on a read");
        assert!(mark.is_set(), "a kernel timeout while armed is an eviction");
    });
}

#[test]
fn an_inner_timed_out_write_while_armed_marks_slow_reader() {
    guarded(|| async {
        for op in [WRITE, Op::WriteVectored(PROGRESS), Op::Flush] {
            let (mut io, inner, mark) = wrapper();
            assert_pending(&op.once(&mut io), "the operation that arms");

            if matches!(op, Op::Flush) {
                inner.fail_flush(ErrorKind::TimedOut);
            } else {
                inner.fail_write(ErrorKind::TimedOut);
            }
            let what = format!("a kernel timeout on {op:?}");
            assert_inner_error(op.once(&mut io), ErrorKind::TimedOut, &what);
            assert!(mark.is_set(), "{what} while armed is an eviction");
        }
    });
}

#[test]
fn an_inner_timed_out_while_not_armed_does_not_mark() {
    guarded(|| async {
        // Never armed: nothing was ever blocked.
        let (mut io, inner, mark) = wrapper();
        inner
            .script()
            .reads
            .push_back(Step::Fail(ErrorKind::TimedOut));
        let mut storage = [0_u8; 64];
        let mut buf = ReadBuf::new(&mut storage);
        let poll = Pin::new(&mut io).poll_read(&mut Context::from_waker(Waker::noop()), &mut buf);
        assert_inner_error(poll, ErrorKind::TimedOut, "a read while idle");
        for op in [WRITE, Op::WriteVectored(PROGRESS)] {
            inner.fail_write(ErrorKind::TimedOut);
            assert_inner_error(op.once(&mut io), ErrorKind::TimedOut, "a write while idle");
        }
        inner.fail_flush(ErrorKind::TimedOut);
        assert_inner_error(
            Op::Flush.once(&mut io),
            ErrorKind::TimedOut,
            "a flush while idle",
        );
        assert!(
            !mark.is_set(),
            "a kernel timeout while idle is not an eviction"
        );

        // Idle again after a completed flush.
        let (mut io, inner, mark) = wrapper();
        assert_pending(&WRITE.once(&mut io), "the write that arms");
        inner.complete_flush();
        assert!(matches!(Op::Flush.once(&mut io), Poll::Ready(Ok(_))));
        inner.fail_write(ErrorKind::TimedOut);
        assert_inner_error(
            WRITE.once(&mut io),
            ErrorKind::TimedOut,
            "a write after a flush",
        );
        assert!(
            !mark.is_set(),
            "a kernel timeout after a flush is not an eviction"
        );
    });
}

#[test]
fn an_inner_reset_while_armed_does_not_mark() {
    guarded(|| async {
        let (mut io, inner, mark) = wrapper();
        assert_pending(&WRITE.once(&mut io), "the write that arms");

        for (op, kind) in [
            (WRITE, ErrorKind::ConnectionReset),
            (Op::WriteVectored(PROGRESS), ErrorKind::BrokenPipe),
        ] {
            inner.fail_write(kind);
            assert_inner_error(op.once(&mut io), kind, "a write while armed");
        }
        inner.fail_flush(ErrorKind::ConnectionReset);
        assert_inner_error(
            Op::Flush.once(&mut io),
            ErrorKind::ConnectionReset,
            "a flush while armed",
        );
        inner
            .script()
            .reads
            .push_back(Step::Fail(ErrorKind::ConnectionReset));
        let mut storage = [0_u8; 64];
        let mut buf = ReadBuf::new(&mut storage);
        let poll = Pin::new(&mut io).poll_read(&mut Context::from_waker(Waker::noop()), &mut buf);
        assert_inner_error(poll, ErrorKind::ConnectionReset, "a read while armed");
        assert!(!mark.is_set(), "only a TimedOut is an eviction");
    });
}
