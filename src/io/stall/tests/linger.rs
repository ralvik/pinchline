//! The lingering shutdown of `StallTimeoutIo`: when it reads after the `FIN` and what ends it,
//! in paused time over the scripted transport of the parent module.
//!
//! As there, the bounds are restated rather than imported, so a change to one of the wrapper's own
//! is caught.

use super::*;
use crate::io::stall::UnreadMark;

/// Longest that a client can prolong the close.
const LINGER_TOTAL: Duration = Duration::from_secs(5);

/// How long a linger waits for a byte.
const LINGER_IDLE: Duration = Duration::from_secs(1);

/// Bytes after which a linger ends, whatever is still unread.
const LINGER_BYTES: usize = 64 * 1024 * 1024;

/// Reads of the inner transport in one poll of a linger.
const LINGER_READS: usize = 8;

/// Size of the buffer a linger reads into.
const DISCARD: usize = 16 * 1024;

/// [`wrapper`] on a connection whose last request left body bytes unread.
fn lingering() -> (Io, Inner, StallMark) {
    let (io, inner, mark) = wrapper();
    let unread = UnreadMark::new();
    unread.set(true);
    (io.lingering(unread), inner, mark)
}

/// Polls the shutdown once with a waker that does nothing.
fn shutdown_once(io: &mut Io) -> Poll<io::Result<()>> {
    Pin::new(io).poll_shutdown(&mut Context::from_waker(Waker::noop()))
}

fn assert_closed(poll: &Poll<io::Result<()>>, what: &str) {
    assert!(
        matches!(poll, Poll::Ready(Ok(()))),
        "{what}: expected Ready(Ok(())), got {poll:?}"
    );
}

/// Polls the shutdown from the test task until it is ready and returns that instant.
///
/// Panics if nothing happens within [`PATIENCE`] of virtual time, or if the shutdown fails.
async fn linger_end(io: &mut Io) -> Instant {
    let result = timeout(PATIENCE, poll_fn(|cx| Pin::new(&mut *io).poll_shutdown(cx)))
        .await
        .unwrap_or_else(|_| {
            panic!("the linger did not end within {PATIENCE:?}: no timer woke the task")
        });
    assert_closed(&Poll::Ready(result), "the end of the linger");
    Instant::now()
}

#[test]
fn shutdown_without_an_unread_body_reads_nothing() {
    guarded(|| async {
        let (plain, plain_inner, _mark) = wrapper();
        let (unset, unset_inner, _mark) = wrapper();
        let unset = unset.lingering(UnreadMark::new());
        for (what, mut io, inner) in [
            ("a wrapper that never lingers", plain, plain_inner),
            ("a mark that is not set", unset, unset_inner),
        ] {
            // There is something to read, so that a linger would read it.
            inner.deliver(8);
            inner.complete_shutdown();

            assert_closed(&shutdown_once(&mut io), what);

            assert_eq!(inner.calls().shutdown, 1, "{what}: inner shutdowns");
            assert_eq!(inner.calls().read, 0, "{what}: inner reads");
        }
    });
}

#[test]
fn a_linger_shuts_down_once_and_before_it_reads() {
    guarded(|| async {
        let (mut io, inner, _mark) = lingering();
        inner.deliver(8);
        for call in 1..=3 {
            assert_pending(&shutdown_once(&mut io), "the inner shutdown is pending");
            assert_eq!(inner.calls().shutdown, call, "polled again until ready");
            assert_eq!(inner.calls().read, 0, "read before the shutdown was ready");
        }

        inner.complete_shutdown();
        assert_pending(&shutdown_once(&mut io), "the client has not closed yet");
        assert_eq!(inner.script().received, 8, "the bytes left are discarded");
        assert_eq!(inner.calls().shutdown, 4);

        for received in [16, 24, 32] {
            inner.deliver(8);
            assert_pending(&shutdown_once(&mut io), "the client has not closed yet");
            assert_eq!(inner.script().received, received, "bytes discarded");
        }
        inner.deliver(0);
        assert_closed(&shutdown_once(&mut io), "the client closed");
        assert_eq!(
            inner.calls().shutdown,
            4,
            "the inner shutdown was called again after it was ready"
        );
    });
}

// A failed shutdown sent no `FIN`, so a linger would only wait for one of its bounds.
#[test]
fn a_failed_shutdown_is_returned_and_does_not_linger() {
    guarded(|| async {
        let (mut io, inner, _mark) = lingering();
        // There is something to read, so that a linger would read it.
        inner.deliver(8);
        inner.fail_shutdown(ErrorKind::NotConnected);

        assert_inner_error(
            shutdown_once(&mut io),
            ErrorKind::NotConnected,
            "a failed shutdown",
        );

        assert_eq!(inner.calls().read, 0, "read after the failed shutdown");
    });
}

#[test]
fn a_linger_ends_at_the_peers_end_of_file() {
    guarded(|| async {
        let (mut io, inner, _mark) = lingering();
        inner.complete_shutdown();
        inner.deliver(8);
        inner.deliver(0);

        // A single poll, so no time goes by.
        assert_closed(&shutdown_once(&mut io), "data, then end of file");

        assert_eq!(inner.calls().read, 2, "read up to the end of file");
    });
}

#[test]
fn a_linger_ends_one_second_after_the_last_byte() {
    guarded(|| async {
        let (mut io, inner, _mark) = lingering();
        inner.complete_shutdown();
        assert_pending(&shutdown_once(&mut io), "nothing arrived yet");

        advance(LINGER_IDLE * 9 / 10).await;
        let last_byte = Instant::now();
        inner.deliver(1);
        assert_pending(&shutdown_once(&mut io), "after the last byte");

        // The deadline of the start passes inside the wait: a wake-up to re-arm, not the end.
        let end = linger_end(&mut io).await;
        assert_at(end, last_byte + LINGER_IDLE, "a silent client");
    });
}

// A busy runtime can poll the task after a bound has passed. What arrived meanwhile is read before
// the timer is looked at: closing on it would send the reset that the linger is there to avoid.
#[test]
fn a_linger_polled_late_reads_before_it_looks_at_the_timer() {
    guarded(|| async {
        let (mut io, inner, _mark) = lingering();
        inner.complete_shutdown();
        assert_pending(&shutdown_once(&mut io), "nothing arrived yet");

        advance(LINGER_IDLE * 2).await;
        let last_byte = Instant::now();
        inner.deliver(8);
        assert_pending(&shutdown_once(&mut io), "data found after the idle bound");
        assert_eq!(inner.script().received, 8, "the data is read");

        let end = linger_end(&mut io).await;
        assert_at(end, last_byte + LINGER_IDLE, "silent after the late read");
    });
}

#[test]
fn a_linger_ends_after_five_seconds_whatever_arrives() {
    /// Starts a linger and feeds it a byte every 0.5 s up to 4.5 s; returns when it started.
    async fn trickle(io: &mut Io, inner: &Inner) -> Instant {
        inner.complete_shutdown();
        let start = Instant::now();
        assert_pending(&shutdown_once(io), "the start");
        for _ in 0..9 {
            advance(LINGER_TOTAL / 10).await;
            inner.deliver(1);
            let what = format!("a byte at {:?}", start.elapsed());
            assert_pending(&shutdown_once(io), &what);
        }
        start
    }

    guarded(|| async {
        // The timer ends it, half a second before the idle bound would.
        let (mut io, inner, _mark) = lingering();
        let start = trickle(&mut io, &inner).await;
        let end = linger_end(&mut io).await;
        assert_at(end, start + LINGER_TOTAL, "a client that trickles");

        // Data is always ready from 5 s on, so no read is ever pending and only a look at the
        // clock between reads can end the linger.
        let (mut io, inner, _mark) = lingering();
        let start = trickle(&mut io, &inner).await;
        advance(LINGER_TOTAL / 10).await;
        assert_eq!(start.elapsed(), LINGER_TOTAL);
        inner.script().endless = true;
        assert_closed(&shutdown_once(&mut io), "a poll at 5 s that finds data");
    });
}

#[test]
fn a_linger_discards_at_most_64_mib() {
    guarded(|| async {
        let (mut io, inner, _mark) = lingering();
        inner.complete_shutdown();
        inner.script().endless = true;
        let start = Instant::now();

        let mut reads = 0;
        loop {
            let (count, waker) = WakeCount::waker();
            let poll = Pin::new(&mut io).poll_shutdown(&mut Context::from_waker(&waker));
            let in_this_poll = inner.calls().read - reads;
            reads += in_this_poll;
            assert!(
                in_this_poll <= LINGER_READS,
                "{in_this_poll} reads in one poll"
            );
            if poll.is_ready() {
                assert_closed(&poll, "the byte bound");
                break;
            }
            assert!(
                count.get() >= 1,
                "pending with data ready after {reads} reads, and nothing will wake the task"
            );
            let received = inner.script().received;
            assert!(
                received <= LINGER_BYTES,
                "still open after {received} bytes"
            );
            // Data is always ready, so a poll that does not end the linger does its whole share.
            assert_eq!(in_this_poll, LINGER_READS, "reads in one poll");
            assert_eq!(received, reads * DISCARD, "every read fills the buffer");
            // A fresh cooperative budget for the next poll; no time goes by.
            tokio::task::yield_now().await;
        }

        let received = inner.script().received;
        assert!(
            (LINGER_BYTES..=LINGER_BYTES + DISCARD).contains(&received),
            "ended after {received} bytes, expected {LINGER_BYTES} and at most one buffer more"
        );
        assert_eq!(start.elapsed(), Duration::ZERO, "ended by the byte bound");
    });
}

#[test]
fn a_read_error_ends_a_linger_without_an_error() {
    guarded(|| async {
        for kind in [ErrorKind::ConnectionReset, ErrorKind::TimedOut] {
            let (mut io, inner, mark) = lingering();
            inner.complete_shutdown();
            inner.deliver(8);
            inner.fail_read(kind);

            assert_closed(&shutdown_once(&mut io), &format!("{kind:?} on a read"));

            assert_eq!(inner.calls().read, 2, "{kind:?}: read up to the error");
            assert!(
                !mark.is_set(),
                "{kind:?} while lingering is not an eviction"
            );
        }
    });
}
