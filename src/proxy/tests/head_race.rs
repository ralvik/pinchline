// The race between the upstream's response head, the ejection of its upstream and the head
// deadline: the order of poll is the head, then the ejection, then the deadline, so a head that is
// ready wins over both and an ejection wins over a deadline that has already passed; and the head
// is dropped before `race_head` returns, so the upstream is reset before `forward` gives its
// answer. No socket: the head and the ejection are futures of their own and the deadline a `Sleep`
// on the paused clock.

use std::pin::{Pin, pin};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;

use crate::proxy::{HeadStop, race_head};
use crate::test_support::{poll_once, run_bounded};

/// Rounds of the race. `race_head` polls the head before the deadline, so one round decides;
/// the repetition guards a rewrite to an unbiased `select!`, which starts at a random branch and
/// would pass all of them only with probability 2^-64.
const ROUNDS: u32 = 64;

#[test]
fn a_ready_head_wins_over_an_expired_head_deadline() {
    run_bounded(|| async {
        for round in 0..ROUNDS {
            let mut deadline = pin!(tokio::time::sleep(Duration::from_millis(10)));
            tokio::time::advance(Duration::from_millis(20)).await;
            assert!(
                poll_once(deadline.as_mut()).is_ready(),
                "round {round}: precondition, the deadline has expired"
            );

            let mut ejected = pin!(std::future::pending::<()>());
            match race_head(
                || std::future::ready(round),
                ejected.as_mut(),
                deadline.as_mut(),
            )
            .await
            {
                Ok(head) => assert_eq!(head, round),
                Err(HeadStop::Timeout) => {
                    panic!("round {round}: an expired deadline beat a ready head")
                }
                Err(HeadStop::Ejected) => panic!("round {round}: a pending ejection fired"),
            }
        }
    });
}

// The order of poll is the upstream, then the ejection: a head that arrived in the same instant as
// the ejection is served, never terminated.
#[test]
fn a_ready_head_wins_over_a_ready_ejection() {
    run_bounded(|| async {
        for round in 0..ROUNDS {
            let mut deadline = pin!(tokio::time::sleep(Duration::from_secs(60)));
            let mut ejected = pin!(std::future::ready(()));

            match race_head(
                || std::future::ready(round),
                ejected.as_mut(),
                deadline.as_mut(),
            )
            .await
            {
                Ok(head) => assert_eq!(head, round),
                Err(HeadStop::Ejected) => panic!("round {round}: an ejection beat a ready head"),
                Err(HeadStop::Timeout) => panic!("round {round}: a far deadline fired"),
            }
        }
    });
}

// Then the ejection, then the deadline: an ejection and an expired deadline together are an
// ejection, so the client is told to retry and no `504` is blamed on the engine's silence.
#[test]
fn a_ready_ejection_wins_over_an_expired_head_deadline() {
    run_bounded(|| async {
        for round in 0..ROUNDS {
            let mut deadline = pin!(tokio::time::sleep(Duration::from_millis(10)));
            tokio::time::advance(Duration::from_millis(20)).await;
            let mut ejected = pin!(std::future::ready(()));

            let raced = race_head(
                std::future::pending::<()>,
                ejected.as_mut(),
                deadline.as_mut(),
            )
            .await;

            assert!(
                matches!(raced, Err(HeadStop::Ejected)),
                "round {round}: an expired deadline beat a ready ejection"
            );
        }
    });
}

/// A head future that raises `dropped` when it is dropped, standing in for the dispatch future
/// that owns the upstream socket.
struct WatchedHead<F> {
    inner: F,
    dropped: Arc<AtomicBool>,
}

impl<F: Future + Unpin> Future for WatchedHead<F> {
    type Output = F::Output;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<F::Output> {
        Pin::new(&mut self.inner).poll(cx)
    }
}

impl<F> Drop for WatchedHead<F> {
    fn drop(&mut self) {
        self.dropped.store(true, Ordering::SeqCst);
    }
}

// When `race_head` returns, the head future, and with it the upstream connection, is already
// dropped, both on the timeout arm and on a head that fails. `forward` gives the verdict only after
// the return, so the reset always precedes it. The head is built inside `race_head` from a closure:
// a head pinned outside it would outlive the return.
#[test]
fn select_drops_dispatch_before_the_timeout_arm() {
    run_bounded(|| async {
        let dropped = Arc::new(AtomicBool::new(false));
        let mut deadline = pin!(tokio::time::sleep(Duration::from_millis(10)));
        tokio::time::advance(Duration::from_millis(20)).await;
        let head = WatchedHead {
            inner: std::future::pending::<Result<(), ()>>(),
            dropped: Arc::clone(&dropped),
        };

        let mut ejected = pin!(std::future::pending::<()>());

        let raced = race_head(move || head, ejected.as_mut(), deadline.as_mut()).await;

        assert!(
            matches!(raced, Err(HeadStop::Timeout)),
            "the deadline fires"
        );
        assert!(
            dropped.load(Ordering::SeqCst),
            "timeout: the head is dropped before `race_head` returns"
        );

        let dropped = Arc::new(AtomicBool::new(false));
        let mut deadline = pin!(tokio::time::sleep(Duration::from_secs(60)));
        let head = WatchedHead {
            inner: std::future::ready(Err::<(), ()>(())),
            dropped: Arc::clone(&dropped),
        };

        let mut ejected = pin!(std::future::pending::<()>());

        let raced = race_head(move || head, ejected.as_mut(), deadline.as_mut()).await;

        assert!(matches!(raced, Ok(Err(()))), "the head fails first");
        assert!(
            dropped.load(Ordering::SeqCst),
            "error: the head is dropped before `race_head` returns"
        );

        let dropped = Arc::new(AtomicBool::new(false));
        let mut deadline = pin!(tokio::time::sleep(Duration::from_secs(60)));
        let head = WatchedHead {
            inner: std::future::pending::<Result<(), ()>>(),
            dropped: Arc::clone(&dropped),
        };
        let mut ejected = pin!(std::future::ready(()));

        let raced = race_head(move || head, ejected.as_mut(), deadline.as_mut()).await;

        assert!(
            matches!(raced, Err(HeadStop::Ejected)),
            "the ejection fires"
        );
        assert!(
            dropped.load(Ordering::SeqCst),
            "ejection: the head is dropped before `race_head` returns"
        );
    });
}
