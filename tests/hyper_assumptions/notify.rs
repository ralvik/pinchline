//! Regression guards for what the proxy assumes of tokio's `Notify`: `wait_ejected` creates
//! `Notify::notified()` before loading `ejection_epoch`, without calling `enable()`, relying on
//! `notified()` snapshotting `notify_waiters_calls` (`Acquire`) on construction and on `ejected`
//! calling only `notify_waiters()` (never `notify_one()`).
//!
//! Read in tokio `sync/notify.rs` (`notified`, `inner_notify_waiters`, `poll_notified`).

use std::pin::{Pin, pin};
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use tokio::sync::Notify;

fn poll_once<F: Future>(future: Pin<&mut F>) -> Poll<F::Output> {
    future.poll(&mut Context::from_waker(Waker::noop()))
}

// In tokio (`sync/notify.rs`), a `Notified` created before `notify_waiters()`, never polled and
// never `enable()`d, resolves on its first poll; one created after stays pending because
// `notify_waiters()` leaves no stored permit behind.
#[test]
fn unpolled_notified_without_enable_is_woken_by_notify_waiters() {
    let notify = Notify::new();
    let mut created_before = pin!(notify.notified());

    notify.notify_waiters();
    let mut created_after = pin!(notify.notified());

    assert!(
        poll_once(created_before.as_mut()).is_ready(),
        "a Notified constructed before notify_waiters() must resolve without prior poll or enable()"
    );
    assert!(
        poll_once(created_after.as_mut()).is_pending(),
        "notify_waiters() must not leave a permit for futures constructed afterwards"
    );
}

// The owned form used by the request shutdown listener (`Arc<Notify>::notified_owned`): the same
// snapshot of `notify_waiters_calls` on construction, so a listener created before the
// announcement resolves on its first poll with no `enable()`, and one created after it stays
// pending.
#[test]
fn owned_notified_without_enable_is_woken_by_notify_waiters() {
    let notify = Arc::new(Notify::new());
    let mut created_before = pin!(Arc::clone(&notify).notified_owned());

    notify.notify_waiters();
    let mut created_after = pin!(Arc::clone(&notify).notified_owned());

    assert!(
        poll_once(created_before.as_mut()).is_ready(),
        "an OwnedNotified constructed before notify_waiters() must resolve without prior poll or enable()"
    );
    assert!(
        poll_once(created_after.as_mut()).is_pending(),
        "notify_waiters() must not leave a permit for listeners constructed afterwards"
    );
}
