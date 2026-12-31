//! The ejection that ends requests waiting on their upstream: which ejections move the epoch and
//! wake `Slot::ejected`, and the race between a pick and such an ejection.
//!
//! No socket and no wait: a request waiting for a response head or a first data chunk is a slot
//! whose `ejected()` future is polled by hand, and the failures that eject are reported by other
//! slots of the same upstream. The failure that completes the series decides: a `5xx` head is
//! `Failure::ServerError`, a closure or an expiry is `Failure::Broken`. Nothing here depends on the
//! clock: an upstream that never made progress is silent for ever.

use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::Poll;

use super::{
    WakeCount, apply, eject, mode, on, poll_once, poll_with, pool, take_on, upstream, word,
};
use crate::pool::check::CheckKind;
use crate::pool::{CheckOutcome, Claim, Event, Failure, Reason, Slot, State};
use crate::test_support::run_bounded;

/// Reports `failures`, one per slot, in order.
fn report(slots: Vec<Slot>, failures: [Failure; 3]) {
    for (mut slot, failure) in slots.into_iter().zip(failures) {
        slot.record_failure(failure);
    }
}

/// A request waiting on the first upstream of a pool of two, and three other requests on it that
/// fail with `failures`, in order. Returns whether the first upstream is Ejected and whether the
/// waiter was told to stop.
///
/// The second upstream stays Healthy, so the pool keeps a Healthy upstream after the ejection,
/// which is one of the conditions for ending the requests that wait.
fn fail_series(failures: [Failure; 3]) -> (bool, bool) {
    let pool = pool(2, 8, 0, "2s");
    let first = upstream(&pool, 0);
    let waiter = take_on(&pool, 0);
    let mut waiting = pin!(waiter.ejected());
    assert!(
        poll_once(waiting.as_mut()).is_pending(),
        "nothing ejected yet"
    );
    let failing: Vec<Slot> = (0..3).map(|_| take_on(&pool, 0)).collect();

    report(failing, failures);

    let ejected = first.state() == State::Ejected;
    if ejected {
        assert_eq!(
            first.ejections(Reason::NoProgress),
            1,
            "ejected once, by no_progress"
        );
        assert_eq!(mode(&pool).0, 1, "the other upstream is still Healthy");
    }
    (ejected, poll_once(waiting.as_mut()).is_ready())
}

// The ejection by `no_progress` that ends in a closure or an expiry ends the requests waiting on
// the upstream, whatever the two failures before it were.
#[test]
fn a_broken_third_failure_terminates_whatever_the_first_two_were() {
    run_bounded(|| async {
        for failures in [
            [Failure::Broken, Failure::Broken, Failure::Broken],
            [Failure::ServerError, Failure::ServerError, Failure::Broken],
            [Failure::ServerError, Failure::Broken, Failure::Broken],
        ] {
            let (ejected, terminated) = fail_series(failures);
            assert!(ejected, "{failures:?}: three silent failures eject");
            assert!(
                terminated,
                "{failures:?}: the waiter is told its upstream is gone"
            );
        }
    });
}

// A series that ends with a `5xx` head ejects the upstream, so it leaves the rotation, but
// terminates nobody: an engine that answers is not hung, and the requests waiting on it may be
// about to complete.
#[test]
fn a_5xx_head_ejects_without_terminating_the_waiters() {
    run_bounded(|| async {
        for failures in [
            [Failure::Broken, Failure::Broken, Failure::ServerError],
            [
                Failure::ServerError,
                Failure::ServerError,
                Failure::ServerError,
            ],
        ] {
            let (ejected, terminated) = fail_series(failures);
            assert!(ejected, "{failures:?}: the upstream leaves the rotation");
            assert!(
                !terminated,
                "{failures:?}: the epoch stays and `ejected()` stays pending"
            );
        }
    });
}

// The ejection of the last Healthy upstream terminates nobody, because the client's retry would
// have nowhere better to land; the pool is fail-static instead.
#[test]
fn ejecting_the_last_healthy_upstream_terminates_nobody() {
    run_bounded(|| async {
        let pool = pool(2, 8, 0, "2s");
        let (first, second) = (upstream(&pool, 0), upstream(&pool, 1));
        let waiter = take_on(&pool, 0);
        let failing: Vec<Slot> = (0..3).map(|_| take_on(&pool, 0)).collect();
        eject(second);
        assert_eq!(
            mode(&pool).0,
            1,
            "the first upstream is the last Healthy one"
        );
        let mut waiting = pin!(waiter.ejected());
        assert!(poll_once(waiting.as_mut()).is_pending());

        report(failing, [Failure::Broken; 3]);

        assert_eq!(first.state(), State::Ejected, "ejected all the same");
        assert_eq!(first.ejections(Reason::NoProgress), 1);
        assert_eq!(mode(&pool).0, 0, "the pool is fail-static");
        assert!(pool.state.fail_static());
        assert!(
            poll_once(waiting.as_mut()).is_pending(),
            "the waiter stays: fail-static keeps serving on this upstream"
        );
    });
}

// Only a `no_progress` ejection moves the epoch. A `connect` ejection needs nothing (its
// connections fail by themselves), a failed trial is the verdict of the probation, and a `check`
// ejection may be a canary queued behind a healthy engine's own work.
#[test]
fn only_no_progress_ejections_move_the_epoch() {
    run_bounded(|| async {
        // Connect: three remote connect failures.
        let pool = pool(2, 8, 0, "2s");
        let first = upstream(&pool, 0);
        let waiter = take_on(&pool, 0);
        let mut waiting = pin!(waiter.ejected());
        assert!(poll_once(waiting.as_mut()).is_pending());
        eject(first);
        assert_eq!(first.ejections(Reason::Connect), 1);
        assert_eq!(mode(&pool).0, 1, "the pool still has a Healthy upstream");
        assert!(
            poll_once(waiting.as_mut()).is_pending(),
            "connect: nothing to terminate"
        );

        // Trial: the upstream is promoted, the trial slot fails with a closure, the strongest
        // failure there is.
        first.promote_for_test(u64::MAX, true);
        assert_eq!(first.state(), State::Probation);
        let mut trial = take_on(&pool, 0);
        assert!(
            trial.trial.is_some(),
            "the free trial goes to the first pick"
        );
        trial.record_failure(Failure::Broken);
        assert_eq!(first.state(), State::Ejected);
        assert_eq!(first.ejections(Reason::Trial), 1);
        assert!(
            poll_once(waiting.as_mut()).is_pending(),
            "trial: the proof of the round failed, nobody waits on that"
        );
        assert!(
            poll_once(pin!(trial.ejected()).as_mut()).is_pending(),
            "and the trial slot itself is not told to stop either"
        );

        // Check: three failed canaries eject a pool of its own, with a request waiting on it.
        let pool_of_two = super::pool(2, 8, 0, "2s");
        let checked = upstream(&pool_of_two, 0);
        let waiter = take_on(&pool_of_two, 0);
        let mut waiting = pin!(waiter.ejected());
        assert!(poll_once(waiting.as_mut()).is_pending());
        for _ in 0..3 {
            checked.record_check(
                CheckKind::Canary,
                CheckOutcome::Failed,
                checked.status().picked_at(),
            );
        }
        assert_eq!(checked.state(), State::Ejected);
        assert_eq!(checked.ejections(Reason::Check), 1);
        assert_eq!(
            mode(&pool_of_two).0,
            1,
            "the pool still has a Healthy upstream"
        );
        assert!(
            poll_once(waiting.as_mut()).is_pending(),
            "check: a canary may have queued behind the engine's own work, nobody is terminated"
        );

        // No progress: the control, on a pool of its own.
        let (ejected, terminated) = fail_series([Failure::Broken; 3]);
        assert!(
            ejected && terminated,
            "no_progress with a closure moves the epoch"
        );
    });
}

// A request waiting on an upstream and a request that takes its slot after the ejection are
// different things: only the first is told to stop. A slot picked after the ejection and the
// recovery that follows it sees the epoch as it is.
#[test]
fn a_slot_taken_after_the_ejection_is_not_terminated_by_it() {
    run_bounded(|| async {
        let pool = pool(2, 8, 0, "2s");
        let first = upstream(&pool, 0);
        let failing: Vec<Slot> = (0..3).map(|_| take_on(&pool, 0)).collect();
        report(failing, [Failure::Broken; 3]);
        assert_eq!(first.state(), State::Ejected);

        // Back to Healthy by the clock and a pass, as a recovery would.
        first.promote_for_test(u64::MAX, true);
        apply(first, Event::Progress(first.status().picked_at()));
        assert_eq!(first.state(), State::Healthy);
        let later = take_on(&pool, 0);

        let mut waiting = pin!(later.ejected());
        assert!(
            poll_once(waiting.as_mut()).is_pending(),
            "an ejection of the past does not end a request that started after it"
        );
    });
}

// The future is not woken by anything but a real ejection, and a wake-up that is not one (a
// `notify_waiters` of an earlier ejection, delivered late, after the upstream has recovered) finds
// the epoch where the slot left it and goes back to sleep: it loops. Without the loop a healthy
// request would be terminated by a stale wake-up.
#[test]
fn ejected_ignores_spurious_wakeup_when_epoch_is_unchanged() {
    run_bounded(|| async {
        let pool = pool(2, 8, 0, "2s");
        let first = upstream(&pool, 0);
        let waiter = take_on(&pool, 0);
        let failing: Vec<Slot> = (0..3).map(|_| take_on(&pool, 0)).collect();
        let (woken, waker) = WakeCount::waker();
        let mut waiting = pin!(waiter.ejected());
        assert!(poll_with(waiting.as_mut(), &waker).is_pending());

        first.ejected.notify_waiters();

        assert_eq!(
            woken.get(),
            1,
            "the notification reached the waiting future"
        );
        assert!(
            poll_with(waiting.as_mut(), &waker).is_pending(),
            "the epoch has not moved: the wake-up is spurious and the future waits again"
        );
        assert_eq!(first.state(), State::Healthy);

        report(failing, [Failure::Broken; 3]);

        assert_eq!(
            woken.get(),
            2,
            "it registered again, so the real ejection wakes it"
        );
        assert!(
            matches!(poll_with(waiting.as_mut(), &waker), Poll::Ready(())),
            "and now the epoch has moved"
        );
    });
}

// A light request holds no `Slot` and never listens: its fixed 10 s already bounds its wait.
// `Claim::ejected` is pending for it for ever, and ready only for a slot.
#[test]
fn only_a_slot_claim_ends_on_an_ejection() {
    run_bounded(|| async {
        let pool = pool(2, 8, 0, "2s");
        let first = upstream(&pool, 0);
        let light = pool
            .pick_light_excluding(upstream(&pool, 1))
            .expect("the first upstream has a light unit");
        let light = Claim::Light(light);
        let waiter = Claim::Slot(take_on(&pool, 0));
        let mut waiting_light = pin!(light.ejected());
        let mut waiting_slot = pin!(waiter.ejected());
        assert!(poll_once(waiting_light.as_mut()).is_pending());
        assert!(poll_once(waiting_slot.as_mut()).is_pending());
        let failing: Vec<Slot> = (0..3).map(|_| take_on(&pool, 0)).collect();

        report(failing, [Failure::Broken; 3]);
        first.ejected.notify_waiters();

        assert!(
            poll_once(waiting_slot.as_mut()).is_ready(),
            "the slot claim is told to stop"
        );
        assert!(
            poll_once(waiting_light.as_mut()).is_pending(),
            "the light claim is not, even after a notification"
        );
    });
}

// A pick that races a `no_progress` ejection of the upstream it chose is either aborted (it kept
// the epoch from before, so `ejected()` fires at once) or rejected (it read the word after the
// ejection and went to another upstream). Never kept on the ejected upstream with an epoch that has
// already moved: its request would hang for ever.
//
// The ejection is committed from `before_health_recheck`, after the pick loaded the epoch and
// before it reads the word again.
#[test]
fn a_pick_racing_a_no_progress_ejection_is_aborted_or_rejected() {
    run_bounded(|| async {
        let pool = pool(2, 8, 0, "2s");
        let (first, second) = (upstream(&pool, 0), upstream(&pool, 1));
        let failing: Vec<Slot> = (0..3).map(|_| take_on(&pool, 0)).collect();
        // The second upstream is busier, so the pick chooses the first.
        let _busy: Vec<Slot> = (0..4).map(|_| take_on(&pool, 1)).collect();
        let ran = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&ran);
        pool.state.before_health_recheck(move || {
            flag.store(true, Ordering::SeqCst);
            report(failing, [Failure::Broken; 3]);
        });

        let picked = pool.admit_slot().await.expect("an upstream has room");

        assert!(
            ran.load(Ordering::SeqCst),
            "the pick went through the recheck of the first upstream"
        );
        assert_eq!(first.state(), State::Ejected, "the race did eject it");
        assert_eq!(first.ejections(Reason::NoProgress), 1);
        let mut waiting = pin!(picked.ejected());
        if on(&picked, first) {
            assert!(
                poll_once(waiting.as_mut()).is_ready(),
                "aborted: the slot kept the epoch of before the ejection"
            );
        } else {
            assert!(
                on(&picked, second),
                "rejected: the pick went on to the other upstream"
            );
            assert!(
                poll_once(waiting.as_mut()).is_pending(),
                "and it is healthy there"
            );
            assert_eq!(first.in_flight(), 0, "the rejected slot was given back");
        }
    });
}

// The same race when the pick took a probation upstream for its trial, and the ejection lands
// before `TakeTrial`: the upstream is restored and ejected again in the window, so the `TakeTrial`
// fails on an Ejected word. In normal mode the slot is given back and the pick starts again; it is
// never kept on the ejected upstream with the epoch of after the ejection.
#[test]
fn a_failed_take_trial_rechecks_health_in_normal_mode() {
    run_bounded(|| async {
        let pool = pool(2, 8, 0, "2s");
        let (first, second) = (upstream(&pool, 0), upstream(&pool, 1));
        let failing: Vec<Slot> = (0..3).map(|_| take_on(&pool, 0)).collect();
        let _busy: Vec<Slot> = (0..4).map(|_| take_on(&pool, 1)).collect();
        eject(first);
        first.promote_for_test(u64::MAX, true);
        assert_eq!(first.state(), State::Probation, "the trial is free");
        assert_eq!(
            mode(&pool).0,
            1,
            "normal mode: the second upstream is Healthy"
        );
        let ran = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&ran);
        let restored = Arc::clone(first);
        pool.state.before_health_recheck(move || {
            flag.store(true, Ordering::SeqCst);
            // The pass that restores it, then three silent failures that eject it again.
            apply(&restored, Event::Progress(restored.status().picked_at()));
            report(failing, [Failure::Broken; 3]);
        });

        let picked = pool.admit_slot().await.expect("an upstream has room");

        assert!(
            ran.load(Ordering::SeqCst),
            "the pick went through the recheck before its `TakeTrial`"
        );
        assert_eq!(first.state(), State::Ejected);
        assert_eq!(first.ejections(Reason::NoProgress), 1);
        assert!(
            !word(first).trial,
            "nobody holds the trial of an Ejected word"
        );
        let mut waiting = pin!(picked.ejected());
        if on(&picked, first) {
            assert!(
                poll_once(waiting.as_mut()).is_ready(),
                "aborted: the slot kept the epoch of before the ejection"
            );
        } else {
            assert!(
                on(&picked, second),
                "rechecked and sent to the Healthy upstream"
            );
            assert_eq!(picked.trial, None);
            assert!(poll_once(waiting.as_mut()).is_pending());
            assert_eq!(first.in_flight(), 0, "the rejected slot was given back");
        }
    });
}

// The recheck of the word after the epoch is what keeps a pick off an upstream ejected in the
// window, even when the ejection does not move the epoch. A `connect` ejection leaves the epoch
// where the slot loaded it, so `ejected()` could never fire for a slot kept on that upstream: only
// the recheck sends the pick to the other one.
#[test]
fn a_pick_racing_a_connect_ejection_is_rejected_by_the_recheck() {
    run_bounded(|| async {
        let pool = pool(2, 8, 0, "2s");
        let (first, second) = (upstream(&pool, 0), upstream(&pool, 1));
        // The second upstream is busier, so the pick chooses the first.
        let _busy: Vec<Slot> = (0..4).map(|_| take_on(&pool, 1)).collect();
        let epoch = first.ejection_epoch.load(Ordering::Acquire);
        let ran = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&ran);
        let racing = Arc::clone(first);
        pool.state.before_health_recheck(move || {
            flag.store(true, Ordering::SeqCst);
            eject(&racing);
        });

        let picked = pool.admit_slot().await.expect("an upstream has room");

        assert!(
            ran.load(Ordering::SeqCst),
            "the pick went through the recheck of the first upstream"
        );
        assert_eq!(first.state(), State::Ejected, "the race did eject it");
        assert_eq!(first.ejections(Reason::Connect), 1);
        assert_eq!(first.ejections(Reason::NoProgress), 0);
        assert_eq!(
            first.ejection_epoch.load(Ordering::Acquire),
            epoch,
            "a connect ejection does not move the epoch"
        );
        assert!(
            on(&picked, second),
            "the recheck sent the pick to the other upstream"
        );
        assert!(!on(&picked, first));
        assert_eq!(first.in_flight(), 0, "the rejected slot was given back");
        assert!(
            poll_once(pin!(picked.ejected()).as_mut()).is_pending(),
            "and it is healthy there"
        );
    });
}
