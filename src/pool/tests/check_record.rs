//! What `Upstream::record_check` does with the result of a check: the events it applies, the
//! counters it moves and the waiters it wakes.
//!
//! No socket and no runtime: a check is the three values `record_check` takes, and a waiter is a
//! `Notified` polled by hand. The `picked_at` of a check says whether it began before the
//! ejection that opened a probation, which is what makes it stale.

use std::pin::pin;

use super::{
    WakeCount, apply, eject, eject_silent, into_locked_probation, poll_with, pool, upstream, word,
};
use crate::pool::check::CheckKind;
use crate::pool::health::PickedAt;
use crate::pool::{CheckOutcome, CheckResult, InconclusiveTransition, Reason, State, Upstream};
use crate::upstream::ConnectError;

/// A check taken now: acquired at the last ejection the word shows.
fn fresh(upstream: &Upstream) -> PickedAt {
    upstream.status().picked_at()
}

/// A single upstream, Healthy, that never made progress.
fn one() -> crate::pool::Pool {
    pool(1, 4, 0, "2s")
}

// A check that cannot connect sets the latch whatever the state it fails from, and the reason is
// `check` in both. A check that failed any other way does not.
#[test]
fn a_check_that_cannot_connect_sets_the_latch() {
    for kind in [CheckKind::Canary, CheckKind::Http] {
        // From Healthy: the third failed check ejects, and it could not connect.
        let pool = one();
        let only = upstream(&pool, 0);
        for _ in 0..3 {
            only.record_check(
                kind,
                CheckOutcome::Connect(ConnectError::Connect),
                fresh(only),
            );
        }
        assert_eq!(only.state(), State::Ejected, "{kind:?}");
        assert_eq!(only.ejections(Reason::Check), 1, "{kind:?}");
        assert!(word(only).connect_ejected, "{kind:?}: Healthy -> Ejected");
        assert_eq!(word(only).connect, 0, "the series of requests is not moved");

        // From Probation, after an ejection that left the latch clear: one failure is enough.
        let pool = one();
        let only = upstream(&pool, 0);
        eject_silent(only);
        into_locked_probation(only);
        only.record_check(
            kind,
            CheckOutcome::Connect(ConnectError::Connect),
            fresh(only),
        );
        assert_eq!(only.state(), State::Ejected, "{kind:?}");
        assert_eq!(only.ejections(Reason::Check), 1, "{kind:?}");
        assert!(word(only).connect_ejected, "{kind:?}: Probation -> Ejected");

        // A check that connected and then failed leaves the latch as it was: clear.
        let pool = one();
        let only = upstream(&pool, 0);
        eject_silent(only);
        into_locked_probation(only);
        only.record_check(kind, CheckOutcome::Failed, fresh(only));
        assert_eq!(only.state(), State::Ejected, "{kind:?}");
        assert!(
            !word(only).connect_ejected,
            "{kind:?}: failed after connecting"
        );
    }
}

// Every connect error of a check is counted in the connect-error metric and the check's own result,
// and none of them moves the `connect` series of the word, nor does a pass reset it. Only `Connect`
// is a failure of the check; the local ones are inconclusive.
#[test]
fn every_check_connect_error_is_counted_and_moves_no_connect_series() {
    for kind in [CheckKind::Canary, CheckKind::Http] {
        let pool = one();
        let only = upstream(&pool, 0);
        apply(only, crate::pool::Event::ConnectFailed(None));
        assert_eq!(
            word(only).connect,
            1,
            "a request's failure, to be left alone"
        );

        let expected = [
            (ConnectError::Connect, CheckResult::Fail),
            (ConnectError::ConnectLocal, CheckResult::Inconclusive),
            (ConnectError::LookupShed, CheckResult::Inconclusive),
        ];
        let mut errors = 0;
        for (error, result) in expected {
            let before = only.health_checks(result);
            only.record_check(kind, CheckOutcome::Connect(error), fresh(only));
            errors += 1;
            assert_eq!(only.connect_errors(), errors, "{kind:?} {error:?}: counted");
            assert_eq!(
                only.health_checks(result),
                before + 1,
                "{kind:?} {error:?}: counted as {result:?}"
            );
            assert_eq!(
                word(only).connect,
                1,
                "{kind:?} {error:?}: no `connect` move"
            );
        }
        assert_eq!(
            only.state(),
            State::Healthy,
            "one failed check does not eject"
        );
        assert_eq!(
            word(only).check,
            1,
            "only the remote failure counts toward `check`"
        );

        // A pass connected, and says nothing about the series of requests either.
        only.record_check(kind, CheckOutcome::Passed, fresh(only));
        assert_eq!(
            word(only).connect,
            1,
            "{kind:?}: a check never resets `connect`"
        );
        assert_eq!(only.connect_errors(), 3, "{kind:?}: and a pass is no error");
        assert_eq!(only.ejections(Reason::Connect), 0);
    }
}

// The metric counts every check by its result, one each.
#[test]
fn every_outcome_is_counted_by_its_result() {
    let pool = one();
    let only = upstream(&pool, 0);
    let count = |result| only.health_checks(result);

    only.record_check(CheckKind::Http, CheckOutcome::Passed, fresh(only));
    only.record_check(CheckKind::Canary, CheckOutcome::Passed, fresh(only));
    only.record_check(CheckKind::Http, CheckOutcome::Failed, fresh(only));
    only.record_check(CheckKind::Canary, CheckOutcome::Inconclusive, fresh(only));
    only.record_check(CheckKind::Http, CheckOutcome::Inconclusive, fresh(only));
    only.record_check(CheckKind::Http, CheckOutcome::Inconclusive, fresh(only));

    assert_eq!(count(CheckResult::Ok), 2);
    assert_eq!(count(CheckResult::Fail), 1);
    assert_eq!(count(CheckResult::Inconclusive), 3);
}

// An `http` pass is not progress. It clears `check` and nothing else, so `silent` stays and
// `last_progress` stays *never*; a canary pass is progress and clears both.
#[test]
fn an_http_pass_is_not_progress() {
    let pool = one();
    let only = upstream(&pool, 0);
    apply(only, crate::pool::Event::Failed(None));
    only.record_check(CheckKind::Http, CheckOutcome::Failed, fresh(only));
    assert_eq!((word(only).silent, word(only).check), (1, 1));

    only.record_check(CheckKind::Http, CheckOutcome::Passed, fresh(only));

    assert_eq!(word(only).check, 0, "it clears `check`");
    assert_eq!(word(only).silent, 1, "it does not touch `silent`");
    assert_eq!(only.last_progress_ms(), None, "it is not progress");
    assert_eq!(only.state(), State::Healthy);

    only.record_check(CheckKind::Canary, CheckOutcome::Passed, fresh(only));

    assert_eq!(word(only).silent, 0, "a canary pass is progress");
    assert!(only.last_progress_ms().is_some());
}

// A canary pass updates `last_progress`, which suspicion and `no_progress` read, but a pass of an
// `http` check or a failure never does.
#[test]
fn only_a_canary_pass_writes_last_progress() {
    for outcome in [
        CheckOutcome::Failed,
        CheckOutcome::Inconclusive,
        CheckOutcome::Connect(ConnectError::Connect),
        CheckOutcome::Connect(ConnectError::ConnectLocal),
        CheckOutcome::Connect(ConnectError::LookupShed),
    ] {
        let pool = one();
        let only = upstream(&pool, 0);
        only.record_check(CheckKind::Canary, outcome, fresh(only));
        assert_eq!(only.last_progress_ms(), None, "{outcome:?}");
    }
}

// A local connect error of an `http` check is inconclusive, and in probation that unlocks the trial
// so that the request is the proof; the upstream is not restored.
#[test]
fn a_local_connect_error_of_an_http_check_unlocks_the_trial() {
    for error in [ConnectError::ConnectLocal, ConnectError::LookupShed] {
        let pool = one();
        let only = upstream(&pool, 0);
        eject(only);
        into_locked_probation(only);

        let transition =
            only.record_check(CheckKind::Http, CheckOutcome::Connect(error), fresh(only));

        assert_eq!(word(only).state, State::Probation, "{error:?}");
        assert!(word(only).unlocked, "{error:?}: the trial is free");
        assert!(!word(only).trial, "{error:?}: and nobody took it");
        assert_eq!(only.connect_errors(), 1, "{error:?}");
        assert_eq!(
            only.health_checks(CheckResult::Inconclusive),
            1,
            "{error:?}"
        );
        assert_eq!(
            transition,
            Some(InconclusiveTransition::Entered),
            "{error:?}: the result became inconclusive"
        );
        assert_eq!(only.ejections(Reason::Check), 0, "never an ejection");
    }
}

// The pass of an `http` check in probation unlocks the trial and wakes the queue, so the waiting
// request that may take it does so now and not at the next release.
#[test]
fn an_http_pass_in_probation_wakes_the_queue() {
    let pool = one();
    let only = upstream(&pool, 0);
    eject(only);
    into_locked_probation(only);
    let (woken, waker) = WakeCount::waker();
    let mut waiting = pin!(pool.state.queue.notified());
    assert!(poll_with(waiting.as_mut(), &waker).is_pending());

    only.record_check(CheckKind::Http, CheckOutcome::Passed, fresh(only));

    assert_eq!(woken.get(), 1, "the waiter of the queue was woken");
    assert!(word(only).unlocked);
    assert_eq!(
        word(only).state,
        State::Probation,
        "not restored: no progress"
    );
    assert_eq!(only.last_progress_ms(), None);
}

// The same for an inconclusive canary, which gives no proof and so hands the proof to a trial.
#[test]
fn an_inconclusive_canary_in_probation_wakes_the_queue() {
    let pool = one();
    let only = upstream(&pool, 0);
    eject(only);
    into_locked_probation(only);
    let (woken, waker) = WakeCount::waker();
    let mut waiting = pin!(pool.state.queue.notified());
    assert!(poll_with(waiting.as_mut(), &waker).is_pending());

    only.record_check(CheckKind::Canary, CheckOutcome::Inconclusive, fresh(only));

    assert_eq!(woken.get(), 1);
    assert!(word(only).unlocked);
    assert_eq!(word(only).state, State::Probation);
}

// A result that does not unlock anything wakes nobody: a failed check in Healthy, and the repeat of
// an unlock already done.
#[test]
fn a_check_that_changes_nothing_wakes_nobody() {
    let pool = one();
    let only = upstream(&pool, 0);
    let (woken, waker) = WakeCount::waker();
    let mut waiting = pin!(pool.state.queue.notified());
    assert!(poll_with(waiting.as_mut(), &waker).is_pending());
    only.record_check(CheckKind::Http, CheckOutcome::Failed, fresh(only));
    only.record_check(CheckKind::Http, CheckOutcome::Passed, fresh(only));
    only.record_check(CheckKind::Canary, CheckOutcome::Inconclusive, fresh(only));
    assert_eq!(woken.get(), 0, "a Healthy upstream has no trial to unlock");

    eject(only);
    let before = woken.get();
    only.record_check(CheckKind::Http, CheckOutcome::Passed, fresh(only));
    assert_eq!(
        woken.get(),
        before,
        "an Ejected upstream is not in probation, and a pass changes nothing"
    );
}

// A check that began before the ejection that opened the round cannot fail it.
#[test]
fn a_stale_check_failure_does_not_fail_the_round() {
    for kind in [CheckKind::Canary, CheckKind::Http] {
        for outcome in [
            CheckOutcome::Failed,
            CheckOutcome::Connect(ConnectError::Connect),
        ] {
            let pool = one();
            let only = upstream(&pool, 0);
            let before_the_ejection = fresh(only);
            assert_eq!(before_the_ejection, PickedAt::NEVER);
            eject(only);
            into_locked_probation(only);

            only.record_check(kind, outcome, before_the_ejection);

            assert_eq!(only.state(), State::Probation, "{kind:?} {outcome:?}");
            assert_eq!(only.ejections(Reason::Check), 0, "{kind:?} {outcome:?}");

            // The control: a check of the round does fail it.
            only.record_check(kind, outcome, fresh(only));
            assert_eq!(only.state(), State::Ejected, "{kind:?} {outcome:?}");
            assert_eq!(only.ejections(Reason::Check), 1, "{kind:?} {outcome:?}");
        }
    }
}

// Nor can it unlock the trial, whether it passed or was inconclusive, and a stale check wakes
// nobody.
#[test]
fn a_stale_check_never_unlocks_the_trial() {
    for (kind, outcome) in [
        (CheckKind::Http, CheckOutcome::Passed),
        (CheckKind::Http, CheckOutcome::Inconclusive),
        (CheckKind::Canary, CheckOutcome::Inconclusive),
        (
            CheckKind::Http,
            CheckOutcome::Connect(ConnectError::ConnectLocal),
        ),
        (
            CheckKind::Canary,
            CheckOutcome::Connect(ConnectError::LookupShed),
        ),
    ] {
        let pool = one();
        let only = upstream(&pool, 0);
        let before_the_ejection = fresh(only);
        eject(only);
        into_locked_probation(only);
        let (woken, waker) = WakeCount::waker();
        let mut waiting = pin!(pool.state.queue.notified());
        assert!(poll_with(waiting.as_mut(), &waker).is_pending());

        only.record_check(kind, outcome, before_the_ejection);

        assert!(!word(only).unlocked, "{kind:?} {outcome:?}");
        assert_eq!(woken.get(), 0, "{kind:?} {outcome:?}: nobody to wake");

        // The control: a check of the round does unlock it.
        only.record_check(kind, outcome, fresh(only));
        assert!(word(only).unlocked, "{kind:?} {outcome:?}");
    }
}

// A stale check still counts on a Healthy upstream, where there is no round to decide.
#[test]
fn a_stale_check_counts_on_a_healthy_upstream() {
    let pool = one();
    let only = upstream(&pool, 0);
    let before_the_ejection = fresh(only);
    eject(only);
    only.promote_for_test(u64::MAX, false);
    apply(
        only,
        crate::pool::Event::Progress(only.status().picked_at()),
    );
    assert_eq!(only.state(), State::Healthy, "recovered by a pass");

    only.record_check(CheckKind::Http, CheckOutcome::Failed, before_the_ejection);

    assert_eq!(
        word(only).check,
        1,
        "counted like any failed check of a Healthy upstream"
    );
}

// `Entered` on the first inconclusive result of an upstream, nothing while it stays so, `Cleared`
// on the first conclusive one after it. The caller logs on the transition only.
#[test]
fn the_inconclusive_transition_is_reported_once_each_way() {
    let pool = one();
    let only = upstream(&pool, 0);
    let record = |outcome| only.record_check(CheckKind::Http, outcome, fresh(only));

    assert_eq!(
        record(CheckOutcome::Passed),
        None,
        "conclusive stays conclusive"
    );
    assert_eq!(
        record(CheckOutcome::Inconclusive),
        Some(InconclusiveTransition::Entered)
    );
    assert_eq!(
        record(CheckOutcome::Inconclusive),
        None,
        "still inconclusive"
    );
    assert_eq!(
        record(CheckOutcome::Connect(ConnectError::ConnectLocal)),
        None,
        "a local error is inconclusive too"
    );
    assert_eq!(
        record(CheckOutcome::Failed),
        Some(InconclusiveTransition::Cleared),
        "a failure is conclusive"
    );
    assert_eq!(record(CheckOutcome::Failed), None);
    assert_eq!(
        record(CheckOutcome::Inconclusive),
        Some(InconclusiveTransition::Entered)
    );
    assert_eq!(
        record(CheckOutcome::Passed),
        Some(InconclusiveTransition::Cleared)
    );
}
