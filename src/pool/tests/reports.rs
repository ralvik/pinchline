//! What a `Slot` reports to the health word of its upstream, seen through a real pool on a paused
//! clock: pre-ejection progress and the latch, the 250 ms throttle, the separate failure report,
//! the unlock of a promotion by the mode of the pool, and when a released slot wakes a waiter.
//!
//! The ordering of `picked_at` and the table of `step` are in `health_word`; here the pieces are
//! joined by the pool.

use std::pin::pin;
use std::sync::{Arc, Mutex};
use std::task::Poll;

use tokio::time::{Instant, advance};

use super::{
    WakeCount, admitted, apply, eject, into_probation, mode, ms, poll_with, pool, pool_from,
    pools_on_parts,
};
use super::{upstream, word};
use crate::pool::health::since;
use crate::pool::{CheckOutcome, Event, Failure, Pool, Reason, State, Upstream};
use crate::test_support::run_bounded;
use crate::upstream::ConnectError;

/// Milliseconds from the base instant of `upstream` to now, as its health word counts them.
fn now_ms(upstream: &Upstream) -> u64 {
    since(upstream.base, Instant::now())
}

// A `Slot` taken before a connect ejection feeds the clock of progress and nothing else.
#[test]
fn pre_ejection_progress_updates_the_clock_but_not_the_state() {
    run_bounded(|| async {
        let pool = pool(1, 4, 0, "2s");
        let only = upstream(&pool, 0);
        let mut before = admitted(&pool).await;
        assert_eq!(only.last_progress_ms(), None, "no progress yet");
        advance(ms(2_000)).await;
        eject(only);
        assert!(
            word(only).connect_ejected,
            "three connect failures set the latch"
        );
        advance(ms(1_500)).await;

        before.record_progress();

        assert_eq!(
            only.state(),
            State::Ejected,
            "the pre-ejection slot restores nothing"
        );
        assert_eq!(
            only.last_progress_ms(),
            Some(now_ms(only)),
            "but the engine did generate: the clock of progress moves"
        );
        assert_eq!(mode(&pool), (0, 1), "the pool stays fail-static");
    });
}

// In every round of the probation, and after every re-ejection, a slot older than the ejection that
// opened the round updates the clock and leaves the state alone.
#[test]
fn pre_ejection_progress_never_restores_across_probation_rounds() {
    run_bounded(|| async {
        let pool = pool(1, 8, 0, "2s");
        let only = upstream(&pool, 0);
        let mut pre = [
            admitted(&pool).await,
            admitted(&pool).await,
            admitted(&pool).await,
        ];
        eject(only);

        // Round 1: a slot taken during it, beside the trial, is older than the next ejection.
        advance(ms(5_000)).await;
        let mut trial = admitted(&pool).await;
        assert_eq!(only.state(), State::Probation, "the pick promotes at 5 s");
        let round_one = trial.trial.expect("fail-static gives the free trial first");
        let mut during_one = admitted(&pool).await;
        assert_eq!(during_one.trial, None, "the token is taken: a plain slot");

        pre[0].record_progress();
        assert_eq!(
            only.state(),
            State::Probation,
            "round 1: a pre-ejection slot"
        );
        assert_eq!(only.last_progress_ms(), Some(now_ms(only)));
        assert!(word(only).trial, "and it leaves the trial alone");

        trial.record_failure(Failure::Broken);
        let fields = word(only);
        assert_eq!((fields.state, fields.level), (State::Ejected, 2));
        assert!(fields.connect_ejected, "a failed trial keeps the latch");

        advance(ms(300)).await;
        during_one.record_progress();
        assert_eq!(
            only.state(),
            State::Ejected,
            "a slot of round 1 is older than the ejection that ends it"
        );
        assert_eq!(only.last_progress_ms(), Some(now_ms(only)));

        // Round 2.
        advance(ms(10_000)).await;
        let mut trial = admitted(&pool).await;
        assert_eq!(only.state(), State::Probation);
        assert_ne!(trial.trial.expect("the trial of round 2"), round_one);
        let mut during_two = admitted(&pool).await;
        pre[1].record_progress();
        assert_eq!(
            only.state(),
            State::Probation,
            "round 2: a pre-ejection slot"
        );
        trial.record_failure(Failure::Broken);
        assert_eq!(word(only).level, 3);
        assert!(word(only).connect_ejected);
        during_two.record_progress();
        assert_eq!(
            only.state(),
            State::Ejected,
            "a slot of round 2, after its end"
        );

        // Round 3: still blocked while Probation waits for its trial.
        advance(ms(20_000)).await;
        let _trial = admitted(&pool).await;
        assert_eq!(only.state(), State::Probation);
        pre[2].record_progress();
        assert_eq!(
            only.state(),
            State::Probation,
            "round 3: a pre-ejection slot"
        );
        assert_eq!(mode(&pool).0, 0, "no Healthy upstream in the whole run");
    });
}

// A slot taken at the ejection (same millisecond) or after it proves new connections work.
#[test]
fn progress_of_a_slot_taken_after_the_ejection_restores_healthy() {
    run_bounded(|| async {
        // Same millisecond, Ejected.
        let same_ms = pool(1, 4, 0, "2s");
        let only = upstream(&same_ms, 0);
        eject(only);
        let mut slot = admitted(&same_ms).await;
        slot.record_progress();
        assert_eq!(only.state(), State::Healthy, "taken at the ejection");
        assert!(
            !word(only).connect_ejected,
            "entering Healthy clears the latch"
        );
        assert_eq!(mode(&same_ms).0, 1);

        // Later, still Ejected.
        let later = pool(1, 4, 0, "2s");
        let only = upstream(&later, 0);
        eject(only);
        advance(ms(1_000)).await;
        let mut slot = admitted(&later).await;
        assert_eq!(only.state(), State::Ejected, "the cooldown has not elapsed");
        slot.record_progress();
        assert_eq!(only.state(), State::Healthy, "taken after the ejection");
        assert!(!word(only).connect_ejected);

        // The trial of the probation.
        let probation = pool(1, 4, 0, "2s");
        let only = upstream(&probation, 0);
        eject(only);
        advance(ms(5_000)).await;
        let mut trial = admitted(&probation).await;
        assert_eq!(only.state(), State::Probation);
        assert!(trial.trial.is_some());
        trial.record_progress();
        assert_eq!(only.state(), State::Healthy, "the trial passes");
        let fields = word(only);
        assert!(!fields.connect_ejected && !fields.trial);
        assert_eq!(fields.level, 1, "the cooldown level is kept");
    });
}

// The first report of a `Slot` is never suppressed and the next ones are at least 250 ms apart,
// counted from the last one that was made.
#[test]
fn progress_is_reported_at_most_every_250_ms() {
    run_bounded(|| async {
        let pool = pool(1, 8, 0, "2s");
        let only = upstream(&pool, 0);
        let mut slot = admitted(&pool).await;
        let t0 = only.base + ms(10_000);

        slot.record_progress_at(t0);
        assert_eq!(only.last_progress_ms(), Some(10_000), "the first report");

        slot.record_progress_at(t0 + ms(1));
        slot.record_progress_at(t0 + ms(249));
        assert_eq!(
            only.last_progress_ms(),
            Some(10_000),
            "249 ms later: suppressed"
        );

        slot.record_progress_at(t0 + ms(250));
        assert_eq!(
            only.last_progress_ms(),
            Some(10_250),
            "250 ms later: reported"
        );

        slot.record_progress_at(t0 + ms(250 + 249));
        assert_eq!(
            only.last_progress_ms(),
            Some(10_250),
            "counted from the last report, not from the last attempt"
        );
        slot.record_progress_at(t0 + ms(500));
        assert_eq!(only.last_progress_ms(), Some(10_500));

        // Each slot has its throttle, and the clock never goes back.
        let mut other = admitted(&pool).await;
        other.record_progress_at(t0 + ms(501));
        assert_eq!(only.last_progress_ms(), Some(10_501), "a slot of its own");
        let mut early = admitted(&pool).await;
        early.record_progress_at(only.base + ms(5_000));
        assert_eq!(
            only.last_progress_ms(),
            Some(10_501),
            "an older reading never moves the clock back"
        );

        // A report at the very base instant is a report: *never* is not zero milliseconds.
        let fresh = super::pool(1, 4, 0, "2s");
        let only = upstream(&fresh, 0);
        let mut first = admitted(&fresh).await;
        first.record_progress_at(only.base);
        assert_eq!(only.last_progress_ms(), Some(0));
        first.record_progress_at(only.base + ms(100));
        assert_eq!(
            only.last_progress_ms(),
            Some(0),
            "the report at 0 ms was a report"
        );
    });
}

// A `Slot` that reported progress can still report its failure, and the failure report is once per
// slot, so a `5xx` head followed by a broken body counts once.
#[test]
fn a_slot_that_reported_progress_can_still_report_a_failure_once() {
    run_bounded(|| async {
        let pool = pool(1, 8, 0, "2s");
        let only = upstream(&pool, 0);
        let mut streaming = admitted(&pool).await;
        streaming.record_progress();
        advance(ms(2_999)).await;
        let mut recent = admitted(&pool).await;

        recent.record_failure(Failure::Broken);
        assert_eq!(
            word(only).silent,
            0,
            "2 999 ms after progress is not silence yet"
        );
        advance(ms(1)).await;
        let mut later = admitted(&pool).await;
        later.record_failure(Failure::Broken);
        assert_eq!(word(only).silent, 1, "exactly 3 000 ms of silence counts");

        streaming.record_failure(Failure::Broken);
        assert_eq!(
            word(only).silent,
            2,
            "the stream that made progress and then stalled counts too"
        );
        streaming.record_failure(Failure::Broken);
        later.record_failure(Failure::Broken);
        assert_eq!(
            word(only).silent,
            2,
            "a second report of a slot is suppressed"
        );
        assert_eq!(only.state(), State::Healthy);
    });
}

// A stale trial verdict is an ordinary failure on a Healthy upstream, and ejects with the reason of
// the trigger it completes, never `trial`.
#[test]
fn a_stale_trial_failure_on_a_healthy_upstream_takes_the_healthy_reason() {
    run_bounded(|| async {
        // no_progress: two silent failures, then the failure of a trial of an earlier round.
        let pool = pool(1, 8, 0, "2s");
        let only = upstream(&pool, 0);
        eject(only);
        advance(ms(5_000)).await;
        let mut stale = admitted(&pool).await;
        assert!(stale.trial.is_some(), "the trial of the first round");
        let mut other = admitted(&pool).await;
        other.record_progress();
        assert_eq!(
            only.state(),
            State::Healthy,
            "another slot's progress restores it"
        );
        advance(ms(3_000)).await;
        let mut first = admitted(&pool).await;
        let mut second = admitted(&pool).await;
        first.record_failure(Failure::Broken);
        second.record_failure(Failure::Broken);
        assert_eq!(word(only).silent, 2);

        stale.record_failure(Failure::Broken);

        assert_eq!(only.state(), State::Ejected);
        assert_eq!(
            only.ejections(Reason::NoProgress),
            1,
            "the reason of its trigger"
        );
        assert_eq!(only.ejections(Reason::Trial), 0, "not `trial`");
        assert_eq!(
            only.ejections(Reason::Connect),
            1,
            "only the first ejection"
        );
        assert!(
            !word(only).connect_ejected,
            "a `no_progress` ejection leaves the latch clear"
        );

        // connect: two connect failures, then the connect failure of a stale trial.
        let pool = super::pool(1, 8, 0, "2s");
        let only = upstream(&pool, 0);
        eject(only);
        advance(ms(5_000)).await;
        let mut stale = admitted(&pool).await;
        assert!(stale.trial.is_some());
        let mut other = admitted(&pool).await;
        other.record_progress();
        assert_eq!(only.state(), State::Healthy);
        apply(only, Event::ConnectFailed(None));
        apply(only, Event::ConnectFailed(None));

        stale.record_connect(Err(&ConnectError::Connect));

        assert_eq!(only.state(), State::Ejected);
        assert_eq!(
            only.ejections(Reason::Connect),
            2,
            "the reason of its trigger"
        );
        assert_eq!(only.ejections(Reason::Trial), 0);
        assert!(word(only).connect_ejected);
    });
}

// The trial is unlocked at once only in `off`, so a pick or a light request that promotes an
// upstream gives the promotion the unlock of its pool.
#[test]
fn promotion_keeps_the_trial_locked_in_http_and_generate_through_the_pool() {
    run_bounded(|| async {
        for (mode_name, unlocked) in [("off", true), ("http", false), ("generate", false)] {
            for path in ["admit", "light"] {
                let settings = format!(
                    "max_in_flight = 4\nmax_queue_depth = 0\nqueue_timeout = \"2s\"\n\
                     [pools.main.health_check]\nmode = \"{mode_name}\"\n"
                );
                let pool = pool_from(&["http://127.0.0.1:8001"], &settings)
                    .expect("a valid pool with a mode of its own");
                let only = upstream(&pool, 0);
                eject(only);
                advance(ms(5_000)).await;

                let label = format!("{mode_name} through {path}");
                // A pick in fail-static takes a free, unlocked trial: the slot then holds the
                // token, so the trial is no longer free, and a locked one is never taken.
                let slot;
                let light;
                if path == "admit" {
                    slot = admitted(&pool).await;
                    assert_eq!(slot.trial.is_some(), unlocked, "{label}: trial taken");
                    assert_eq!(word(only).trial, unlocked, "{label}: token state");
                    assert!(!only.status().has_free_trial(), "{label}: none left free");
                } else {
                    light = pool
                        .pick_light()
                        .expect("fail-static serves a light request");
                    assert!(Arc::ptr_eq(light.upstream(), only), "{label}");
                    assert_eq!(only.status().has_free_trial(), unlocked, "{label}");
                }

                assert_eq!(only.state(), State::Probation, "{label}");
                assert_eq!(word(only).unlocked, unlocked, "{label}");
            }
        }
    });
}

// A trial given back after a local connect error leaves the slot in flight, so it wakes nobody; the
// drop of the slot wakes one, after the slot is free, and the waiter finds both the slot and the
// token.
#[test]
fn a_trial_release_on_a_local_error_wakes_only_at_the_slot_drop() {
    run_bounded(|| async {
        for local in [ConnectError::ConnectLocal, ConnectError::LookupShed] {
            let pool = pool(1, 1, 4, "30s");
            let only = upstream(&pool, 0);
            into_probation(only);
            let mut trial = admitted(&pool).await;
            let round = trial.trial.expect("fail-static gives the free trial first");
            let (count, waker) = WakeCount::waker();
            let mut waiting = pin!(pool.admit_slot());
            assert!(
                poll_with(waiting.as_mut(), &waker).is_pending(),
                "{local:?}: the only slot is held"
            );

            trial.record_connect(Err(&local));

            assert!(!word(only).trial, "{local:?}: the token is back at once");
            assert_eq!(only.in_flight(), 1, "{local:?}: the slot is not");
            assert_eq!(count.get(), 0, "{local:?}: the release alone wakes nobody");

            drop(trial);

            assert_eq!(count.get(), 1, "{local:?}: the drop wakes one waiter");
            match poll_with(waiting.as_mut(), &waker) {
                Poll::Ready(Ok(slot)) => {
                    assert_eq!(slot.trial, Some(round), "{local:?}: the token is free too");
                }
                other => panic!("{local:?}: the waiter takes slot and token: {other:?}"),
            }
        }
    });
}

// `Slot::drop` gives back the token, then decrements `in_flight`, and only then wakes a waiter, so
// the waiter it wakes finds the slot free.
#[test]
fn slot_drop_wakes_after_in_flight_is_decremented() {
    run_bounded(|| async {
        for with_trial in [false, true] {
            let pool = pool(1, 1, 4, "30s");
            let only = upstream(&pool, 0);
            if with_trial {
                into_probation(only);
            }
            let held = admitted(&pool).await;
            assert_eq!(held.trial.is_some(), with_trial);
            let (count, waker) = WakeCount::waker();
            let mut waiting = pin!(pool.admit_slot());
            assert!(poll_with(waiting.as_mut(), &waker).is_pending());
            let seen: Arc<Mutex<Option<(usize, u32, bool)>>> = Arc::default();
            pool.state.before_slot_free({
                let (seen, count, only) = (Arc::clone(&seen), Arc::clone(&count), Arc::clone(only));
                move || {
                    // A snapshot, not an assertion: a panic in a drop during an unwind aborts.
                    *seen.lock().expect("the snapshot lock is not poisoned") =
                        Some((count.get(), only.in_flight(), word(&only).trial));
                }
            });

            drop(held);

            let before_free = seen
                .lock()
                .expect("the snapshot lock is not poisoned")
                .expect("the drop ran the hook before freeing the slot");
            assert_eq!(
                before_free,
                (0, 1, false),
                "trial {with_trial}: no wake yet, the slot still in flight, the token already back"
            );
            assert_eq!(count.get(), 1, "trial {with_trial}: the wake follows");
            assert_eq!(only.in_flight(), 0);
            assert!(
                matches!(poll_with(waiting.as_mut(), &waker), Poll::Ready(Ok(_))),
                "trial {with_trial}: the waiter finds the slot free"
            );
        }
    });
}

/// Runs one check of `pool` on `upstream` now and records `outcome`.
///
/// The interval is zero, so recent traffic never makes the tick skip the upstream.
fn checked(pool: &Pool, upstream: &Arc<Upstream>, outcome: CheckOutcome) {
    pool.check(upstream, Instant::now(), ms(0))
        .expect("a Healthy upstream of a checked pool is checked")
        .finish(outcome);
}

// The age of the last progress, which the metrics turn into a wall-clock time: `None` for *never*,
// restarted by traffic and by a canary that passes, left alone by an `http` pass, which says the
// process answers and not that it generates, and by a failed canary.
#[test]
fn last_progress_moves_on_traffic_and_canary_only() {
    run_bounded(|| async {
        // One upstream seen through a `generate` snapshot and an `http` one, as around a reload.
        let pools = pools_on_parts(
            &["http://127.0.0.1:8001"],
            &["mode = \"generate\"", "mode = \"http\""],
        );
        let (generate, http) = (&pools[0], &pools[1]);
        let only = upstream(generate, 0);
        let age = || only.since_last_progress(Instant::now());
        assert_eq!(age(), None, "never at first");

        advance(ms(1_000)).await;
        checked(http, only, CheckOutcome::Passed);
        assert_eq!(age(), None, "an `http` pass is not progress");

        let mut slot = admitted(generate).await;
        slot.record_progress();
        assert_eq!(age(), Some(ms(0)), "traffic progress");
        advance(ms(400)).await;
        assert_eq!(age(), Some(ms(400)), "the age follows the clock");
        checked(http, only, CheckOutcome::Passed);
        assert_eq!(age(), Some(ms(400)), "an `http` pass changes nothing");

        checked(generate, only, CheckOutcome::Failed);
        assert_eq!(age(), Some(ms(400)), "a failed canary is not progress");
        checked(generate, only, CheckOutcome::Passed);
        assert_eq!(age(), Some(ms(0)), "a canary pass is progress");

        advance(ms(250)).await;
        assert_eq!(age(), Some(ms(250)));
        slot.record_progress();
        assert_eq!(age(), Some(ms(0)), "and traffic again");
    });
}
