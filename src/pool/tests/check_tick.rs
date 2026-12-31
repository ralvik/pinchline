//! What the tick does for one upstream: `Pool::check` and the `Ticket` it hands out.
//!
//! No socket: a ticket is finished by hand with the outcome the test wants, and time is paused,
//! so `now` is an instant the test names (`base + n ms`) and an upstream ejected at the start
//! has its time at 0.

use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;

use tokio::time::Instant;

use super::{
    WakeCount, apply, eject, into_locked_probation, poll_with, pool, pool_checked, pools_on_parts,
    upstream, word,
};
use crate::config::Canary;
use crate::pool::{CheckOutcome, CheckResult, CheckSpec, Event, Reason, State, Upstream};
use crate::test_support::run_bounded;

/// The interval of every test here; a cooldown is shorter, a traffic window is this long.
const INTERVAL: Duration = Duration::from_secs(10);

const GENERATE: &str = "mode = \"generate\"";
const HTTP: &str = "mode = \"http\"";

/// `n` milliseconds after the start of the upstream's clock, which is the paused time of the
/// test: an event of the test itself is at 0.
fn ms(upstream: &Upstream, n: u64) -> Instant {
    upstream.base + Duration::from_millis(n)
}

// The tick leaves an Ejected upstream alone until its cooldown has elapsed, to the millisecond, and
// it does not dial it; at the cooldown it promotes it and, in a pool with a check, checks it in the
// same tick.
#[test]
fn an_ejected_upstream_is_not_checked_before_its_cooldown() {
    run_bounded(|| async {
        for health in [GENERATE, HTTP] {
            let pool = pool_checked(1, 4, health);
            let only = upstream(&pool, 0);
            eject(only);

            assert!(
                pool.check(only, ms(only, 4_999), INTERVAL).is_none(),
                "{health}: one millisecond early"
            );
            assert_eq!(only.state(), State::Ejected, "{health}");
            assert_eq!(only.in_flight(), 0, "{health}: no canary took a slot");

            let ticket = pool
                .check(only, ms(only, 5_000), INTERVAL)
                .unwrap_or_else(|| panic!("{health}: checked at the cooldown"));
            assert_eq!(only.state(), State::Probation, "{health}");
            assert!(
                !word(only).unlocked,
                "{health}: the trial stays locked until the check says so"
            );
            drop(ticket);
            assert_eq!(
                only.in_flight(),
                0,
                "{health}: a dropped ticket frees its slot"
            );
        }
    });
}

// In `off` the tick promotes and has nothing to check, and the promotion frees the trial at once
// and wakes the queue, which would otherwise wait for the next pick.
#[test]
fn an_off_tick_promotes_and_wakes_the_queue() {
    run_bounded(|| async {
        let pool = pool(1, 4, 0, "2s");
        let only = upstream(&pool, 0);
        eject(only);
        let (woken, waker) = WakeCount::waker();
        let mut waiting = pin!(pool.state.queue.notified());
        assert!(poll_with(waiting.as_mut(), &waker).is_pending());

        assert!(pool.check(only, ms(only, 4_999), INTERVAL).is_none());
        assert_eq!(only.state(), State::Ejected, "still cooling down");
        assert_eq!(woken.get(), 0);

        assert!(
            pool.check(only, ms(only, 5_000), INTERVAL).is_none(),
            "there is nothing to check in `off`"
        );
        assert_eq!(only.state(), State::Probation);
        assert!(word(only).unlocked, "`off` frees the trial at once");
        assert_eq!(woken.get(), 1, "the queue was woken");
        assert_eq!(only.in_flight(), 0);
    });
}

// A Healthy upstream whose traffic made progress within the last interval is skipped, to the
// millisecond: live traffic already proves it generates.
#[test]
fn recent_traffic_progress_skips_the_check() {
    run_bounded(|| async {
        for health in [GENERATE, HTTP] {
            let pool = pool_checked(1, 4, health);
            let only = upstream(&pool, 0);
            let mut slot = pool.admit_slot().await.expect("a free slot");
            slot.record_progress();

            assert!(
                pool.check(only, ms(only, 9_999), INTERVAL).is_none(),
                "{health}: progress 9.999 s ago is within the interval"
            );
            assert!(
                pool.check(only, ms(only, 10_000), INTERVAL).is_some(),
                "{health}: a whole interval of silence is checked"
            );
        }
    });
}

// *never* does not satisfy "progress within the last interval".
#[test]
fn an_upstream_without_progress_is_checked() {
    run_bounded(|| async {
        for health in [GENERATE, HTTP] {
            let pool = pool_checked(1, 4, health);
            let only = upstream(&pool, 0);

            assert!(
                pool.check(only, ms(only, 1), INTERVAL).is_some(),
                "{health}: no progress ever"
            );
        }
    });
}

// The pass of a canary is progress for `last_progress` but not for the skip rule, or the next tick
// would skip the upstream and a hang right after the pass would be noticed an interval later.
#[test]
fn canary_progress_does_not_skip_the_next_check() {
    run_bounded(|| async {
        let pool = pool_checked(1, 4, GENERATE);
        let only = upstream(&pool, 0);
        let ticket = pool
            .check(only, ms(only, 10_000), INTERVAL)
            .expect("no traffic: checked");
        ticket.finish(CheckOutcome::Passed);
        assert!(only.last_progress_ms().is_some(), "the pass is progress");

        let next = pool.check(only, ms(only, 10_001), INTERVAL);
        assert!(next.is_some(), "but it does not skip the very next tick");
        assert_eq!(only.in_flight(), 1, "the new canary holds a slot");
    });
}

// A canary takes a slot without waiting and is skipped when none is free, so it never exceeds
// `max_in_flight`; an `http` check needs no slot.
#[test]
fn a_saturated_upstream_skips_its_canary() {
    run_bounded(|| async {
        let pool = pool_checked(1, 1, GENERATE);
        let only = upstream(&pool, 0);
        let held = pool.admit_slot().await.expect("the only slot");

        assert!(
            pool.check(only, ms(only, 10_000), INTERVAL).is_none(),
            "no free slot: no canary"
        );
        assert_eq!(only.in_flight(), 1, "and the cap was never exceeded");
        drop(held);
        assert!(pool.check(only, ms(only, 10_000), INTERVAL).is_some());

        let pool = pool_checked(1, 1, HTTP);
        let only = upstream(&pool, 0);
        let _held = pool.admit_slot().await.expect("the only slot");
        let ticket = pool
            .check(only, ms(only, 10_000), INTERVAL)
            .expect("an `http` check holds no slot");
        assert_eq!(only.in_flight(), 1, "it took none");
        drop(ticket);
    });
}

// The ticket carries what the check sends: the canary of the pool, or the path of `http`.
#[test]
fn a_ticket_carries_its_request() {
    run_bounded(|| async {
        let pool = pool_checked(1, 4, GENERATE);
        let only = upstream(&pool, 0);
        let ticket = pool.check(only, ms(only, 1), INTERVAL).expect("checked");
        match ticket.spec() {
            CheckSpec::Canary(Canary::Post { path, body }) => {
                assert_eq!(path.as_str(), "/v1/completions");
                assert!(
                    std::str::from_utf8(body.as_ref())
                        .is_ok_and(|text| text.contains("\"model\":\"m\"")),
                    "the canary asks the first model of the pool"
                );
            }
            other => panic!("a generate pool with a model sends the default canary: {other:?}"),
        }
        assert!(ticket.authorization().is_none(), "no key configured");
        assert!(std::ptr::eq(ticket.upstream().as_ref(), only.as_ref()));

        let pool = pool_checked(1, 4, HTTP);
        let only = upstream(&pool, 0);
        let ticket = pool.check(only, ms(only, 1), INTERVAL).expect("checked");
        match ticket.spec() {
            CheckSpec::Http(path) => assert_eq!(path.as_str(), "/health"),
            other @ CheckSpec::Canary(_) => panic!("an http pool sends GET http_path: {other:?}"),
        }
    });
}

// If the upstream is ejected between the decision and the dial, the ticket is dropped and the
// canary's slot goes back at once: a pass would readmit it in the middle of its cooldown.
#[test]
fn a_ticket_is_discarded_when_its_upstream_is_ejected() {
    run_bounded(|| async {
        for health in [GENERATE, HTTP] {
            let pool = pool_checked(2, 4, health);
            let racing = Arc::clone(upstream(&pool, 0));
            let hooked = Arc::clone(&racing);
            pool.state.before_check_recheck(move || eject(&hooked));

            let ticket = pool.check(&racing, ms(&racing, 1), INTERVAL);

            assert!(ticket.is_none(), "{health}: the ejection came first");
            assert_eq!(racing.state(), State::Ejected, "{health}");
            assert_eq!(racing.ejections(Reason::Connect), 1, "{health}");
            assert_eq!(racing.in_flight(), 0, "{health}: the slot is back");
            for result in [
                CheckResult::Ok,
                CheckResult::Fail,
                CheckResult::Inconclusive,
            ] {
                assert_eq!(racing.health_checks(result), 0, "{health}: nothing counted");
            }
        }
    });
}

// A failed check counts toward `check`, so the upstream is suspect at once and traffic prefers the
// others; a pass clears it.
#[test]
fn a_failed_check_makes_its_upstream_suspect() {
    run_bounded(|| async {
        for health in [GENERATE, HTTP] {
            let pool = pool_checked(1, 4, health);
            let only = upstream(&pool, 0);
            assert!(!only.suspect());

            pool.check(only, ms(only, 1), INTERVAL)
                .expect("checked")
                .finish(CheckOutcome::Failed);
            assert!(only.suspect(), "{health}: one failed check");
            assert_eq!(only.state(), State::Healthy, "{health}: suspect is soft");

            pool.check(only, ms(only, 2), INTERVAL)
                .expect("checked")
                .finish(CheckOutcome::Passed);
            assert!(!only.suspect(), "{health}: a pass clears it");
        }
    });
}

// A canary that took its slot after the ejection of `connect` and passes readmits the upstream and
// clears the latch.
#[test]
fn a_canary_readmits_an_upstream_ejected_for_connect() {
    run_bounded(|| async {
        let pool = pool_checked(1, 4, GENERATE);
        let only = upstream(&pool, 0);
        eject(only);
        assert!(word(only).connect_ejected);

        let ticket = pool
            .check(only, ms(only, 5_000), INTERVAL)
            .expect("promoted and checked in the same tick");
        assert_eq!(only.state(), State::Probation);
        ticket.finish(CheckOutcome::Passed);

        assert_eq!(only.state(), State::Healthy, "the canary is the proof");
        assert!(
            !word(only).connect_ejected,
            "entering Healthy clears the latch"
        );
        assert_eq!(only.in_flight(), 0, "the slot is released with the ticket");
    });
}

// A canary taken before that ejection began before the round and proves nothing about new
// connections: it records progress and leaves the upstream in probation.
#[test]
fn a_canary_taken_before_the_ejection_does_not_readmit() {
    run_bounded(|| async {
        let pool = pool_checked(1, 4, GENERATE);
        let only = upstream(&pool, 0);
        let ticket = pool
            .check(only, ms(only, 1), INTERVAL)
            .expect("Healthy without traffic: checked");
        eject(only);
        only.promote_for_test(u64::MAX, false);
        assert_eq!(only.state(), State::Probation);

        ticket.finish(CheckOutcome::Passed);

        assert_eq!(only.state(), State::Probation, "not readmitted");
        assert!(word(only).connect_ejected, "the latch holds");
        assert!(
            only.last_progress_ms().is_some(),
            "but the clock of progress moved"
        );
        assert_eq!(only.in_flight(), 0);
    });
}

// The failure of an old check does not fail the round, whatever kind it was and whatever the ticket
// holds.
#[test]
fn a_ticket_of_an_earlier_round_fails_nothing() {
    run_bounded(|| async {
        for health in [GENERATE, HTTP] {
            let pool = pool_checked(1, 4, health);
            let only = upstream(&pool, 0);
            let ticket = pool.check(only, ms(only, 1), INTERVAL).expect("checked");
            eject(only);
            only.promote_for_test(u64::MAX, false);

            ticket.finish(CheckOutcome::Failed);

            assert_eq!(only.state(), State::Probation, "{health}");
            assert_eq!(only.ejections(Reason::Check), 0, "{health}");
            assert_eq!(
                only.health_checks(CheckResult::Fail),
                1,
                "{health}: it is still counted in the metric"
            );
        }
    });
}

// An `http` ticket from an old round never unlocks the trial either.
#[test]
fn a_stale_http_ticket_never_unlocks_the_trial() {
    run_bounded(|| async {
        let pool = pool_checked(1, 4, HTTP);
        let only = upstream(&pool, 0);
        let ticket = pool.check(only, ms(only, 1), INTERVAL).expect("checked");
        eject(only);
        only.promote_for_test(u64::MAX, false);

        ticket.finish(CheckOutcome::Passed);

        assert!(!word(only).unlocked);
        assert_eq!(only.state(), State::Probation);
        apply(only, Event::TakeTrial);
        assert!(!word(only).trial, "no trial while it is locked");
    });
}

// A reload to `off` leaves an upstream locked in probation, and no check will ever unlock it; the
// next tick of the `off` pool does, through `Event::Unlock`, and wakes the queue as for any other
// trial that becomes eligible. A pool with a check does not.
#[test]
fn off_tick_unlocks_locked_probation_and_wakes_queue() {
    run_bounded(|| async {
        // Only an `off` pool applies it: with a check the verdict of the check unlocks.
        for health in [GENERATE, HTTP] {
            let pool = pool_checked(1, 4, health);
            let only = upstream(&pool, 0);
            eject(only);
            into_locked_probation(only);

            let ticket = pool.check(only, ms(only, 5_000), INTERVAL);

            assert!(ticket.is_some(), "{health}: a probation is checked");
            assert!(!word(only).unlocked, "{health}: the tick did not unlock it");
        }

        let pool = pool(1, 4, 0, "2s");
        let only = upstream(&pool, 0);
        eject(only);
        into_locked_probation(only);
        let (woken, waker) = WakeCount::waker();
        let mut waiting = pin!(pool.state.queue.notified());
        assert!(poll_with(waiting.as_mut(), &waker).is_pending());

        assert!(
            pool.check(only, ms(only, 5_000), INTERVAL).is_none(),
            "there is nothing to check in `off`"
        );

        let fields = word(only);
        assert_eq!(fields.state, State::Probation, "still in probation");
        assert!(fields.unlocked && !fields.trial, "unlocked, token free");
        assert_eq!(woken.get(), 1, "the queue was woken");
        assert_eq!(only.in_flight(), 0);

        // Once unlocked there is nothing more to do or to wake.
        assert!(pool.check(only, ms(only, 15_000), INTERVAL).is_none());
        assert_eq!(woken.get(), 1);
        assert!(word(only).unlocked);

        // A Healthy upstream, and one that is still Ejected, are left alone.
        let pool = super::pool(2, 4, 0, "2s");
        let (healthy, cooling) = (upstream(&pool, 0), upstream(&pool, 1));
        eject(cooling);
        let before = (healthy.status(), cooling.status());
        assert!(pool.check(healthy, ms(healthy, 1), INTERVAL).is_none());
        assert!(pool.check(cooling, ms(cooling, 1), INTERVAL).is_none());
        assert_eq!((healthy.status(), cooling.status()), before);
    });
}

// A request or a tick that began before the reload still holds the old mode and promotes with
// `unlock: false` when it reaches the upstream after the switch to `off`. Nothing but the next
// tick of the `off` pool would unlock that probation: a pick promotes only an Ejected upstream.
#[test]
fn stale_promote_after_switch_to_off_is_unlocked_by_next_tick() {
    run_bounded(|| async {
        // The two snapshots of one reload: the same state and upstreams, two modes.
        let mut pools = pools_on_parts(&["http://127.0.0.1:8001"], &[HTTP, "mode = \"off\""]);
        let off = pools.pop().expect("two pools were asked for");
        let old = pools.pop().expect("two pools were asked for");
        let only = upstream(&old, 0);
        assert!(std::ptr::eq(only.as_ref(), upstream(&off, 0).as_ref()));
        eject(only);

        // The old snapshot's tick promotes after the reload: locked, as its mode says.
        let ticket = old.check(only, ms(only, 5_000), INTERVAL);
        drop(ticket);
        assert_eq!(only.state(), State::Probation);
        assert!(!word(only).unlocked, "the stale promotion left it locked");
        // A pick of the new snapshot promotes only an Ejected upstream: it does not unlock this.
        let stuck = off
            .try_pick()
            .expect("fail-static serves the only upstream");
        assert!(stuck.trial.is_none(), "locked: it is no trial");
        drop(stuck);
        assert!(!word(only).unlocked);
        let (woken, waker) = WakeCount::waker();
        // With two pools on the state the release of that slot left no permit behind, so this
        // waits for the wake-up of the tick alone.
        let mut waiting = pin!(off.state.queue.notified());
        assert!(poll_with(waiting.as_mut(), &waker).is_pending());

        assert!(off.check(only, ms(only, 5_001), INTERVAL).is_none());

        assert!(word(only).unlocked, "the next `off` tick unlocked it");
        assert_eq!(woken.get(), 1, "and woke the queue");
        let trial = off.try_pick().expect("the trial is free");
        assert!(trial.trial.is_some(), "and the next request takes it");
    });
}

// The other direction, an accepted residual: an upstream the promotion of an `off` pool left
// unlocked keeps its free trial after a reload to `http` or `generate`, but the next tick of the
// new pool checks it, and a failed check ejects it again.
#[test]
fn probation_left_unlocked_by_off_is_checked_by_next_tick() {
    run_bounded(|| async {
        for health in [GENERATE, HTTP] {
            let mut pools = pools_on_parts(&["http://127.0.0.1:8001"], &["mode = \"off\"", health]);
            let checked = pools.pop().expect("two pools were asked for");
            let off = pools.pop().expect("two pools were asked for");
            let only = upstream(&off, 0);
            eject(only);
            assert!(off.check(only, ms(only, 5_000), INTERVAL).is_none());
            assert_eq!(only.state(), State::Probation);
            assert!(
                word(only).unlocked,
                "{health}: `off` freed the trial at once"
            );

            let ticket = checked
                .check(only, ms(only, 5_001), INTERVAL)
                .unwrap_or_else(|| panic!("{health}: the next tick checks the probation"));
            assert!(
                word(only).unlocked,
                "{health}: the trial stays free until the check says otherwise"
            );
            ticket.finish(CheckOutcome::Failed);

            assert_eq!(
                only.state(),
                State::Ejected,
                "{health}: the failed check ejects"
            );
            assert_eq!(only.ejections(Reason::Check), 1, "{health}");
            assert_eq!(only.in_flight(), 0, "{health}");
        }
    });
}
