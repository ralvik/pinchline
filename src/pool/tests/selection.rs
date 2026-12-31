//! The pool's mode and the selectors: who serves, who gets the trial, what the retry selectors
//! answer, and what records a connect.

use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::Poll;

use super::{
    Capture, QUICK, admitted, apply, apply_at, eject, into_probation, mode, on, poll_once, pool,
    upstream, within, word,
};
use crate::pool::{Claim, Error, Event, Failure, LIGHT_CAP, Reason, Slot, State};
use crate::test_support::run_bounded;
use crate::upstream::ConnectError;

#[test]
fn a_pool_without_healthy_upstreams_serves_on_every_upstream() {
    run_bounded(|| async {
        let pool = pool(3, 1, 0, "2s");
        for index in 0..3 {
            eject(upstream(&pool, index));
        }
        assert!(pool.state.fail_static());
        assert_eq!(mode(&pool).0, 0);

        let mut held = Vec::new();
        for _ in 0..3 {
            held.push(admitted(&pool).await);
        }

        for index in 0..3 {
            assert_eq!(
                upstream(&pool, index).in_flight(),
                1,
                "upstream {index} serves"
            );
        }
        assert!(matches!(
            poll_once(pin!(pool.admit_slot())),
            Poll::Ready(Err(Error::QueueFull))
        ));
    });
}

#[test]
fn a_taken_trial_never_changes_the_mode() {
    run_bounded(|| async {
        let (capture, _guard) = Capture::start();

        // Fail-static: a single upstream in probation.
        let single = pool(1, 4, 0, "2s");
        let only = upstream(&single, 0);
        into_probation(only);
        let entered = mode(&single);
        assert_eq!(entered.0, 0);
        let lines = capture.mode_lines().len();
        assert_eq!(lines, 1, "entering fail-static was captured");

        let trial = admitted(&single).await;
        assert!(trial.trial.is_some());
        let extra = admitted(&single).await;
        assert_eq!(extra.trial, None);
        assert_eq!(mode(&single), entered, "taking the trial");
        drop(trial);
        assert_eq!(mode(&single), entered, "releasing it");
        let mut local = admitted(&single).await;
        assert!(local.trial.is_some());
        local.record_connect(Err(&ConnectError::LookupShed));
        assert_eq!(mode(&single), entered, "releasing it on a local error");
        assert!(single.state.fail_static());
        drop((extra, local));

        // Normal mode: a Healthy upstream beside the probation.
        let normal = pool(2, 4, 0, "2s");
        let probation = upstream(&normal, 1);
        into_probation(probation);
        let before = mode(&normal);
        assert_eq!(before.0, 1);
        let trial = normal
            .try_pick_excluding(upstream(&normal, 0))
            .expect("the probation is eligible with its trial free");
        assert!(trial.trial.is_some());
        assert_eq!(mode(&normal), before);
        drop(trial);
        assert_eq!(mode(&normal), before);
        assert!(!normal.state.fail_static());

        assert_eq!(
            capture.mode_lines().len(),
            lines,
            "no fail-static line for a trial taken or released"
        );
    });
}

#[test]
fn with_a_healthy_upstream_a_probation_upstream_serves_only_its_trial() {
    run_bounded(|| async {
        let pool = pool(2, 4, 0, "2s");
        let (healthy, probation) = (upstream(&pool, 0), upstream(&pool, 1));
        into_probation(probation);

        let mut held = Vec::new();
        for _ in 0..5 {
            held.push(admitted(&pool).await);
        }

        let on_probation: Vec<&Slot> = held.iter().filter(|slot| on(slot, probation)).collect();
        assert_eq!(
            on_probation.len(),
            1,
            "only the trial goes to the probation"
        );
        assert!(on_probation[0].trial.is_some());
        assert_eq!(healthy.in_flight(), 4);
        assert!(
            matches!(
                poll_once(pin!(pool.admit_slot())),
                Poll::Ready(Err(Error::QueueFull))
            ),
            "the probation has room but is not eligible while its trial is taken"
        );
        assert_eq!(probation.in_flight(), 1);
    });
}

#[test]
fn fail_static_gives_the_trial_first() {
    run_bounded(|| async {
        let pool = pool(3, 4, 0, "2s");
        for index in 0..3 {
            eject(upstream(&pool, index));
        }
        // One slot on each, keep the one on the last upstream, then promote it: it is the most
        // loaded upstream, and the only one with a trial to give.
        let mut held = Vec::new();
        for _ in 0..3 {
            held.push(admitted(&pool).await);
        }
        let last = upstream(&pool, 2);
        held.retain(|slot| on(slot, last));
        assert_eq!(held.len(), 1);
        apply_at(last, Event::Promote { unlock: true }, u64::MAX);
        assert_eq!(last.state(), State::Probation);
        assert!(pool.state.fail_static(), "a probation is not Healthy");

        let trial = admitted(&pool).await;

        assert!(on(&trial, last), "the free trial comes before the load");
        assert!(trial.trial.is_some());
        let next = admitted(&pool).await;
        assert!(
            !on(&next, last),
            "without a trial to give, the load decides"
        );
        assert_eq!(next.trial, None);
    });
}

#[test]
fn all_in_probation_each_gets_one_trial_and_the_rest_spreads() {
    run_bounded(|| async {
        let pool = pool(3, 4, 0, "2s");
        for index in 0..3 {
            into_probation(upstream(&pool, index));
        }
        assert!(pool.state.fail_static());

        let mut held = Vec::new();
        for _ in 0..6 {
            held.push(admitted(&pool).await);
        }

        for index in 0..3 {
            let up = upstream(&pool, index);
            let trials = held
                .iter()
                .filter(|slot| on(slot, up) && slot.trial.is_some())
                .count();
            assert_eq!(trials, 1, "upstream {index}: one trial");
            assert_eq!(up.in_flight(), 2, "upstream {index}: the rest spreads");
        }
    });
}

#[test]
fn light_requests_never_take_the_trial() {
    run_bounded(|| async {
        let single = pool(1, 4, 0, "2s");
        let only = upstream(&single, 0);
        into_probation(only);
        let before = mode(&single);

        let light = single
            .pick_light()
            .expect("in fail-static any upstream takes light requests");

        assert!(Arc::ptr_eq(light.upstream(), only));
        assert!(!word(only).trial, "a light request takes no token");
        assert_eq!(mode(&single), before);
        let trial = admitted(&single).await;
        assert!(
            trial.trial.is_some(),
            "the trial is still free for a routed request"
        );

        let normal = pool(2, 4, 0, "2s");
        let (healthy, probation) = (upstream(&normal, 0), upstream(&normal, 1));
        into_probation(probation);
        let mut lights = Vec::new();
        for _ in 0..8 {
            lights.push(normal.pick_light().expect("below the cap"));
        }
        assert!(
            lights
                .iter()
                .all(|light| Arc::ptr_eq(light.upstream(), healthy))
        );
        assert!(!word(probation).trial);
    });
}

#[test]
fn light_selection_skips_an_upstream_at_the_cap() {
    within(QUICK, || {
        let pool = pool(2, 4, 0, "2s");
        let (first, second) = (upstream(&pool, 0), upstream(&pool, 1));
        // A routed request on the second, so light requests prefer the first.
        let _routed = pool.try_pick_excluding(first).expect("the second is free");

        let mut lights = Vec::new();
        for _ in 0..LIGHT_CAP {
            lights.push(pool.pick_light().expect("below the cap"));
        }
        assert_eq!(first.light_in_flight(), LIGHT_CAP);
        assert_eq!(second.light_in_flight(), 0);

        let skipped = pool.pick_light().expect("the second is below the cap");
        assert!(
            Arc::ptr_eq(skipped.upstream(), second),
            "an upstream at the cap is skipped"
        );
        lights.push(skipped);
        for _ in 1..LIGHT_CAP {
            lights.push(pool.pick_light().expect("below the cap"));
        }
        assert_eq!(second.light_in_flight(), LIGHT_CAP);

        let refused = pool.pick_light();
        assert!(
            matches!(refused, Err(Error::LightCap)),
            "every upstream at the cap: {refused:?}"
        );
    });
}

#[test]
fn light_selection_uses_any_upstream_only_when_none_is_healthy() {
    within(QUICK, || {
        let pool = pool(2, 4, 0, "2s");
        let (healthy, ejected) = (upstream(&pool, 0), upstream(&pool, 1));
        let _routed = pool.try_pick_excluding(ejected).expect("free");
        eject(ejected);

        for _ in 0..4 {
            let light = pool.pick_light().expect("the Healthy one is below the cap");
            assert!(
                Arc::ptr_eq(light.upstream(), healthy),
                "only Healthy upstreams while there is one, even when more loaded"
            );
        }

        eject(healthy);
        assert!(pool.state.fail_static());
        let light = pool.pick_light().expect("fail-static");
        assert!(
            Arc::ptr_eq(light.upstream(), ejected),
            "in fail-static any upstream, the least loaded first"
        );

        // The trial-first order is for routed requests only: a light one never uses the token.
        let pool = super::pool(2, 4, 0, "2s");
        let (probation, ejected) = (upstream(&pool, 0), upstream(&pool, 1));
        let _routed = pool.try_pick_excluding(ejected).expect("free");
        into_probation(probation);
        eject(ejected);
        assert!(pool.state.fail_static());
        let light = pool.pick_light().expect("fail-static");
        assert!(
            Arc::ptr_eq(light.upstream(), ejected),
            "a free trial does not put a more loaded upstream first for light requests"
        );
    });
}

#[test]
fn retry_reads_the_mode_of_the_whole_pool_after_recording_the_failure() {
    within(QUICK, || {
        // The failure ejects the last Healthy upstream: the retry runs in fail-static.
        let pool_a = pool(2, 4, 0, "2s");
        let (failing, ejected) = (upstream(&pool_a, 0), upstream(&pool_a, 1));
        eject(ejected);
        apply(failing, Event::ConnectFailed(None));
        apply(failing, Event::ConnectFailed(None));
        let mut attempt = pool_a.try_pick_excluding(ejected).expect("free");
        attempt.record_connect(Err(&ConnectError::Connect));
        assert!(pool_a.state.fail_static());

        let retry = pool_a.try_pick_excluding(failing);
        match &retry {
            Ok(slot) => assert!(on(slot, ejected)),
            Err(error) => panic!("fail-static retries on any other upstream: {error:?}"),
        }

        // The failure does not eject: the only other upstream is still ejected, so 502.
        let pool_b = pool(2, 4, 0, "2s");
        let (failing, ejected) = (upstream(&pool_b, 0), upstream(&pool_b, 1));
        eject(ejected);
        let mut attempt = pool_b.try_pick_excluding(ejected).expect("free");
        attempt.record_connect(Err(&ConnectError::Connect));
        assert_eq!(failing.state(), State::Healthy);

        let retry = pool_b.try_pick_excluding(failing);
        assert!(
            matches!(retry, Err(Error::NoOtherUpstream)),
            "the pool still has a Healthy upstream, the failed one: {retry:?}"
        );
    });
}

#[test]
fn try_pick_excluding_reports_queue_full_when_others_are_full() {
    within(QUICK, || {
        let pool = pool(3, 1, 4, "2s");
        let failed = upstream(&pool, 0);
        let mut held = Vec::new();
        for _ in 0..2 {
            held.push(
                pool.try_pick_excluding(failed)
                    .expect("a free other upstream"),
            );
        }

        let retry = pool.try_pick_excluding(failed);

        assert!(
            matches!(retry, Err(Error::QueueFull)),
            "others exist but have no free slot, and a retry never queues: {retry:?}"
        );
        assert_eq!(pool.state.queued(), 0);
        assert_eq!(
            failed.in_flight(),
            0,
            "the failed upstream is never the retry"
        );
    });
}

#[test]
fn try_pick_excluding_reports_no_other_upstream_for_a_single_upstream_pool() {
    within(QUICK, || {
        let pool = pool(1, 4, 0, "2s");
        let only = upstream(&pool, 0);

        let retry = pool.try_pick_excluding(only);
        assert!(matches!(retry, Err(Error::NoOtherUpstream)), "{retry:?}");

        eject(only);
        let retry = pool.try_pick_excluding(only);
        assert!(
            matches!(retry, Err(Error::NoOtherUpstream)),
            "fail-static has no other upstream either: {retry:?}"
        );
    });
}

#[test]
fn pick_light_excluding_reports_light_cap_when_others_are_at_cap() {
    within(QUICK, || {
        let pool = pool(2, 4, 0, "2s");
        let (failed, other) = (upstream(&pool, 0), upstream(&pool, 1));
        let mut lights = Vec::new();
        for _ in 0..LIGHT_CAP {
            lights.push(pool.pick_light_excluding(failed).expect("below the cap"));
        }
        assert_eq!(other.light_in_flight(), LIGHT_CAP);

        let retry = pool.pick_light_excluding(failed);
        assert!(matches!(retry, Err(Error::LightCap)), "{retry:?}");
        assert_eq!(
            failed.light_in_flight(),
            0,
            "the failed upstream is never the retry"
        );

        drop(lights);
        eject(other);
        let retry = pool.pick_light_excluding(failed);
        assert!(
            matches!(retry, Err(Error::NoOtherUpstream)),
            "no other Healthy upstream for a light request: {retry:?}"
        );

        let single = super::pool(1, 4, 0, "2s");
        let retry = single.pick_light_excluding(upstream(&single, 0));
        assert!(matches!(retry, Err(Error::NoOtherUpstream)), "{retry:?}");
    });
}

#[test]
fn a_taken_trial_is_not_an_eligible_retry_target() {
    within(QUICK, || {
        let pool = pool(2, 4, 0, "2s");
        let (failing, probation) = (upstream(&pool, 0), upstream(&pool, 1));
        into_probation(probation);
        let trial = pool
            .try_pick_excluding(failing)
            .expect("the probation is eligible with its trial free");
        assert!(trial.trial.is_some());
        let mut attempt = pool.try_pick_excluding(probation).expect("free");
        attempt.record_connect(Err(&ConnectError::Connect));

        let retry = pool.try_pick_excluding(failing);
        assert!(
            matches!(retry, Err(Error::NoOtherUpstream)),
            "a probation whose trial is taken is not eligible: {retry:?}"
        );

        drop(trial);
        match pool.try_pick_excluding(failing) {
            Ok(slot) => {
                assert!(on(&slot, probation));
                assert!(
                    slot.trial.is_some(),
                    "with its trial free it is a retry target"
                );
            }
            Err(error) => panic!("the free trial is eligible: {error:?}"),
        }
    });
}

#[test]
fn a_failed_trial_claim_returns_its_slot_and_wakes_one() {
    run_bounded(|| async {
        // The token goes to someone else between the slot and the token: give the slot back, wake
        // one waiter, pick again.
        let pool_a = pool(2, 4, 0, "2s");
        let (healthy, probation) = (upstream(&pool_a, 0), upstream(&pool_a, 1));
        let _load = pool_a.try_pick_excluding(probation).expect("free");
        into_probation(probation);
        let ran = Arc::new(AtomicBool::new(false));
        pool_a.state.before_take_trial({
            let (probation, ran) = (Arc::clone(probation), Arc::clone(&ran));
            move || {
                ran.store(true, Ordering::SeqCst);
                apply(&probation, Event::TakeTrial).expect("the trial is still free here");
            }
        });

        let slot = admitted(&pool_a).await;

        assert!(ran.load(Ordering::SeqCst), "the pick went for the trial");
        assert!(on(&slot, healthy), "picked again, on the Healthy upstream");
        assert_eq!(slot.trial, None);
        assert_eq!(
            probation.in_flight(),
            0,
            "the slot on the probation was given back"
        );
        assert!(
            word(probation).trial,
            "the token stays with whoever took it"
        );
        assert_eq!(healthy.in_flight(), 2);
        assert!(
            poll_once(pin!(pool_a.state.queue.notified())).is_ready(),
            "the slot given back woke one waiter (none waits, so the permit is stored)"
        );

        // The upstream turned Healthy in between: the slot stays, without a token.
        let pool_b = pool(2, 4, 0, "2s");
        let probation = upstream(&pool_b, 1);
        let _load = pool_b.try_pick_excluding(probation).expect("free");
        into_probation(probation);
        pool_b.state.before_take_trial({
            let probation = Arc::clone(probation);
            move || {
                apply(&probation, Event::Progress(probation.status().picked_at()))
                    .expect("progress restores Healthy");
            }
        });

        let slot = admitted(&pool_b).await;

        assert!(
            on(&slot, probation),
            "a Healthy upstream is a candidate without a trial"
        );
        assert_eq!(slot.trial, None);
        assert_eq!(probation.in_flight(), 1);
        assert!(
            poll_once(pin!(pool_b.state.queue.notified())).is_pending(),
            "a kept slot wakes nobody"
        );

        // Fail-static: every upstream is a candidate without a trial, so the slot stays too.
        let single = pool(1, 4, 0, "2s");
        let only = upstream(&single, 0);
        into_probation(only);
        single.state.before_take_trial({
            let only = Arc::clone(only);
            move || {
                apply(&only, Event::TakeTrial).expect("the trial is still free here");
            }
        });

        let slot = admitted(&single).await;

        assert!(on(&slot, only));
        assert_eq!(slot.trial, None);
        assert_eq!(only.in_flight(), 1);
        assert!(
            poll_once(pin!(single.state.queue.notified())).is_pending(),
            "a kept slot wakes nobody"
        );
    });
}

#[test]
fn trial_connect_failure_ejects_once_with_doubled_cooldown() {
    run_bounded(|| async {
        let pool = pool(1, 4, 0, "2s");
        let only = upstream(&pool, 0);
        tokio::time::advance(std::time::Duration::from_millis(1_000)).await;
        eject(only);
        tokio::time::advance(std::time::Duration::from_millis(5_000)).await;
        let mut trial = admitted(&pool).await;
        assert!(trial.trial.is_some());

        trial.record_connect(Err(&ConnectError::Connect));

        assert_eq!(trial.trial, None, "the verdict takes the token");
        let fields = word(only);
        assert_eq!(
            (fields.state, fields.level, fields.at),
            (State::Ejected, 2, 6_000)
        );
        assert_eq!(only.ejections(Reason::Trial), 1);
        assert_eq!(
            only.ejections(Reason::Connect),
            1,
            "the first ejection only"
        );
        assert_eq!(only.connect_errors(), 1);
        drop(trial);
        assert_eq!(
            only.ejections(Reason::Trial),
            1,
            "the drop gives no second verdict"
        );
        assert_eq!(only.state(), State::Ejected);

        tokio::time::advance(std::time::Duration::from_millis(9_999)).await;
        drop(admitted(&pool).await);
        assert_eq!(only.state(), State::Ejected, "the cooldown doubled to 10 s");
        tokio::time::advance(std::time::Duration::from_millis(1)).await;
        drop(admitted(&pool).await);
        assert_eq!(only.state(), State::Probation);
    });
}

#[test]
fn light_connect_failure_in_probation_is_no_verdict() {
    run_bounded(|| async {
        let pool = pool(1, 4, 0, "2s");
        let only = upstream(&pool, 0);
        into_probation(only);
        let trial = admitted(&pool).await;
        let light = pool.pick_light().expect("fail-static");

        light.record_connect(Err(&ConnectError::Connect));

        assert_eq!(only.state(), State::Probation);
        assert!(word(only).trial, "the trial is untouched");
        assert_eq!(only.ejections(Reason::Trial), 0);
        assert_eq!(only.connect_errors(), 1, "but the error counts");

        drop(trial);
        light.record_connect(Err(&ConnectError::Connect));
        assert_eq!(only.state(), State::Probation, "with the trial free, too");
        assert_eq!(only.ejections(Reason::Trial), 0);
    });
}

#[test]
fn non_trial_progress_in_fail_static_restores_healthy() {
    run_bounded(|| async {
        let pool = pool(2, 1, 0, "2s");
        let (ejected, probation) = (upstream(&pool, 0), upstream(&pool, 1));
        eject(ejected);
        eject(probation);
        assert_eq!(mode(&pool), (0, 1));
        let mut slots = [admitted(&pool).await, admitted(&pool).await];
        if !on(&slots[0], ejected) {
            slots.swap(0, 1);
        }
        let [on_ejected, on_probation] = &mut slots;
        apply_at(probation, Event::Promote { unlock: true }, u64::MAX);
        assert_eq!(probation.state(), State::Probation);
        assert_eq!(on_probation.trial, None, "taken while ejected: no trial");

        on_probation.record_progress();

        assert_eq!(probation.state(), State::Healthy);
        assert_eq!(mode(&pool), (1, 2));
        assert!(!pool.state.fail_static(), "the pool leaves fail-static");

        on_ejected.record_progress();

        assert_eq!(ejected.state(), State::Healthy);
        assert_eq!(mode(&pool), (2, 2));
    });
}

// A `Slot` is throttled by time and its failure report is separate from its progress one, so a
// second progress is neither a no-op for good nor blocked by a failure. What still keeps a
// pre-ejection slot from restoring a connect ejection is the latch.
#[test]
fn a_repeated_progress_is_throttled_by_time_and_a_pre_ejection_slot_stays_blocked() {
    run_bounded(|| async {
        let pool = pool(1, 4, 0, "2s");
        let only = upstream(&pool, 0);
        eject(only);
        // Fail-static and still Ejected: the slot carries no trial, and was taken after the
        // ejection.
        let mut slot = admitted(&pool).await;
        assert_eq!(slot.trial, None, "taken while ejected: no trial");

        slot.record_progress();
        assert_eq!(only.state(), State::Healthy, "the first report counts");

        eject(only);
        assert!(word(only).connect_ejected);
        slot.record_progress();
        assert_eq!(
            only.state(),
            State::Ejected,
            "within 250 ms the second report is throttled, and it belongs to an earlier ejection"
        );
        tokio::time::advance(std::time::Duration::from_millis(250)).await;
        slot.record_progress();
        assert_eq!(
            only.state(),
            State::Ejected,
            "past the throttle the latch still refuses a slot taken before the ejection"
        );

        // A failure does not block a later progress of the same slot: the two flags are apart.
        let mut failed = admitted(&pool).await;
        assert_eq!(failed.trial, None, "taken while ejected: no trial");
        failed.record_failure(Failure::Broken);
        failed.record_progress();
        assert_eq!(
            only.state(),
            State::Healthy,
            "progress after the slot's failure report is evidence, and the slot is not pre-ejection"
        );
        assert!(!pool.state.fail_static());
    });
}

#[test]
fn light_connect_success_resets_the_series() {
    run_bounded(|| async {
        let pool = pool(1, 4, 0, "2s");
        let only = upstream(&pool, 0);
        for _ in 0..2 {
            admitted(&pool)
                .await
                .record_connect(Err(&ConnectError::Connect));
        }
        assert_eq!(word(only).connect, 2);

        pool.pick_light()
            .expect("below the cap")
            .record_connect(Ok(()));

        assert_eq!(word(only).connect, 0, "a light success resets the series");
        admitted(&pool)
            .await
            .record_connect(Err(&ConnectError::Connect));
        assert_eq!(
            only.state(),
            State::Healthy,
            "two, a success, one: no ejection"
        );
        assert_eq!(word(only).connect, 1);
        assert_eq!(only.ejections(Reason::Connect), 0);
    });
}

#[test]
fn slot_connect_success_resets_the_series() {
    run_bounded(|| async {
        let pool = pool(1, 4, 0, "2s");
        let only = upstream(&pool, 0);
        for _ in 0..2 {
            admitted(&pool)
                .await
                .record_connect(Err(&ConnectError::Connect));
        }
        assert_eq!(word(only).connect, 2);

        admitted(&pool).await.record_connect(Ok(()));

        assert_eq!(word(only).connect, 0, "a routed success resets the series");
        admitted(&pool)
            .await
            .record_connect(Err(&ConnectError::Connect));
        assert_eq!(
            only.state(),
            State::Healthy,
            "two, a success, one: no ejection"
        );
        assert_eq!(word(only).connect, 1);
    });
}

// The request path records through its claim, routed or light: a success must reach the upstream
// either way.
#[test]
fn claim_forwards_a_connect_success() {
    within(QUICK, || {
        let pool = pool(1, 4, 0, "2s");
        let only = upstream(&pool, 0);
        let claims = [
            (
                "slot",
                Claim::Slot(pool.try_pick().expect("the upstream is free")),
            ),
            (
                "light",
                Claim::Light(pool.pick_light().expect("below the light cap")),
            ),
        ];
        for (kind, mut claim) in claims {
            apply(only, Event::ConnectFailed(None));
            apply(only, Event::ConnectFailed(None));
            assert_eq!(word(only).connect, 2);

            claim.record_connect(Ok(()));

            assert_eq!(word(only).connect, 0, "a {kind} claim resets the series");
        }
    });
}

// A stale slot carries the round of its own trial; when another request restored Healthy and a
// later ejection opened a new probation round, neither dropping the stale slot nor recording a
// failure on it may release or fail the newer round's trial.
#[test]
fn stale_slot_round_leaves_a_newer_trial_and_probation_intact() {
    run_bounded(|| async {
        // Case 1: dropping a stale trial slot leaves a newer round's trial token taken.
        let for_drop = pool(1, 4, 0, "2s");
        let only = upstream(&for_drop, 0);
        into_probation(only);
        let stale_drop = admitted(&for_drop).await;
        let round_one = stale_drop.trial.expect("first probation grants a trial");
        admitted(&for_drop).await.record_progress();
        assert_eq!(only.state(), State::Healthy);

        into_probation(only);
        let current = admitted(&for_drop).await;
        let round_two = current.trial.expect("second probation grants a new trial");
        assert_ne!(round_one, round_two, "each ejection opens a new round");
        assert!(word(only).trial);

        drop(stale_drop);
        assert_eq!(only.state(), State::Probation);
        assert!(
            word(only).trial,
            "dropping an earlier round's slot must not release the current trial"
        );
        drop(current);

        // Case 2: recording a failure on a stale trial slot leaves a newer round in probation.
        let for_verdict = pool(1, 4, 0, "2s");
        let only = upstream(&for_verdict, 0);
        into_probation(only);
        let mut stale_fail = admitted(&for_verdict).await;
        let round_one = stale_fail.trial.expect("first probation grants a trial");
        admitted(&for_verdict).await.record_progress();
        assert_eq!(only.state(), State::Healthy);

        into_probation(only);
        let current = admitted(&for_verdict).await;
        let round_two = current.trial.expect("second probation grants a new trial");
        assert_ne!(round_one, round_two);

        stale_fail.record_failure(Failure::Broken);
        assert_eq!(
            only.state(),
            State::Probation,
            "a verdict from an earlier round must not re-eject the current probation"
        );
        assert!(word(only).trial, "the current trial token stays taken");
        assert_eq!(only.ejections(Reason::Trial), 0);
        drop((stale_fail, current));
    });
}

// In fail-static every other upstream is a candidate, so retry reports capacity exhaustion
// (`QueueFull` / `LightCap` -> 503) when the others are full, and `NoOtherUpstream` (502) only when
// no other upstream exists.
#[test]
fn retry_in_fail_static_distinguishes_full_others_from_no_other_upstream() {
    run_bounded(|| async {
        let three = pool(3, 1, 0, "2s");
        for index in 0..3 {
            eject(upstream(&three, index));
        }
        assert!(three.state.fail_static());
        let failed = upstream(&three, 0);

        let held_slots = [
            three.try_pick_excluding(failed).expect("first other"),
            three.try_pick_excluding(failed).expect("second other"),
        ];
        assert!(
            matches!(three.try_pick_excluding(failed), Err(Error::QueueFull)),
            "in fail-static, full other upstreams shed 503 instead of 502"
        );
        drop(held_slots);

        let mut held_lights = Vec::new();
        for _ in 0..(2 * LIGHT_CAP) {
            held_lights.push(
                three
                    .pick_light_excluding(failed)
                    .expect("other ejected upstreams accept light requests in fail-static"),
            );
        }
        assert!(
            matches!(three.pick_light_excluding(failed), Err(Error::LightCap)),
            "in fail-static, other upstreams at LIGHT_CAP shed 503 instead of 502"
        );
        drop(held_lights);

        let single = pool(1, 1, 0, "2s");
        let only = upstream(&single, 0);
        eject(only);
        assert!(single.state.fail_static());
        assert!(matches!(
            single.try_pick_excluding(only),
            Err(Error::NoOtherUpstream)
        ));
        assert!(matches!(
            single.pick_light_excluding(only),
            Err(Error::NoOtherUpstream)
        ));
    });
}

// The rotation counter is a free-running `fetch_add`, so it wraps at `usize::MAX`; the scan must
// reduce it with `%` before adding the offset, or the wrap becomes an overflow panic.
#[test]
fn scan_rotation_wraps_without_overflow() {
    run_bounded(|| async {
        let pool = pool(2, 4, 0, "2s");
        pool.state.rotation.store(usize::MAX - 1, Ordering::Relaxed);

        // Released after each pick, so the upstreams tie on `in_flight` and the rotation decides.
        let mut order = Vec::new();
        for _ in 0..3 {
            let slot = admitted(&pool).await;
            order.push(on(&slot, upstream(&pool, 0)));
        }

        assert_eq!(
            order,
            [true, false, true],
            "the picks alternate across the wrap"
        );
    });
}
