//! `Pool::admit`, the bounded queue and its notifications, the cooldowns seen through admission,
//! and the read-only view of every pool, on a paused clock with no I/O.
//!
//! Waiters are polled by hand: that is how a test keeps one registered, then drops it with or
//! without another poll, and tells which waiter a notification reached.

use std::pin::pin;
use std::sync::{Arc, Mutex};
use std::task::Poll;

use tokio::time::advance;

use super::{
    WakeCount, admitted, apply, eject, into_probation, ms, poll_once, poll_with, pool, upstream,
    word,
};
use crate::config::Config;
use crate::pool::health::Fields;
use crate::pool::{Error, Event, Failure, Pool, Reason, Slot, State, Upstream};
use crate::state::{Pools, Shared};
use crate::test_support::{PoolRef, run_bounded};
use crate::upstream::ConnectError;

/// Position of `upstream` in the pool's configuration order.
fn index_of(pool: &Pool, upstream: &Arc<Upstream>) -> usize {
    pool.upstreams
        .iter()
        .position(|candidate| Arc::ptr_eq(candidate, upstream))
        .expect("the slot is on an upstream of this pool")
}

#[test]
fn admit_takes_the_least_loaded_upstream_with_rotating_ties() {
    run_bounded(|| async {
        let pool = pool(3, 4, 0, "2s");

        // Every upstream idle: each call breaks the tie with the rotating offset, one step per call.
        let mut tied = Vec::new();
        for _ in 0..3 {
            let slot = admitted(&pool).await;
            tied.push(index_of(&pool, slot.upstream()));
        }
        tied.sort_unstable();
        tied.dedup();
        assert_eq!(tied.len(), 3, "ties rotate over every upstream");

        // With two upstreams, an offset that moved twice per call would land on the same one.
        let pair = super::pool(2, 4, 0, "2s");
        let first = index_of(&pair, admitted(&pair).await.upstream());
        let second = index_of(&pair, admitted(&pair).await.upstream());
        assert_ne!(first, second, "the offset moves once per call");

        // Held slots: each new one goes where the fewest are held.
        let mut held = Vec::new();
        for taken in 1..=6 {
            let loads: Vec<u32> = pool.upstreams.iter().map(|up| up.in_flight()).collect();
            let lowest = loads.iter().copied().min().expect("the pool has upstreams");
            let slot = admitted(&pool).await;
            let chosen = index_of(&pool, slot.upstream());
            assert_eq!(
                loads[chosen], lowest,
                "slot {taken} went to an upstream that was not the least loaded: {loads:?}"
            );
            held.push(slot);
        }
        for index in 0..3 {
            assert_eq!(upstream(&pool, index).in_flight(), 2);
        }
    });
}

// A tie goes to the first upstream the scan sees from its rotating start, so on a new pool,
// where the rotation starts at the first upstream, idle picks walk the configured order.
#[test]
fn ties_keep_the_first_upstream_seen_from_the_rotation() {
    run_bounded(|| async {
        let pool = pool(3, 4, 0, "2s");

        let mut order = Vec::new();
        for _ in 0..3 {
            let slot = admitted(&pool).await;
            order.push(index_of(&pool, slot.upstream()));
        }

        assert_eq!(order, [0, 1, 2]);
    });
}

// Two releases that land while two waiters are between their pick and their await must reach one
// each. A waiter not yet registered there would leave `notify_one` to store a permit, and two
// permits collapse into one: the second waiter would sleep with a slot free.
#[test]
fn two_releases_reach_two_waiters_that_failed_their_pick() {
    run_bounded(|| async {
        let pool = Arc::new(pool(1, 2, 4, "30s"));
        let held = [admitted(&pool).await, admitted(&pool).await];
        let second = Arc::new(Mutex::new(None));
        pool.state.after_failed_pick({
            let (pool, second) = (Arc::clone(&pool), Arc::clone(&second));
            move || {
                pool.state.after_failed_pick(move || drop(held));
                let mut waiter = pin!(pool.admit_slot());
                // The slot is kept outside the hook: dropped here, its release would wake the
                // first waiter and hide a lost notification.
                *second.lock().expect("the probe lock is never poisoned") =
                    Some(poll_once(waiter.as_mut()));
            }
        });

        let mut waiter = pin!(pool.admit_slot());
        let first = poll_once(waiter.as_mut());

        let second = second.lock().expect("the probe lock is never poisoned");
        assert!(
            matches!(*second, Some(Poll::Ready(Ok(_)))),
            "the second waiter takes a freed slot: {second:?}"
        );
        assert!(
            matches!(first, Poll::Ready(Ok(_))),
            "the first waiter takes the other one: {first:?}"
        );
    });
}

#[test]
fn queue_full_sheds_without_waiting() {
    run_bounded(|| async {
        let pool = pool(1, 1, 2, "2s");
        let _held = admitted(&pool).await;
        let mut first = pin!(pool.admit_slot());
        let mut second = pin!(pool.admit_slot());
        assert!(poll_once(first.as_mut()).is_pending());
        assert!(poll_once(second.as_mut()).is_pending());
        assert_eq!(pool.state.queued(), 2);

        let mut third = pin!(pool.admit_slot());
        let shed = poll_once(third.as_mut());

        assert!(
            matches!(shed, Poll::Ready(Err(Error::QueueFull))),
            "the first poll sheds: {shed:?}"
        );
        assert_eq!(pool.state.queued(), 2, "a shed request takes no position");
    });
}

#[test]
fn zero_depth_sheds_at_once() {
    run_bounded(|| async {
        let pool = pool(1, 1, 0, "2s");
        let held = admitted(&pool).await;

        let mut waiting = pin!(pool.admit_slot());
        let shed = poll_once(waiting.as_mut());

        assert!(
            matches!(shed, Poll::Ready(Err(Error::QueueFull))),
            "no queue: {shed:?}"
        );
        assert_eq!(pool.state.queued(), 0);
        drop(held);
        let again = pool.admit_slot().await;
        assert!(again.is_ok(), "a free slot is still admitted: {again:?}");
    });
}

#[test]
fn admit_times_out_after_queue_timeout() {
    run_bounded(|| async {
        let pool = pool(1, 1, 1, "2s");
        let _held = admitted(&pool).await;
        let mut waiting = pin!(pool.admit_slot());
        assert!(poll_once(waiting.as_mut()).is_pending());

        advance(ms(1_999)).await;
        assert!(
            poll_once(waiting.as_mut()).is_pending(),
            "still queued before the timeout"
        );
        assert_eq!(pool.state.queued(), 1);

        advance(ms(2)).await;
        let timed_out = poll_once(waiting.as_mut());

        assert!(
            matches!(timed_out, Poll::Ready(Err(Error::QueueTimeout))),
            "{timed_out:?}"
        );
        assert_eq!(pool.state.queued(), 0, "the position is given back");
    });
}

#[test]
fn dropped_admit_releases_its_queue_position() {
    run_bounded(|| async {
        let pool = pool(1, 1, 1, "30s");
        let _held = admitted(&pool).await;
        let mut waiting = Box::pin(pool.admit_slot());
        assert!(poll_once(waiting.as_mut()).is_pending());
        assert!(matches!(
            poll_once(Box::pin(pool.admit_slot()).as_mut()),
            Poll::Ready(Err(Error::QueueFull))
        ));

        drop(waiting);

        assert_eq!(pool.state.queued(), 0, "freed in the drop itself");
        let mut next = Box::pin(pool.admit_slot());
        assert!(
            poll_once(next.as_mut()).is_pending(),
            "the freed position is taken by the next arrival"
        );
        assert_eq!(pool.state.queued(), 1);
    });
}

#[test]
fn a_slot_drop_wakes_one_waiter() {
    run_bounded(|| async {
        let pool = pool(1, 1, 4, "30s");
        let held = admitted(&pool).await;
        let (first_count, first_waker) = WakeCount::waker();
        let (second_count, second_waker) = WakeCount::waker();
        let mut first = pin!(pool.admit_slot());
        let mut second = pin!(pool.admit_slot());
        assert!(poll_with(first.as_mut(), &first_waker).is_pending());
        assert!(poll_with(second.as_mut(), &second_waker).is_pending());

        drop(held);

        assert_eq!(
            first_count.get() + second_count.get(),
            1,
            "one released slot wakes exactly one waiter"
        );
        let (mut woken, woken_waker, mut other, other_count, other_waker) =
            if first_count.get() == 1 {
                (first, first_waker, second, second_count, second_waker)
            } else {
                (second, second_waker, first, first_count, first_waker)
            };
        let slot = match poll_with(woken.as_mut(), &woken_waker) {
            Poll::Ready(Ok(slot)) => slot,
            polled => panic!("the woken waiter takes the slot: {polled:?}"),
        };
        assert!(poll_with(other.as_mut(), &other_waker).is_pending());

        drop(slot);

        assert_eq!(other_count.get(), 1, "the next release wakes the other one");
        assert!(matches!(
            poll_with(other.as_mut(), &other_waker),
            Poll::Ready(Ok(_))
        ));
        assert_eq!(pool.state.queued(), 0);
    });
}

#[test]
fn notify_one_permit_of_a_dropped_waiter_is_forwarded() {
    run_bounded(|| async {
        let pool = pool(1, 1, 4, "30s");
        let held = admitted(&pool).await;
        let (first_count, first_waker) = WakeCount::waker();
        let (second_count, second_waker) = WakeCount::waker();
        let mut first = Box::pin(pool.admit_slot());
        let mut second = Box::pin(pool.admit_slot());
        assert!(poll_with(first.as_mut(), &first_waker).is_pending());
        assert!(poll_with(second.as_mut(), &second_waker).is_pending());

        drop(held);
        assert_eq!(first_count.get() + second_count.get(), 1);
        // The woken waiter goes away before it is polled again, as a client that disconnects.
        let (mut survivor, survivor_count, survivor_waker) = if first_count.get() == 1 {
            drop(first);
            (second, second_count, second_waker)
        } else {
            drop(second);
            (first, first_count, first_waker)
        };

        assert_eq!(
            survivor_count.get(),
            1,
            "the notification of the dropped waiter is forwarded to the next one"
        );
        assert!(matches!(
            poll_with(survivor.as_mut(), &survivor_waker),
            Poll::Ready(Ok(_))
        ));
        assert_eq!(pool.state.queued(), 0);
    });
}

#[test]
fn notify_waiters_reaches_waiters_registered_before_it() {
    run_bounded(|| async {
        let pool = pool(1, 1, 4, "30s");
        let queue = &pool.state.queue;
        // Created, never polled nor enabled.
        let mut before = pin!(queue.notified());

        queue.notify_waiters();
        let mut after = pin!(queue.notified());

        assert!(poll_once(before.as_mut()).is_ready());
        assert!(
            poll_once(after.as_mut()).is_pending(),
            "notify_waiters leaves no permit behind"
        );
    });
}

#[test]
fn notify_one_to_an_enabled_waiter_dropped_without_a_poll_is_forwarded() {
    run_bounded(|| async {
        let pool = pool(1, 1, 4, "30s");
        let queue = &pool.state.queue;
        let mut first = Box::pin(queue.notified());
        let mut second = Box::pin(queue.notified());
        first.as_mut().enable();
        second.as_mut().enable();

        queue.notify_one();
        drop(first);

        assert!(
            poll_once(second.as_mut()).is_ready(),
            "the permit given to an enabled waiter that was never polled moves on"
        );
    });
}

#[test]
fn a_slot_released_at_the_queue_timeout_is_taken_or_forwarded_never_lost() {
    run_bounded(|| async {
        let pool = pool(1, 1, 4, "2s");

        // At the same instant: the first waiter's deadline fires and a slot is released.
        let held = admitted(&pool).await;
        let (_, first_waker) = WakeCount::waker();
        let (second_count, second_waker) = WakeCount::waker();
        let mut first = pin!(pool.admit_slot());
        assert!(poll_with(first.as_mut(), &first_waker).is_pending());
        advance(ms(1_000)).await;
        let mut second = pin!(pool.admit_slot());
        assert!(poll_with(second.as_mut(), &second_waker).is_pending());
        advance(ms(1_000)).await;
        drop(held);

        match poll_with(first.as_mut(), &first_waker) {
            Poll::Ready(Ok(slot)) => {
                assert!(poll_with(second.as_mut(), &second_waker).is_pending());
                drop(slot);
                assert!(second_count.get() >= 1, "the next release wakes the second");
            }
            Poll::Ready(Err(Error::QueueTimeout)) => {
                assert!(
                    second_count.get() >= 1,
                    "a waiter that timed out holding the notification forwards it"
                );
            }
            other => panic!("the first waiter takes the slot or times out: {other:?}"),
        }
        assert!(matches!(
            poll_with(second.as_mut(), &second_waker),
            Poll::Ready(Ok(_))
        ));
        assert_eq!(pool.state.queued(), 0);

        // The deadline first, then the release: the release reaches the waiter still queued.
        let held = admitted(&pool).await;
        let (_, first_waker) = WakeCount::waker();
        let (second_count, second_waker) = WakeCount::waker();
        let mut first = pin!(pool.admit_slot());
        assert!(poll_with(first.as_mut(), &first_waker).is_pending());
        advance(ms(1_000)).await;
        let mut second = pin!(pool.admit_slot());
        assert!(poll_with(second.as_mut(), &second_waker).is_pending());
        advance(ms(1_001)).await;
        assert!(matches!(
            poll_with(first.as_mut(), &first_waker),
            Poll::Ready(Err(Error::QueueTimeout))
        ));
        drop(held);
        assert_eq!(second_count.get(), 1);
        assert!(matches!(
            poll_with(second.as_mut(), &second_waker),
            Poll::Ready(Ok(_))
        ));
    });
}

#[test]
fn a_local_connect_release_is_not_repeated_by_the_drop() {
    run_bounded(|| async {
        for local in [ConnectError::ConnectLocal, ConnectError::LookupShed] {
            let pool = pool(1, 4, 0, "2s");
            let only = upstream(&pool, 0);
            into_probation(only);
            let mut first = admitted(&pool).await;
            let round = first.trial.expect("fail-static gives the free trial first");

            first.record_connect(Err(&local));

            assert_eq!(first.trial, None, "{local:?}: the release takes the token");
            assert!(!word(only).trial, "{local:?}: released at once");
            assert_eq!(only.connect_errors(), 1, "{local:?}: counted");
            assert_eq!(word(only).state, State::Probation, "{local:?}: no verdict");

            let second = admitted(&pool).await;
            assert_eq!(
                second.trial,
                Some(round),
                "{local:?}: same round, new owner"
            );

            drop(first);

            assert!(
                word(only).trial,
                "{local:?}: the drop of the first must not release the token of the second"
            );
            let third = admitted(&pool).await;
            assert_eq!(third.trial, None, "{local:?}: the token is still taken");
            drop(second);
            assert!(!word(only).trial, "{local:?}: its owner releases it");
            drop(third);
        }
    });
}

#[test]
fn cooldown_elapses_into_probation_at_exactly_five_seconds() {
    run_bounded(|| async {
        let pool = pool(1, 4, 0, "2s");
        let only = upstream(&pool, 0);
        advance(ms(1_000)).await;
        eject(only);

        advance(ms(4_999)).await;
        let early = admitted(&pool).await;
        assert_eq!(only.state(), State::Ejected, "1 ms before the cooldown");
        assert_eq!(early.trial, None);
        drop(early);

        advance(ms(1)).await;
        let promoted = admitted(&pool).await;
        assert_eq!(only.state(), State::Probation, "the pick promotes at 5 s");
        assert!(promoted.trial.is_some(), "and takes the trial");
    });
}

/// Waits `cooldown - 1` ms (still ejected, no trial), then 1 ms (promoted, trial taken), and
/// returns the trial slot.
async fn trial_after(pool: &Pool, cooldown: u64) -> Slot {
    let only = upstream(pool, 0);
    advance(ms(cooldown - 1)).await;
    let early = admitted(pool).await;
    assert_eq!(
        only.state(),
        State::Ejected,
        "1 ms before the {cooldown} ms cooldown"
    );
    assert_eq!(early.trial, None);
    drop(early);
    advance(ms(1)).await;
    let trial = admitted(pool).await;
    assert_eq!(
        only.state(),
        State::Probation,
        "promoted after {cooldown} ms"
    );
    assert!(trial.trial.is_some(), "the trial after {cooldown} ms");
    trial
}

#[test]
fn failed_trial_reejects_for_ten_seconds() {
    run_bounded(|| async {
        let pool = pool(1, 4, 0, "2s");
        let only = upstream(&pool, 0);
        advance(ms(1_000)).await;
        eject(only);
        let mut trial = trial_after(&pool, 5_000).await;

        // A connect that succeeds keeps the token: the verdict comes later, from the body.
        trial.record_connect(Ok(()));
        assert!(trial.trial.is_some() && word(only).trial);

        trial.record_failure(Failure::Broken);

        assert_eq!(trial.trial, None, "the verdict takes the token");
        assert_eq!(
            word(only),
            Fields {
                state: State::Ejected,
                unlocked: false,
                trial: false,
                level: 2,
                connect: 0,
                silent: 0,
                check: 0,
                // The first ejection was a connect one, and a failed trial keeps its latch.
                connect_ejected: true,
                at: 6_000,
            }
        );
        assert_eq!(only.ejections(Reason::Trial), 1);
        // Each reason has a counter of its own: the trial's verdict lands on none of the others.
        assert_eq!(only.ejections(Reason::Connect), 1, "the first ejection");
        assert_eq!(only.ejections(Reason::NoProgress), 0);
        assert_eq!(only.ejections(Reason::Check), 0);
        drop(trial);
        assert_eq!(only.ejections(Reason::Trial), 1, "one verdict per slot");
        assert_eq!(only.state(), State::Ejected);

        drop(trial_after(&pool, 10_000).await);
    });
}

#[test]
fn cooldown_caps_at_sixty_seconds() {
    run_bounded(|| async {
        let pool = pool(1, 4, 0, "2s");
        let only = upstream(&pool, 0);
        advance(ms(1_000)).await;
        eject(only);

        for cooldown in [5_000, 10_000, 20_000, 40_000, 60_000, 60_000] {
            let mut trial = trial_after(&pool, cooldown).await;
            trial.record_failure(Failure::Broken);
        }
        assert_eq!(only.ejections(Reason::Trial), 6);
        assert_eq!(word(only).level, 5);
    });
}

#[test]
fn cooldown_resets_after_ten_minutes_without_ejection() {
    run_bounded(|| async {
        // Quiet time since the last ejection, then the cooldown of the next one.
        for (quiet, cooldown) in [(600_000, 5_000), (599_999, 10_000)] {
            let pool = pool(1, 4, 0, "2s");
            let only = upstream(&pool, 0);
            advance(ms(1_000)).await;
            eject(only);
            let mut trial = trial_after(&pool, 5_000).await;
            trial.record_progress();
            assert_eq!(only.state(), State::Healthy, "the trial passed");
            drop(trial);

            advance(ms(quiet - 5_000)).await;
            eject(only);
            drop(trial_after(&pool, cooldown).await);
        }
    });
}

#[test]
fn ejection_at_the_clock_origin_doubles_the_next_cooldown() {
    run_bounded(|| async {
        let pool = pool(1, 4, 0, "2s");
        let only = upstream(&pool, 0);
        eject(only);
        assert_eq!(word(only).at, 0, "ejected at the base instant itself");

        let mut trial = trial_after(&pool, 5_000).await;
        trial.record_failure(Failure::Broken);
        assert_eq!(
            word(only).level,
            2,
            "an ejection at time zero is not *never*"
        );

        drop(trial_after(&pool, 10_000).await);
    });
}

#[test]
fn a_released_trial_wakes_a_waiter_that_takes_it() {
    run_bounded(|| async {
        let pool = pool(2, 1, 4, "30s");
        let (healthy, probation) = (upstream(&pool, 0), upstream(&pool, 1));
        into_probation(probation);
        let _full = pool
            .try_pick_excluding(probation)
            .expect("the Healthy upstream is free");
        let trial = admitted(&pool).await;
        assert!(Arc::ptr_eq(trial.upstream(), probation) && trial.trial.is_some());
        let (count, waker) = WakeCount::waker();
        let mut waiting = pin!(pool.admit_slot());
        assert!(
            poll_with(waiting.as_mut(), &waker).is_pending(),
            "a probation with its trial taken is not eligible"
        );

        drop(trial);

        assert_eq!(count.get(), 1, "the release wakes one waiter");
        match poll_with(waiting.as_mut(), &waker) {
            Poll::Ready(Ok(slot)) => {
                assert!(Arc::ptr_eq(slot.upstream(), probation));
                assert!(slot.trial.is_some(), "the woken waiter takes the trial");
            }
            other => panic!("the waiter is admitted: {other:?}"),
        }
        assert_eq!(healthy.in_flight(), 1);
    });
}

#[test]
fn entering_fail_static_wakes_waiters() {
    run_bounded(|| async {
        let pool = pool(2, 1, 4, "30s");
        let (last, ejected) = (upstream(&pool, 0), upstream(&pool, 1));
        eject(ejected);
        let mut on_last = admitted(&pool).await;
        assert!(
            Arc::ptr_eq(on_last.upstream(), last),
            "only one is eligible"
        );
        apply(last, Event::ConnectFailed(None));
        apply(last, Event::ConnectFailed(None));
        let (count, waker) = WakeCount::waker();
        let mut waiting = pin!(pool.admit_slot());
        assert!(poll_with(waiting.as_mut(), &waker).is_pending());

        on_last.record_connect(Err(&ConnectError::Connect));

        assert!(pool.state.fail_static(), "no Healthy upstream is left");
        assert!(count.get() >= 1, "entering fail-static wakes the waiters");
        match poll_with(waiting.as_mut(), &waker) {
            Poll::Ready(Ok(slot)) => assert!(Arc::ptr_eq(slot.upstream(), ejected)),
            other => panic!("in fail-static every upstream serves: {other:?}"),
        }
    });
}

#[test]
fn promotion_wakes_waiters_that_can_take_the_trial() {
    run_bounded(|| async {
        let pool = pool(2, 1, 4, "30s");
        let (healthy, ejected) = (upstream(&pool, 0), upstream(&pool, 1));
        eject(ejected);
        let _full = admitted(&pool).await;
        assert_eq!(healthy.in_flight(), 1);
        let (count, waker) = WakeCount::waker();
        let mut waiting = pin!(pool.admit_slot());
        assert!(poll_with(waiting.as_mut(), &waker).is_pending());
        advance(ms(5_000)).await;
        let before = count.get();

        // Any pick that reads the upstream promotes it; a light one cannot take the trial itself.
        let light = pool
            .pick_light()
            .expect("the Healthy upstream takes light requests");

        assert!(Arc::ptr_eq(light.upstream(), healthy));
        assert_eq!(ejected.state(), State::Probation);
        assert!(count.get() > before, "the promotion wakes the waiters");
        match poll_with(waiting.as_mut(), &waker) {
            Poll::Ready(Ok(slot)) => {
                assert!(Arc::ptr_eq(slot.upstream(), ejected));
                assert!(slot.trial.is_some());
            }
            other => panic!("the waiter takes the trial: {other:?}"),
        }
    });
}

#[test]
fn a_health_transition_wakes_every_waiter() {
    run_bounded(|| async {
        let pool = pool(2, 1, 4, "30s");
        let other = upstream(&pool, 1);
        let _first = admitted(&pool).await;
        let _second = admitted(&pool).await;
        let (first_count, first_waker) = WakeCount::waker();
        let (second_count, second_waker) = WakeCount::waker();
        let mut first = pin!(pool.admit_slot());
        let mut second = pin!(pool.admit_slot());
        assert!(poll_with(first.as_mut(), &first_waker).is_pending());
        assert!(poll_with(second.as_mut(), &second_waker).is_pending());

        apply(other, Event::ConnectFailed(None));
        assert_eq!(
            (first_count.get(), second_count.get()),
            (0, 0),
            "a counter that moves is not a change of state"
        );
        apply(other, Event::ConnectFailed(None));
        apply(other, Event::ConnectFailed(None));

        assert_eq!(other.state(), State::Ejected);
        assert!(
            first_count.get() >= 1 && second_count.get() >= 1,
            "every waiter"
        );
        assert!(poll_with(first.as_mut(), &first_waker).is_pending());
        assert!(poll_with(second.as_mut(), &second_waker).is_pending());
        let seen = (first_count.get(), second_count.get());

        apply(other, Event::Progress(other.status().picked_at()));

        assert!(
            first_count.get() > seen.0 && second_count.get() > seen.1,
            "every change of state wakes every waiter"
        );
    });
}

#[test]
fn queue_wait_is_observed_once_per_admission() {
    run_bounded(|| async {
        let pool = pool(2, 1, 2, "2s");
        let (first, second) = (upstream(&pool, 0), upstream(&pool, 1));
        let queue_wait = pool.state.queue_wait();

        let fast = admitted(&pool).await;
        let _other = admitted(&pool).await;
        assert_eq!(queue_wait.count(), 2, "the fast path is observed");
        assert_eq!(queue_wait.sum().to_bits(), 0.0_f64.to_bits(), "as zero");

        let mut waiting = pin!(pool.admit_slot());
        assert!(poll_once(waiting.as_mut()).is_pending());
        advance(ms(300)).await;
        drop(fast);
        let queued = match poll_once(waiting.as_mut()) {
            Poll::Ready(Ok(slot)) => slot,
            other => panic!("the waiter is admitted: {other:?}"),
        };
        assert_eq!(queue_wait.count(), 3);
        assert!(
            (queue_wait.sum() - 0.3).abs() < 1e-9,
            "the wait in the queue: {}",
            queue_wait.sum()
        );
        assert_eq!(
            queue_wait.bucket_counts(),
            vec![2, 0, 0, 0, 0, 0, 1, 0, 0, 0],
            "two zeros in the first bucket, 0.3 s in le=0.5"
        );

        // Shed requests are not observed, neither on a full queue nor on a timeout.
        let mut late = [Box::pin(pool.admit_slot()), Box::pin(pool.admit_slot())];
        for waiter in &mut late {
            assert!(poll_once(waiter.as_mut()).is_pending());
        }
        assert!(matches!(
            poll_once(pin!(pool.admit_slot())),
            Poll::Ready(Err(Error::QueueFull))
        ));
        advance(ms(2_001)).await;
        for waiter in &mut late {
            assert!(matches!(
                poll_once(waiter.as_mut()),
                Poll::Ready(Err(Error::QueueTimeout))
            ));
        }
        assert_eq!(queue_wait.count(), 3);

        // A retry pick belongs to a request already admitted: not observed again.
        let excluded = if Arc::ptr_eq(queued.upstream(), first) {
            second
        } else {
            first
        };
        drop(queued);
        let retry = pool.try_pick_excluding(excluded);
        assert!(retry.is_ok(), "{retry:?}");
        assert_eq!(queue_wait.count(), 3);
    });
}

#[test]
fn connect_errors_count_every_error_and_an_ejection_counts_once() {
    run_bounded(|| async {
        let pool = pool(2, 8, 0, "2s");
        let (target, other) = (upstream(&pool, 0), upstream(&pool, 1));
        let on_target = || {
            pool.try_pick_excluding(other)
                .expect("the target is the only other upstream")
        };
        // (error, connect_errors after, the consecutive count in the word after)
        let script = [
            (ConnectError::ConnectLocal, 1, 0),
            (ConnectError::LookupShed, 2, 0),
            (ConnectError::Connect, 3, 1),
            (ConnectError::ConnectLocal, 4, 1),
            (ConnectError::LookupShed, 5, 1),
            (ConnectError::Connect, 6, 2),
        ];
        for (error, errors, connect) in script {
            let mut slot = on_target();
            slot.record_connect(Err(&error));
            assert_eq!(target.connect_errors(), errors, "after {error:?}");
            assert_eq!(word(target).connect, connect, "after {error:?}");
            assert_eq!(target.state(), State::Healthy, "after {error:?}");
            assert_eq!(target.in_flight(), 1);
        }

        let mut last = on_target();
        last.record_connect(Err(&ConnectError::Connect));
        assert_eq!(target.connect_errors(), 7);
        assert_eq!(
            target.state(),
            State::Ejected,
            "the third remote failure ejects"
        );
        assert_eq!(target.ejections(Reason::Connect), 1);
        last.record_connect(Err(&ConnectError::Connect));
        assert_eq!(target.connect_errors(), 8, "every error counts");
        assert_eq!(
            target.ejections(Reason::Connect),
            1,
            "the ejection counts once"
        );
        for reason in [Reason::NoProgress, Reason::Check, Reason::Trial] {
            assert_eq!(target.ejections(reason), 0, "{reason:?}");
        }
        drop(last);
        assert_eq!(target.in_flight(), 0);

        // Light requests count too.
        let light = pool
            .pick_light_excluding(target)
            .expect("the other upstream takes light requests");
        light.record_connect(Err(&ConnectError::ConnectLocal));
        light.record_connect(Err(&ConnectError::Connect));
        assert_eq!(other.connect_errors(), 2);
        assert_eq!(
            word(other).connect,
            1,
            "only the remote one is in the series"
        );
        light.record_connect(Err(&ConnectError::LookupShed));
        assert_eq!(other.connect_errors(), 3, "a shed lookup counts");
        assert_eq!(
            word(other).connect,
            1,
            "a shed lookup is local: not in the series"
        );
    });
}

// The reasons are the label set of `pinchline_upstream_ejections_total`: each has its own position
// in the counters and its own label, in the order of the label set.
#[test]
fn every_ejection_reason_has_its_own_counter_and_label() {
    assert_eq!(Reason::ALL.map(Reason::index), [0, 1, 2, 3]);
    assert_eq!(
        Reason::ALL.map(Reason::label),
        ["connect", "no_progress", "check", "trial"]
    );
}

/// Pool `a` of one upstream and pool `b` of two, with one slot per upstream and room in the
/// queue, and the view of both.
fn two_pools() -> (Arc<Shared>, Pools) {
    let config = Config::parse(
        "listen_addr = \"127.0.0.1:0\"\n\n\
         [pools.a]\nmodels = [\"m\"]\nupstreams = [\"http://127.0.0.1:8001\"]\n\
         max_in_flight = 1\nmax_queue_depth = 2\nqueue_timeout = \"30s\"\n\n\
         [pools.b]\nmodels = [\"n\"]\n\
         upstreams = [\"http://127.0.0.1:8002\", \"http://127.0.0.1:8003\"]\n\
         max_in_flight = 1\nmax_queue_depth = 2\nqueue_timeout = \"30s\"\n",
        &|_name: &str| None,
    )
    .expect("a valid configuration of two pools");
    let shared = Arc::new(Shared::new(&config));
    let pools = Pools::new(Arc::clone(&shared));
    (shared, pools)
}

/// The pool of `shared` named `name`.
fn named(shared: &Shared, name: &str) -> PoolRef {
    let index = shared
        .snapshot
        .load_full()
        .pools
        .iter()
        .position(|pool| pool.state().name().as_str() == name)
        .expect("the pool is configured");
    PoolRef::of(shared, index)
}

#[test]
fn the_view_counts_the_queues_of_every_pool() {
    run_bounded(|| async {
        let (shared, pools) = two_pools();
        let (a, b) = (named(&shared, "a"), named(&shared, "b"));
        let _full = [admitted(&a).await, admitted(&b).await, admitted(&b).await];

        let mut on_b = pin!(b.admit_slot());
        assert!(poll_once(on_b.as_mut()).is_pending());
        assert_eq!(pools.queued(), 1, "a waiter of the second pool counts");

        let mut on_a = pin!(a.admit_slot());
        assert!(poll_once(on_a.as_mut()).is_pending());
        assert_eq!(pools.queued(), 2, "the queues of both pools add up");
    });
}

#[test]
fn the_view_knows_no_unknown_pool() {
    let (_shared, pools) = two_pools();

    assert_eq!(pools.fail_static("a"), Some(false));
    assert_eq!(pools.fail_static("nope"), None);
}

#[test]
fn the_view_knows_no_unknown_upstream() {
    let (_shared, pools) = two_pools();

    assert!(pools.upstream("127.0.0.1:8003").is_some());
    assert!(pools.upstream("127.0.0.1:9").is_none());
}

// The view of an upstream reads that upstream, not the first one of the snapshot, and each of
// its counters reads its own figure.
#[test]
fn an_upstream_view_reads_the_slots_and_light_requests_of_its_upstream() {
    run_bounded(|| async {
        let (shared, pools) = two_pools();
        let b = named(&shared, "b");
        let _on_a = admitted(&named(&shared, "a")).await;
        let _slots = [admitted(&b).await, admitted(&b).await];
        let light = b.pick_light().expect("below the light cap");
        let id = light.upstream().config().identity().as_str();

        let view = pools
            .upstream(id)
            .expect("the upstream of the light request");

        assert_eq!(view.in_flight(), 1, "{id}: slots");
        assert_eq!(view.light(), 1, "{id}: light requests");
    });
}
