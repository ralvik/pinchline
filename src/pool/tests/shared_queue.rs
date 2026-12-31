//! One queue shared by the pools of several snapshots: whom the drop of a `Slot` wakes.
//!
//! A reload keeps the state of a pool and builds a second `Pool` on it, so waiters with different
//! upstreams or caps can stand in one queue. A release may wake a single waiter only while every
//! waiter could use what any other could.
//!
//! Every future is polled by hand, so a waiter that is lost shows as a wake that was never
//! counted. A reload that races a release is run by a test hook inside the drop of the `Slot`.

use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Poll, Waker};

use super::{WakeCount, into_probation, on, poll_with};
use crate::pool::{Error, Pool, PoolState, Slot, Upstream};
use crate::test_support::{one_pool_config, run_bounded};

const URL_A: &str = "http://127.0.0.1:8001";
const URL_B: &str = "http://127.0.0.1:8002";

/// A pool state and its upstreams A and B, with no `Pool` built on it yet.
fn parts() -> (Arc<PoolState>, Arc<Upstream>, Arc<Upstream>) {
    let config = one_pool_config(
        "\"m\"",
        &format!("\"{URL_A}\", \"{URL_B}\""),
        "max_in_flight = 1\n",
        "",
    )
    .expect("a valid test pool configuration");
    let (name, pool) = config
        .pools
        .get_key_value("main")
        .expect("the pool `main` is configured");
    let state = PoolState::fresh(name, pool.upstreams.len());
    let [a, b] = [0, 1].map(|index| Upstream::fresh(&pool.upstreams[index], &state));
    (state, a, b)
}

/// The pool one snapshot has on `state`: its own upstreams and its own cap.
fn view(state: &Arc<PoolState>, upstreams: &[&Arc<Upstream>], max_in_flight: u32) -> Pool {
    let config = one_pool_config(
        "\"m\"",
        &format!("\"{URL_A}\""),
        &format!("max_in_flight = {max_in_flight}\nmax_queue_depth = 8\nqueue_timeout = \"30s\"\n"),
        "",
    )
    .expect("a valid test pool configuration");
    let settings = config
        .pools
        .get("main")
        .expect("the pool `main` is configured");
    Pool::from_parts(
        settings,
        Arc::clone(state),
        upstreams.iter().map(|each| Arc::clone(each)).collect(),
    )
}

/// A request waiting for a slot, polled only by the test, with the count of its wake-ups.
struct Waiter {
    admitting: Pin<Box<dyn Future<Output = Result<Slot, Error>> + Send>>,
    woken: Arc<WakeCount>,
    waker: Waker,
}

impl Waiter {
    /// A request on `pool`, not polled yet, which it holds as a request holds its snapshot.
    fn on(pool: &Arc<Pool>) -> Self {
        let pool = Arc::clone(pool);
        let (woken, waker) = WakeCount::waker();
        Self {
            admitting: Box::pin(async move { pool.admit_slot().await }),
            woken,
            waker,
        }
    }

    /// A request on `pool` that finds no slot and is now in the queue.
    fn queued(pool: &Arc<Pool>) -> Self {
        let mut waiter = Self::on(pool);
        assert!(waiter.poll().is_none(), "no slot is free for it");
        waiter
    }

    /// Polls once: the slot if it was admitted, `None` if it still waits.
    fn poll(&mut self) -> Option<Slot> {
        match poll_with(self.admitting.as_mut(), &self.waker) {
            Poll::Ready(admitted) => Some(admitted.expect("no wait here ends in an error")),
            Poll::Pending => None,
        }
    }
}

/// The wake-ups of each waiter.
fn wakes(waiters: &[Waiter]) -> Vec<usize> {
    waiters.iter().map(|waiter| waiter.woken.get()).collect()
}

#[test]
fn a_release_with_one_pool_wakes_exactly_one_of_several_waiters() {
    run_bounded(|| async {
        let (state, a, _) = parts();
        let pool = Arc::new(view(&state, &[&a], 1));
        let held = pool.try_pick().expect("a free slot");
        let waiters = [(); 3].map(|()| Waiter::queued(&pool));

        drop(held);

        assert_eq!(
            wakes(&waiters).iter().sum::<usize>(),
            1,
            "any of them can use the slot, so one is enough: {:?}",
            wakes(&waiters)
        );
    });
}

#[test]
fn a_release_with_two_pools_wakes_every_waiter() {
    run_bounded(|| async {
        let (state, a, _) = parts();
        let old = Arc::new(view(&state, &[&a], 1));
        let held = old.try_pick().expect("a free slot");
        let new = Arc::new(view(&state, &[&a], 1));
        let mut waiters = [&old, &old, &new].map(Waiter::queued);

        drop(held);

        assert_eq!(wakes(&waiters), [1, 1, 1], "nobody knows who can use it");
        let taken = waiters[1].poll().expect("the slot is free");
        assert!(waiters[0].poll().is_none() && waiters[2].poll().is_none());

        // Nothing is lost for the ones that found the slot taken and wait again.
        drop(taken);
        assert_eq!(waiters[0].woken.get(), 2);
        assert_eq!(waiters[2].woken.get(), 2);
    });
}

#[test]
fn a_release_after_the_old_pool_is_gone_wakes_one_waiter_again() {
    run_bounded(|| async {
        let (state, a, _) = parts();
        let old = view(&state, &[&a], 1);
        let held = old.try_pick().expect("a free slot");
        let new = Arc::new(view(&state, &[&a], 1));
        drop(old);
        let waiters = [(); 3].map(|()| Waiter::queued(&new));

        drop(held);

        assert_eq!(wakes(&waiters).iter().sum::<usize>(), 1);
    });
}

// The first waiter of the queue belongs to the snapshot before a reload that added B, so it can do
// nothing with a slot freed on B; the one behind it can.
#[test]
fn a_slot_on_an_added_upstream_reaches_the_waiter_behind_an_older_one() {
    run_bounded(|| async {
        let (state, a, b) = parts();
        let old = Arc::new(view(&state, &[&a], 1));
        let _on_a = old.try_pick().expect("a free slot");
        let mut older = Waiter::queued(&old);
        let new = Arc::new(view(&state, &[&a, &b], 1));
        let on_b = new.try_pick().expect("B is free");
        assert!(on(&on_b, &b));
        let mut newer = Waiter::queued(&new);

        drop(on_b);

        assert_eq!(newer.woken.get(), 1, "the waiter that can use the slot");
        let slot = newer.poll().expect("B is free");
        assert!(on(&slot, &b));
        assert!(older.poll().is_none(), "A is still full");
    });
}

/// What a reload racing the drop of a `Slot` leaves behind.
struct Raced {
    /// The waiter of the pool the reload built.
    newer: Waiter,
    /// The slot it got in its first poll, `None` if it had to wait.
    at_once: Option<Slot>,
}

/// Two requests around the drop of a `Slot` that only the newer one can use.
///
/// The slot is on A. A and B have two slots taken each. The older request is on a pool with a cap
/// of 1, so one slot freed on A is nothing to it; the pool a reload builds has a cap of 2.
struct Race {
    state: Arc<PoolState>,
    upstreams: [Arc<Upstream>; 2],
    older: Waiter,
    raced: Arc<Mutex<Option<Raced>>>,
    _others: Vec<Slot>,
}

impl Race {
    /// The race and the slot to drop. With `trial` A is in probation and the slot holds its
    /// token, which the newer request needs: B is Healthy, so the pool is not in fail-static.
    fn new(trial: bool) -> (Self, Slot) {
        let (state, a, b) = parts();
        let before = view(&state, &[&a, &b], 2);
        let beside = |other| before.try_pick_excluding(other).expect("below the cap");
        let others = vec![beside(&a), beside(&a), beside(&b)];
        if trial {
            into_probation(&a);
        }
        let leaving = beside(&b);
        assert_eq!(leaving.trial.is_some(), trial);
        drop(before);
        let race = Self {
            older: Waiter::queued(&Arc::new(view(&state, &[&a, &b], 1))),
            state,
            upstreams: [a, b],
            raced: Arc::default(),
            _others: others,
        };
        (race, leaving)
    }

    /// The reload as a hook: builds the new pool and polls a request on it once.
    fn reload(&self) -> impl FnOnce() + Send + 'static {
        let (state, [a, b]) = (Arc::clone(&self.state), self.upstreams.clone());
        let raced = Arc::clone(&self.raced);
        move || {
            let mut newer = Waiter::on(&Arc::new(view(&state, &[&a, &b], 2)));
            // Kept with the waiter: dropped here, the slot would send a second wake-up and hide
            // the loss of the first.
            let at_once = newer.poll();
            *raced.lock().expect("the probe lock is never poisoned") =
                Some(Raced { newer, at_once });
        }
    }

    /// What [`Race::reload`] left.
    fn raced(&self) -> Raced {
        self.raced
            .lock()
            .expect("the probe lock is never poisoned")
            .take()
            .expect("the drop of the slot ran the hook")
    }

    /// Asserts that `slot` is the one freed on A, with its trial token if any.
    fn assert_freed(&self, slot: &Slot, trial: bool) {
        assert!(on(slot, &self.upstreams[0]), "trial {trial}");
        assert_eq!(slot.trial.is_some(), trial);
    }
}

// The reload comes before the slot is free: the newer request finds nothing and waits, behind the
// older one, which would be the one a single wake-up reaches.
#[test]
fn a_pool_built_before_the_slot_is_free_is_woken() {
    run_bounded(|| async {
        for trial in [false, true] {
            let (race, leaving) = Race::new(trial);
            race.state.before_slot_free(race.reload());

            drop(leaving);

            let mut raced = race.raced();
            assert!(raced.at_once.is_none(), "the slot was still taken");
            assert_eq!(raced.newer.woken.get(), 1, "trial {trial}: it was woken");
            let slot = raced.newer.poll().expect("the slot is free now");
            race.assert_freed(&slot, trial);
        }
    });
}

// The reload comes between the release of the slot and the count of the pools. Counted first, the
// new pool would be missed while its request still finds the slot taken: the one wake-up would go
// to the older request, and the newer one would wait beside a free slot.
#[test]
fn a_pool_built_between_the_release_and_the_count_loses_nothing() {
    run_bounded(|| async {
        for trial in [false, true] {
            let (race, leaving) = Race::new(trial);
            race.state.before_pool_count(race.reload());

            drop(leaving);

            let raced = race.raced();
            assert!(
                raced.at_once.is_some() || raced.newer.woken.get() > 0,
                "trial {trial}: the newer request found the slot taken and was never woken"
            );
            let slot = raced
                .at_once
                .expect("the slot is free before the pools are counted");
            race.assert_freed(&slot, trial);
        }
    });
}

// The reload comes once the drop has settled on a single wake-up, which the older request gets.
// The newer one must have found the slot, and the trial token, in its own first pick.
#[test]
fn a_pool_built_after_the_wake_up_is_chosen_finds_the_slot_free() {
    run_bounded(|| async {
        for trial in [false, true] {
            let (mut race, leaving) = Race::new(trial);
            race.state.before_queue_wake(race.reload());

            drop(leaving);

            let raced = race.raced();
            let slot = raced
                .at_once
                .unwrap_or_else(|| panic!("trial {trial}: it waits for a wake-up nobody sends"));
            race.assert_freed(&slot, trial);
            assert_eq!(race.older.woken.get(), 1, "the one wake-up");
            assert!(race.older.poll().is_none(), "it cannot use the slot");
        }
    });
}
