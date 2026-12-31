//! Races on real threads: the health word under contention, the count of Healthy upstreams under
//! the pool's lock, the order of a slot's release, and admission under load.
//!
//! Every race runs under `within`: a lost wake-up or a deadlock fails the test instead of
//! hanging the suite. Times that matter come from `Clock::fixed`; the hammers use a real clock
//! only for their queue timeouts, never a sleep. Two races are driven on one thread by a test
//! hook instead, because the interleaving they need is a single point in the code.

use std::pin::pin;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Mutex, TryLockError};
use std::task::{Poll, Wake, Waker};
use std::thread;
use std::time::{Duration, Instant};

use super::{
    Capture, QUICK, Xorshift, apply, apply_at, eject, healthy, into_probation, mode, poll_once,
    poll_with, pool, runtime, upstream, within, word,
};
use crate::pool::{Error, Event, Failure, LIGHT_CAP, Pool, Reason, Slot, State, Upstream, since};
use crate::test_support::{run_bounded, subscribe};
use crate::upstream::ConnectError;

/// Real-time ceiling of one race; the work itself takes well under a second.
///
/// On a busy machine each `yield_now` can hand the core to another process for a millisecond or
/// more, so the number of yields sets how long a race takes there: keep it small.
const LIMIT: Duration = Duration::from_secs(60);

/// How long a waiter may take to show in the queue; it takes microseconds.
const QUEUED_WITHIN: Duration = Duration::from_secs(5);

/// Admits on a runtime of the calling thread.
fn admit(pool: &Pool) -> Result<Slot, Error> {
    runtime().block_on(pool.admit_slot())
}

/// Index of the upstream a slot is on.
fn index_of(pool: &Pool, slot: &Slot) -> usize {
    pool.upstreams
        .iter()
        .position(|candidate| Arc::ptr_eq(candidate, slot.upstream()))
        .expect("the slot is on an upstream of this pool")
}

/// The pool's mode agrees with its words: the count is the number of Healthy words, the gauge
/// copies "the count is zero", and every crossing moved the sequence once (it starts at 0, out
/// of fail-static).
fn assert_mode_matches_the_words(pool: &Pool) {
    let healthy_words = pool
        .upstreams
        .iter()
        .filter(|upstream| upstream.status().is_healthy())
        .count();
    let (healthy, seq) = mode(pool);
    assert_eq!(healthy, healthy_words, "the count of Healthy upstreams");
    assert_eq!(
        pool.state.fail_static(),
        healthy == 0,
        "the gauge copies the mode"
    );
    assert_eq!(
        seq % 2 == 1,
        healthy == 0,
        "seq {seq}: one step per crossing"
    );
}

#[test]
fn concurrent_third_failures_eject_once() {
    within(LIMIT, || {
        const THREADS: usize = 4;
        const ROUNDS: u64 = 200;
        let pool = pool(2, 4, 0, "2s");
        let target = upstream(&pool, 0);
        for round in 0..ROUNDS {
            let now = round * 1_000_000;
            apply_at(target, Event::ConnectFailed(None), now);
            apply_at(target, Event::ConnectFailed(None), now);
            assert_eq!(word(target).connect, 2);
            let start = Barrier::new(THREADS);
            let ejected = AtomicUsize::new(0);

            thread::scope(|scope| {
                for _ in 0..THREADS {
                    scope.spawn(|| {
                        start.wait();
                        let new = apply_at(target, Event::ConnectFailed(None), now);
                        if new.is_some_and(|new| new.decode().state == State::Ejected) {
                            ejected.fetch_add(1, Ordering::SeqCst);
                        }
                    });
                }
            });

            assert_eq!(ejected.load(Ordering::SeqCst), 1, "round {round}");
            assert_eq!(target.ejections(Reason::Connect), round + 1);
            assert_eq!(mode(&pool), (1, 0), "round {round}: one Healthy left");
            apply_at(target, Event::Progress(target.status().picked_at()), now);
            assert_eq!(mode(&pool), (2, 0));
        }
    });
}

#[test]
fn three_concurrent_connect_failures_from_zero_eject_once() {
    within(LIMIT, || {
        const ROUNDS: u64 = 200;
        let pool = pool(2, 4, 0, "2s");
        let (target, other) = (upstream(&pool, 0), upstream(&pool, 1));
        for round in 0..ROUNDS {
            assert_eq!(word(target).connect, 0);
            let slots: Vec<Slot> = (0..3)
                .map(|_| pool.try_pick_excluding(other).expect("the target is free"))
                .collect();
            let start = Barrier::new(3);

            thread::scope(|scope| {
                for mut slot in slots {
                    let start = &start;
                    scope.spawn(move || {
                        start.wait();
                        slot.record_connect(Err(&ConnectError::Connect));
                    });
                }
            });

            assert_eq!(target.state(), State::Ejected, "round {round}: three eject");
            assert_eq!(
                target.ejections(Reason::Connect),
                round + 1,
                "round {round}"
            );
            assert_eq!(target.connect_errors(), 3 * (round + 1));
            assert_eq!(mode(&pool), (1, 0), "round {round}: healthy - 1, once");
            assert_eq!(target.in_flight(), 0);
            apply(target, Event::Progress(target.status().picked_at()));
        }
    });
}

#[test]
fn promotion_never_acts_on_a_newer_ejection() {
    within(LIMIT, || {
        const ROUNDS: u64 = 500;
        let pool = pool(1, 4, 0, "2s");
        let only = upstream(&pool, 0);
        let mut rng = Xorshift::new(7);
        for round in 0..ROUNDS {
            // Far apart, so every round starts again at level 1 with a 5 s cooldown.
            let ejected_at = (round + 1) * 1_000_000;
            if !only.status().is_healthy() {
                apply_at(only, Event::Progress(only.status().picked_at()), ejected_at);
            }
            for _ in 0..3 {
                apply_at(only, Event::ConnectFailed(None), ejected_at);
            }
            assert_eq!(word(only).at, ejected_at);
            let promote_at = ejected_at + 5_000;
            let start = Barrier::new(2);
            let delay = rng.below(400);

            thread::scope(|scope| {
                // A pick whose clock was read when only the first ejection had happened.
                scope.spawn(|| {
                    start.wait();
                    for _ in 0..delay {
                        std::hint::spin_loop();
                    }
                    apply_at(only, Event::Promote { unlock: true }, promote_at);
                });
                // Promotes, takes the trial and fails it at the same instant: a newer ejection.
                scope.spawn(|| {
                    start.wait();
                    apply_at(only, Event::Promote { unlock: true }, promote_at);
                    let trial = apply_at(only, Event::TakeTrial, promote_at)
                        .expect("the trial of the round is free");
                    apply_at(only, Event::Failed(Some(trial.round())), promote_at)
                        .expect("the trial's verdict ejects");
                });
            });

            let fields = word(only);
            assert_eq!(
                (fields.state, fields.level, fields.at),
                (State::Ejected, 2, promote_at),
                "round {round}: the late promotion must not act on the newer ejection"
            );
        }
    });
}

#[test]
fn one_trial_per_round_under_contention() {
    within(LIMIT, || {
        const THREADS: usize = 8;
        const ROUNDS: usize = 100;
        let pool = pool(1, 64, 0, "2s");
        let only = upstream(&pool, 0);
        into_probation(only);
        let mut last_round = None;
        for round in 0..ROUNDS {
            let start = Barrier::new(THREADS);
            let slots: Vec<Slot> = thread::scope(|scope| {
                let workers: Vec<_> = (0..THREADS)
                    .map(|_| {
                        scope.spawn(|| {
                            start.wait();
                            admit(&pool)
                        })
                    })
                    .collect();
                workers
                    .into_iter()
                    .map(|worker| {
                        worker
                            .join()
                            .expect("the worker does not panic")
                            .expect("fail-static admits on the only upstream")
                    })
                    .collect()
            });

            let trials: Vec<_> = slots.iter().filter_map(|slot| slot.trial).collect();
            assert_eq!(trials.len(), 1, "round {round}: one trial");
            assert_ne!(Some(trials[0]), last_round, "round {round}: a new round");
            last_round = Some(trials[0]);
            assert!(word(only).trial);
            let mut slots = slots;
            let holder = slots
                .iter_mut()
                .find(|slot| slot.trial.is_some())
                .expect("one slot holds the trial");
            holder.record_failure(Failure::Broken);
            drop(slots);
            assert_eq!(only.state(), State::Ejected);
            assert!(!word(only).trial);
            apply_at(only, Event::Promote { unlock: true }, u64::MAX);
        }
    });
}

#[test]
fn no_token_on_a_healthy_upstream_under_contention() {
    within(LIMIT, || {
        const THREADS: usize = 8;
        const ROUNDS: usize = 100;
        let pool = pool(1, 64, 0, "2s");
        let only = upstream(&pool, 0);
        for round in 0..ROUNDS {
            into_probation(only);
            let start = Barrier::new(THREADS + 1);
            let slots: Vec<Slot> = thread::scope(|scope| {
                let workers: Vec<_> = (0..THREADS)
                    .map(|_| {
                        scope.spawn(|| {
                            start.wait();
                            admit(&pool)
                        })
                    })
                    .collect();
                scope.spawn(|| {
                    start.wait();
                    apply(only, Event::Progress(only.status().picked_at()));
                });
                workers
                    .into_iter()
                    .map(|worker| {
                        worker
                            .join()
                            .expect("the worker does not panic")
                            .expect("a Healthy or fail-static upstream admits")
                    })
                    .collect()
            });

            assert!(
                slots.iter().filter(|slot| slot.trial.is_some()).count() <= 1,
                "round {round}"
            );
            let fields = word(only);
            assert_eq!(fields.state, State::Healthy, "round {round}");
            assert!(
                !fields.trial,
                "round {round}: no token on a Healthy upstream"
            );
            drop(slots);
            assert_eq!(
                word(only),
                fields,
                "round {round}: a stale release changes nothing"
            );
            assert_eq!(only.in_flight(), 0);
            let after = admit(&pool).expect("Healthy");
            assert_eq!(
                after.trial, None,
                "round {round}: a Healthy upstream gives no token"
            );
        }
    });
}

#[test]
fn healthy_count_matches_the_words_after_a_crossing_storm() {
    within(LIMIT, || {
        const THREADS: u64 = 8;
        const STEPS: u64 = 5_000;
        let pool = pool(4, 4, 0, "2s");
        let start = Barrier::new(usize::try_from(THREADS).expect("small"));

        thread::scope(|scope| {
            for id in 0..THREADS {
                let (pool, start) = (&pool, &start);
                scope.spawn(move || {
                    let mut rng = Xorshift::new(id);
                    start.wait();
                    for _ in 0..STEPS {
                        let target = upstream(pool, usize::try_from(rng.below(4)).expect("small"));
                        let status = target.status();
                        let round = status.round();
                        let event = match rng.below(8) {
                            0 | 1 => Event::ConnectFailed(None),
                            2 => Event::ConnectOk,
                            3 => Event::Progress(status.picked_at()),
                            4 => Event::TakeTrial,
                            5 => Event::ReleaseTrial(round),
                            6 => Event::Failed(Some(round)),
                            _ => Event::Failed(None),
                        };
                        apply(target, event);
                        if rng.below(8) == 0 {
                            apply_at(target, Event::Promote { unlock: true }, u64::MAX);
                        }
                    }
                });
            }
        });

        assert_mode_matches_the_words(&pool);
    });
}

#[test]
fn a_crossing_decided_lock_free_is_recomputed_under_the_lock() {
    let (capture, _guard) = Capture::start();
    let pool = pool(1, 4, 0, "2s");
    let only = Arc::clone(upstream(&pool, 0));
    apply(&only, Event::ConnectFailed(None));
    apply(&only, Event::ConnectFailed(None));
    let before = mode(&pool);
    let ran = Arc::new(AtomicBool::new(false));
    // Between the lock-free attempt, which saw Healthy(connect = 2) and asked for the lock, and
    // the lock: a success resets the series without a lock.
    pool.state.before_lock({
        let (only, ran) = (Arc::clone(&only), Arc::clone(&ran));
        move || {
            ran.store(true, Ordering::SeqCst);
            apply(&only, Event::ConnectOk).expect("a success resets the series");
        }
    });

    let committed = apply(&only, Event::ConnectFailed(None));

    assert!(ran.load(Ordering::SeqCst), "the crossing went for the lock");
    assert_eq!(
        committed,
        Some(healthy(0, 1, 0)),
        "recomputed on the fresh word"
    );
    assert_eq!(word(&only), healthy(0, 1, 0).decode());
    assert_eq!(
        mode(&pool),
        before,
        "no crossing: count and sequence unchanged"
    );
    assert!(!pool.state.fail_static());
    assert_eq!(only.ejections(Reason::Connect), 0);
    assert!(capture.mode_lines().is_empty(), "no fail-static line");
}

// The inner failure crosses while the outer one waits for the lock: the outer one, recomputed on
// the Ejected word, changes nothing and must say so, with the ejection counted once.
#[test]
fn a_crossing_lost_under_the_lock_reports_a_refusal() {
    within(QUICK, || {
        let pool = pool(2, 4, 0, "2s");
        let target = Arc::clone(upstream(&pool, 0));
        apply(&target, Event::ConnectFailed(None));
        apply(&target, Event::ConnectFailed(None));
        pool.state.before_lock({
            let target = Arc::clone(&target);
            move || {
                apply(&target, Event::ConnectFailed(None)).expect("the inner failure ejects");
            }
        });

        let outer = apply(&target, Event::ConnectFailed(None));

        assert_eq!(outer, None, "the outer failure found the upstream ejected");
        assert_eq!(target.state(), State::Ejected);
        assert_eq!(target.ejections(Reason::Connect), 1);
        assert_eq!(mode(&pool), (1, 0), "one crossing");
    });
}

// Only a crossing of Healthy takes the pool's lock: a scan that reads an Ejected upstream still in
// its cooldown, and an event that changes nothing, stay lock-free.
#[test]
fn a_scan_and_a_refused_event_take_no_lock() {
    within(QUICK, || {
        let pool = pool(2, 4, 0, "2s");
        let (target, other) = (upstream(&pool, 0), upstream(&pool, 1));
        // Before the hook: the ejection itself is a crossing and takes the lock.
        eject(target);
        let locked = Arc::new(AtomicBool::new(false));
        let watch = |locked: &Arc<AtomicBool>| {
            let locked = Arc::clone(locked);
            move || locked.store(true, Ordering::SeqCst)
        };

        pool.state.before_lock(watch(&locked));
        let slot = pool.try_pick().expect("the other upstream is free");
        assert!(Arc::ptr_eq(slot.upstream(), other));
        assert_eq!(target.state(), State::Ejected, "still in its cooldown");
        assert!(!locked.load(Ordering::SeqCst), "the scan took the lock");

        pool.state.before_lock(watch(&locked));
        assert_eq!(word(other).connect, 0);
        assert_eq!(apply(other, Event::ConnectOk), None, "nothing to reset");
        assert!(
            !locked.load(Ordering::SeqCst),
            "a refused event took the lock"
        );
    });
}

// Selection, admission and slot release never touch the pool's `mode` mutex. Holding `mode` on the
// same thread turns any accidental `.lock()` into a deadlock caught by `within`.
#[test]
fn selection_admission_and_drop_never_take_the_mode_lock() {
    within(QUICK, || {
        let pool = pool(2, 2, 0, "2s");
        let (first, second) = (upstream(&pool, 0), upstream(&pool, 1));
        into_probation(second);

        let _held = pool
            .state
            .mode
            .lock()
            .expect("the mode lock is not poisoned");
        let mut admitting = pin!(pool.admit_slot());
        let Poll::Ready(Ok(slot)) = poll_once(admitting.as_mut()) else {
            panic!("a pool with a free candidate admits at once");
        };
        let retry = pool
            .try_pick_excluding(slot.upstream())
            .expect("the other upstream is free");
        let light = pool.pick_light().expect("below the light cap");
        let light_retry = pool
            .pick_light_excluding(second)
            .expect("the Healthy upstream takes light requests");
        assert!(Arc::ptr_eq(light_retry.upstream(), first));
        drop((slot, retry, light, light_retry));
    });
}

// `mode` is unlocked before any transition or fail-static log line is written: every other crossing
// of the pool would otherwise wait while a line is formatted and queued.
#[test]
fn mode_lock_is_released_before_logging_a_crossing() {
    #[derive(Clone)]
    struct LockCheckWriter {
        state: Arc<crate::pool::PoolState>,
        writes: Arc<AtomicUsize>,
        locked_during_write: Arc<AtomicBool>,
    }

    impl std::io::Write for LockCheckWriter {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.writes.fetch_add(1, Ordering::SeqCst);
            if self.state.mode.try_lock().is_err() {
                self.locked_during_write.store(true, Ordering::SeqCst);
            }
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl tracing_subscriber::fmt::MakeWriter<'_> for LockCheckWriter {
        type Writer = Self;

        fn make_writer(&self) -> Self {
            self.clone()
        }
    }

    within(QUICK, || {
        let pool = pool(1, 4, 0, "2s");
        let only = upstream(&pool, 0);
        let lines_logged = Arc::new(AtomicUsize::new(0));
        let locked_during_write = Arc::new(AtomicBool::new(false));
        let writer = LockCheckWriter {
            state: Arc::clone(&pool.state),
            writes: Arc::clone(&lines_logged),
            locked_during_write: Arc::clone(&locked_during_write),
        };
        let _guard = subscribe(
            tracing_subscriber::fmt()
                .json()
                .with_writer(writer)
                .finish(),
        );

        eject(only);
        assert!(pool.state.fail_static());
        apply(only, Event::Progress(only.status().picked_at()));
        assert!(!pool.state.fail_static());

        assert!(
            lines_logged.load(Ordering::SeqCst) >= 4,
            "expected ejection, fail_static.entered, restored, and fail_static.left log writes"
        );
        assert!(
            !locked_during_write.load(Ordering::SeqCst),
            "the pool's mode mutex was still held while writing a transition log"
        );
    });
}

// The time of a transition is read once: a crossing recomputed under the lock keeps the time read
// by its lock-free attempt, however long the lock took.
#[test]
fn a_crossing_keeps_the_time_read_before_the_lock() {
    within(QUICK, || {
        let pool = pool(1, 4, 0, "2s");
        let only = Arc::clone(upstream(&pool, 0));
        apply(&only, Event::ConnectFailed(None));
        apply(&only, Event::ConnectFailed(None));
        let entered = Arc::new(Mutex::new(None));
        pool.state.before_lock({
            let entered = Arc::clone(&entered);
            move || {
                *entered.lock().expect("the probe lock is never poisoned") =
                    Some(tokio::time::Instant::now());
                thread::sleep(Duration::from_millis(20));
            }
        });

        apply(&only, Event::ConnectFailed(None)).expect("the third failure ejects");

        let entered = entered
            .lock()
            .expect("the probe lock is never poisoned")
            .expect("the crossing went for the lock");
        let limit = since(only.base, entered);
        assert!(
            word(&only).at <= limit,
            "ejected at {} ms, after the lock was asked for at {limit} ms",
            word(&only).at
        );
    });
}

#[test]
fn crossings_of_one_pool_are_serialized() {
    within(LIMIT, || {
        const THREADS: usize = 4;
        const ROUNDS: usize = 50;
        let pool = pool(4, 4, 0, "2s");
        let calls = Arc::new(AtomicUsize::new(0));
        let inside = Arc::new(AtomicUsize::new(0));
        let overlapped = Arc::new(AtomicBool::new(false));
        let unlocked = Arc::new(AtomicBool::new(false));
        // Runs under the lock, after the compare-and-swap and before the count: no other
        // crossing may be in the same window, and the lock must be held.
        pool.state.under_lock({
            let state = Arc::downgrade(&pool.state);
            let (calls, inside) = (Arc::clone(&calls), Arc::clone(&inside));
            let (overlapped, unlocked) = (Arc::clone(&overlapped), Arc::clone(&unlocked));
            move || {
                calls.fetch_add(1, Ordering::SeqCst);
                if inside.fetch_add(1, Ordering::SeqCst) != 0 {
                    overlapped.store(true, Ordering::SeqCst);
                }
                if let Some(state) = state.upgrade()
                    && !matches!(state.mode.try_lock(), Err(TryLockError::WouldBlock))
                {
                    unlocked.store(true, Ordering::SeqCst);
                }
                for _ in 0..2 {
                    thread::yield_now();
                }
                inside.fetch_sub(1, Ordering::SeqCst);
            }
        });
        let start = Barrier::new(THREADS);

        thread::scope(|scope| {
            for index in 0..THREADS {
                let (pool, start) = (&pool, &start);
                scope.spawn(move || {
                    let own = upstream(pool, index);
                    start.wait();
                    for _ in 0..ROUNDS {
                        for _ in 0..3 {
                            apply(own, Event::ConnectFailed(None));
                        }
                        apply(own, Event::Progress(own.status().picked_at()));
                    }
                });
            }
        });

        assert!(
            !overlapped.load(Ordering::SeqCst),
            "two crossings overlapped"
        );
        assert!(
            !unlocked.load(Ordering::SeqCst),
            "a crossing ran without the lock"
        );
        assert_eq!(
            calls.load(Ordering::SeqCst),
            2 * THREADS * ROUNDS,
            "one call per crossing, out and back"
        );
        assert_mode_matches_the_words(&pool);
        assert_eq!(mode(&pool).0, THREADS);
    });
}

/// A waker that records, when woken, the trial bit and the slots held on one upstream.
struct AtWake {
    upstream: Arc<Upstream>,
    seen: Mutex<Option<(bool, u32)>>,
}

impl Wake for AtWake {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        let now = (word(&self.upstream).trial, self.upstream.in_flight());
        self.seen
            .lock()
            .expect("the probe lock is never poisoned")
            .get_or_insert(now);
    }
}

#[test]
fn slot_drop_releases_the_token_before_waking() {
    run_bounded(|| async {
        let pool = pool(1, 1, 0, "2s");
        let only = upstream(&pool, 0);
        into_probation(only);
        let trial = pool.admit_slot().await.expect("fail-static admits");
        assert!(trial.trial.is_some());
        let probe = Arc::new(AtWake {
            upstream: Arc::clone(only),
            seen: Mutex::new(None),
        });
        let waker = Waker::from(Arc::clone(&probe));
        let mut waiter = pin!(pool.state.queue.notified());
        assert!(
            poll_with(waiter.as_mut(), &waker).is_pending(),
            "no permit is stored before the drop"
        );

        drop(trial);

        let seen = *probe.seen.lock().expect("the probe lock is never poisoned");
        assert_eq!(
            seen,
            Some((false, 0)),
            "the woken waiter finds the token released and the slot free"
        );
    });
}

// A pick that is not queued reads the token and the slots with no notification to order them:
// freed the other way round, it could find a free slot whose trial token is still taken.
#[test]
fn slot_drop_releases_the_token_before_freeing_the_slot() {
    run_bounded(|| async {
        let pool = pool(1, 1, 0, "2s");
        let only = upstream(&pool, 0);
        into_probation(only);
        let trial = pool.admit_slot().await.expect("fail-static admits");
        assert!(trial.trial.is_some());
        let seen = Arc::new(Mutex::new(None));
        pool.state.before_slot_free({
            let (only, seen) = (Arc::clone(only), Arc::clone(&seen));
            move || {
                *seen.lock().expect("the probe lock is never poisoned") =
                    Some((word(&only).trial, only.in_flight()));
            }
        });

        drop(trial);

        assert_eq!(
            *seen.lock().expect("the probe lock is never poisoned"),
            Some((false, 1)),
            "the token is released while the slot is still held"
        );
    });
}

#[test]
fn hammer_never_exceeds_max_in_flight_or_queue_depth() {
    within(LIMIT, || {
        const THREADS: u64 = 12;
        const ATTEMPTS: u64 = 400;
        const MAX: u32 = 3;
        const DEPTH: u32 = 4;
        let pool = pool(2, MAX, DEPTH, "20ms");
        let shadow = [AtomicU32::new(0), AtomicU32::new(0)];
        let admitted = AtomicU64::new(0);
        let start = Barrier::new(usize::try_from(THREADS).expect("small") + 1);
        let done = AtomicBool::new(false);

        thread::scope(|scope| {
            let workers: Vec<_> = (0..THREADS)
                .map(|id| {
                    let (pool, shadow, admitted, start) = (&pool, &shadow, &admitted, &start);
                    scope.spawn(move || {
                        let runtime = runtime();
                        let mut rng = Xorshift::new(id);
                        start.wait();
                        for _ in 0..ATTEMPTS {
                            let abort = rng.below(4) == 0;
                            let admission = admit_or_abort(&runtime, pool, abort);
                            assert!(pool.state.queued() <= DEPTH, "queue above its depth");
                            let Some(Ok(slot)) = admission else {
                                continue;
                            };
                            admitted.fetch_add(1, Ordering::Relaxed);
                            let held = &shadow[index_of(pool, &slot)];
                            let now = held.fetch_add(1, Ordering::SeqCst) + 1;
                            assert!(now <= MAX, "{now} slots held on one upstream");
                            for _ in 0..rng.below(8) {
                                thread::yield_now();
                            }
                            held.fetch_sub(1, Ordering::SeqCst);
                            drop(slot);
                        }
                    })
                })
                .collect();
            let sampler = {
                let (pool, start, done) = (&pool, &start, &done);
                scope.spawn(move || {
                    start.wait();
                    while !done.load(Ordering::Acquire) {
                        assert!(pool.state.queued() <= DEPTH, "queue above its depth");
                        for upstream in &pool.upstreams {
                            assert!(upstream.in_flight() <= MAX, "slots above the cap");
                        }
                        thread::yield_now();
                    }
                })
            };
            // Every worker is joined and the sampler stopped before a worker's panic is raised:
            // raised earlier, it would leave the sampler running and the scope waiting on it.
            let outcomes: Vec<_> = workers
                .into_iter()
                .map(thread::ScopedJoinHandle::join)
                .collect();
            done.store(true, Ordering::Release);
            let sampler_outcome = sampler.join();
            for outcome in outcomes.into_iter().chain([sampler_outcome]) {
                if let Err(panic) = outcome {
                    std::panic::resume_unwind(panic);
                }
            }
        });

        assert!(
            admitted.load(Ordering::Relaxed) > 0,
            "the hammer admitted nothing"
        );
        assert_eq!(pool.state.queued(), 0);
        for upstream in &pool.upstreams {
            assert_eq!(upstream.in_flight(), 0);
        }
    });
}

/// Admits, or with `abort` gives up after the first poll if it has to wait, as a client that
/// disconnects while queued. `None` when it gave up.
fn admit_or_abort(
    runtime: &tokio::runtime::Runtime,
    pool: &Pool,
    abort: bool,
) -> Option<Result<Slot, Error>> {
    runtime.block_on(async {
        let mut admitting = pin!(pool.admit_slot());
        match poll_once(admitting.as_mut()) {
            Poll::Ready(result) => Some(result),
            Poll::Pending if abort => None,
            Poll::Pending => Some(admitting.await),
        }
    })
}

#[test]
fn liveness_hammer_with_a_wide_queue_timeout_admits_everyone() {
    within(LIMIT, || {
        const THREADS: u64 = 12;
        const ATTEMPTS: u64 = 200;
        // Room in the queue for every thread at once, and a timeout longer than the watchdog:
        // a lost wake-up shows as a stuck waiter, never as a shed request.
        let pool = pool(1, 2, 16, "120s");
        let admitted = AtomicU64::new(0);
        let start = Barrier::new(usize::try_from(THREADS).expect("small"));

        thread::scope(|scope| {
            for id in 0..THREADS {
                let (pool, admitted, start) = (&pool, &admitted, &start);
                scope.spawn(move || {
                    let runtime = runtime();
                    let mut rng = Xorshift::new(id);
                    start.wait();
                    for _ in 0..ATTEMPTS {
                        let slot = runtime
                            .block_on(pool.admit_slot())
                            .expect("every request is admitted: no QueueFull, no QueueTimeout");
                        admitted.fetch_add(1, Ordering::Relaxed);
                        for _ in 0..rng.below(4) {
                            thread::yield_now();
                        }
                        drop(slot);
                    }
                });
            }
        });

        assert_eq!(admitted.load(Ordering::Relaxed), THREADS * ATTEMPTS);
        assert_eq!(pool.state.queued(), 0);
        assert_eq!(upstream(&pool, 0).in_flight(), 0);
    });
}

#[test]
fn quiescence_after_a_storm_with_aborts_conserves_every_counter() {
    within(LIMIT, || {
        const THREADS: u64 = 12;
        const ATTEMPTS: u64 = 300;
        let pool = pool(3, 2, 4, "50ms");
        let errors = [AtomicU64::new(0), AtomicU64::new(0), AtomicU64::new(0)];
        let start = Barrier::new(usize::try_from(THREADS).expect("small"));

        thread::scope(|scope| {
            for id in 0..THREADS {
                let (pool, errors, start) = (&pool, &errors, &start);
                scope.spawn(move || {
                    let runtime = runtime();
                    let mut rng = Xorshift::new(id);
                    start.wait();
                    for _ in 0..ATTEMPTS {
                        let failure = match rng.below(4) {
                            0 => Some(ConnectError::Connect),
                            1 => Some(ConnectError::ConnectLocal),
                            2 => Some(ConnectError::LookupShed),
                            _ => None,
                        };
                        if rng.below(5) == 0 {
                            if let Ok(light) = pool.pick_light() {
                                if let Some(error) = &failure {
                                    let index = pool
                                        .upstreams
                                        .iter()
                                        .position(|up| Arc::ptr_eq(up, light.upstream()))
                                        .expect("on an upstream of the pool");
                                    errors[index].fetch_add(1, Ordering::Relaxed);
                                    light.record_connect(Err(error));
                                } else {
                                    light.record_connect(Ok(()));
                                }
                            }
                            continue;
                        }
                        if rng.below(16) == 0 {
                            let index = usize::try_from(rng.below(3)).expect("small");
                            apply_at(
                                upstream(pool, index),
                                Event::Promote { unlock: true },
                                u64::MAX,
                            );
                        }
                        let abort = rng.below(4) == 0;
                        let Some(Ok(mut slot)) = admit_or_abort(&runtime, pool, abort) else {
                            continue;
                        };
                        if let Some(error) = &failure {
                            errors[index_of(pool, &slot)].fetch_add(1, Ordering::Relaxed);
                            slot.record_connect(Err(error));
                        } else {
                            slot.record_connect(Ok(()));
                            match rng.below(3) {
                                0 => slot.record_progress(),
                                1 => slot.record_failure(Failure::Broken),
                                _ => {}
                            }
                        }
                        for _ in 0..rng.below(16) {
                            thread::yield_now();
                        }
                        drop(slot);
                    }
                });
            }
        });

        assert_eq!(pool.state.queued(), 0, "every queue position given back");
        for (index, upstream) in pool.upstreams.iter().enumerate() {
            assert_eq!(upstream.in_flight(), 0, "upstream {index}: slots");
            assert_eq!(upstream.light_in_flight(), 0, "upstream {index}: light");
            assert!(!word(upstream).trial, "upstream {index}: trial token");
            assert_eq!(
                upstream.connect_errors(),
                errors[index].load(Ordering::Relaxed),
                "upstream {index}: connect errors"
            );
        }
        assert_mode_matches_the_words(&pool);
    });
}

#[test]
fn a_slot_drop_racing_a_transition_loses_no_permit() {
    within(LIMIT, || {
        const ROUNDS: usize = 200;
        let pool = pool(2, 1, 4, "20s");
        let (free, changing) = (upstream(&pool, 0), upstream(&pool, 1));
        let _changing_full = pool
            .try_pick_excluding(free)
            .expect("the changing upstream is free");
        for round in 0..ROUNDS {
            if !changing.status().is_healthy() {
                apply(changing, Event::Progress(changing.status().picked_at()));
            }
            apply(changing, Event::ConnectFailed(None));
            apply(changing, Event::ConnectFailed(None));
            let held = pool
                .try_pick_excluding(changing)
                .expect("the free upstream is free");
            let start = Barrier::new(2);
            let start = &start;

            let slot = thread::scope(|scope| {
                let waiter = scope.spawn(|| admit(&pool));
                // Bounded on its own, so a waiter that never shows in the queue fails with its
                // reason instead of at the watchdog.
                let queued_by = Instant::now() + QUEUED_WITHIN;
                while pool.state.queued() == 0 {
                    assert!(Instant::now() < queued_by, "the waiter never queued");
                    thread::yield_now();
                }
                // A release (notify_one) against a change of state (notify_waiters).
                scope.spawn(move || {
                    start.wait();
                    drop(held);
                });
                scope.spawn(move || {
                    start.wait();
                    apply(changing, Event::ConnectFailed(None));
                });
                waiter.join().expect("the waiter does not panic")
            });

            match slot {
                Ok(slot) => assert!(
                    Arc::ptr_eq(slot.upstream(), free),
                    "round {round}: the freed slot"
                ),
                Err(error) => panic!("round {round}: the waiter lost its wake-up: {error:?}"),
            }
            assert_eq!(changing.state(), State::Ejected, "round {round}");
        }
    });
}

#[test]
fn light_hammer_never_exceeds_the_cap() {
    within(LIMIT, || {
        const THREADS: u64 = 16;
        const ROUNDS: u64 = 2_000;
        let pool = pool(1, 4, 0, "2s");
        // Raised after a unit is taken and lowered before it is given back, so it never exceeds
        // the real count: above the cap means the real count was above it too.
        let shadow = AtomicU32::new(0);
        let start = Barrier::new(usize::try_from(THREADS).expect("small"));

        thread::scope(|scope| {
            for id in 0..THREADS {
                let (pool, shadow, start) = (&pool, &shadow, &start);
                scope.spawn(move || {
                    let mut rng = Xorshift::new(id);
                    let mut held = Vec::new();
                    start.wait();
                    for _ in 0..ROUNDS {
                        for _ in 0..=rng.below(4) {
                            if let Ok(light) = pool.pick_light() {
                                let now = shadow.fetch_add(1, Ordering::SeqCst) + 1;
                                assert!(now <= LIGHT_CAP, "{now} light units on one upstream");
                                held.push(light);
                            }
                        }
                        for _ in 0..rng.below(2) {
                            thread::yield_now();
                        }
                        for light in held.drain(..) {
                            shadow.fetch_sub(1, Ordering::SeqCst);
                            drop(light);
                        }
                    }
                });
            }
        });

        assert_eq!(upstream(&pool, 0).light_in_flight(), 0);
    });
}
