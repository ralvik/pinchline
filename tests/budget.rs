//! The global request-body budget: one atomic counter, an RAII reservation, and no waiting.

use std::sync::Barrier;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;

use pinchline::config::ByteLimit;
use pinchline::state::BodyBudget;

#[test]
fn a_new_budget_has_nothing_used_and_reports_its_limit() {
    let budget = BodyBudget::new(ByteLimit::new(1000));
    assert_eq!(budget.used(), 0);
    assert_eq!(budget.limit().get(), 1000);
}

#[test]
fn reserve_within_the_limit_is_charged_and_held() {
    let budget = BodyBudget::new(ByteLimit::new(1000));

    let reservation = budget.try_reserve(400).expect("400 of 1000 fits");

    assert_eq!(reservation.held(), 400);
    assert_eq!(budget.used(), 400);
    assert_eq!(budget.limit().get(), 1000, "the limit never moves");
}

#[test]
fn reservations_add_up_to_exactly_the_limit() {
    let budget = BodyBudget::new(ByteLimit::new(1000));

    let a = budget.try_reserve(600).expect("600 fits");
    let b = budget.try_reserve(400).expect("exactly the rest fits");

    assert_eq!(budget.used(), 1000);
    assert!(budget.try_reserve(1).is_none(), "one byte over");
    assert_eq!(budget.used(), 1000);
    drop((a, b));
}

#[test]
fn reserve_over_the_limit_is_none_and_changes_nothing() {
    let budget = BodyBudget::new(ByteLimit::new(1000));
    let held = budget.try_reserve(700).expect("700 fits");

    assert!(budget.try_reserve(301).is_none(), "700 + 301 > 1000");

    assert_eq!(budget.used(), 700, "a refused reservation charges nothing");
    assert_eq!(held.held(), 700);
}

#[test]
fn reserve_more_than_the_whole_limit_is_none_on_an_empty_budget() {
    let budget = BodyBudget::new(ByteLimit::new(1000));

    assert!(budget.try_reserve(1001).is_none());

    assert_eq!(budget.used(), 0);
}

#[test]
fn reserve_never_overflows_the_counter() {
    let budget = BodyBudget::new(ByteLimit::new(1000));
    let held = budget.try_reserve(10).expect("10 fits");

    // A wrapping addition would turn 10 + u64::MAX into 9 and pass.
    assert!(budget.try_reserve(u64::MAX).is_none());
    assert!(budget.try_reserve(u64::MAX - 5).is_none());

    assert_eq!(budget.used(), 10);
    drop(held);
    assert_eq!(budget.used(), 0);
}

#[test]
fn reserve_zero_succeeds_even_when_the_budget_is_full() {
    let budget = BodyBudget::new(ByteLimit::new(100));
    let full = budget.try_reserve(100).expect("the whole budget fits");

    let zero = budget.try_reserve(0).expect("zero bytes always fit");

    assert_eq!(zero.held(), 0);
    assert_eq!(budget.used(), 100);
    drop(zero);
    assert_eq!(
        budget.used(),
        100,
        "dropping an empty reservation frees nothing"
    );
    drop(full);
    assert_eq!(budget.used(), 0);
}

#[test]
fn a_budget_of_zero_only_grants_empty_reservations() {
    let budget = BodyBudget::new(ByteLimit::new(0));

    assert!(budget.try_reserve(0).is_some());
    assert!(budget.try_reserve(1).is_none());
    assert_eq!(budget.used(), 0);
}

#[test]
fn try_grow_within_the_limit_adds_to_held_and_used() {
    let budget = BodyBudget::new(ByteLimit::new(1000));
    let mut reservation = budget.try_reserve(100).expect("100 fits");

    assert!(reservation.try_grow(250));

    assert_eq!(reservation.held(), 350);
    assert_eq!(budget.used(), 350);

    assert!(reservation.try_grow(650), "up to exactly the limit");
    assert_eq!(reservation.held(), 1000);
    assert_eq!(budget.used(), 1000);
}

#[test]
fn try_grow_beyond_the_limit_fails_and_changes_nothing() {
    let budget = BodyBudget::new(ByteLimit::new(1000));
    let mut reservation = budget.try_reserve(900).expect("900 fits");
    let other = budget.try_reserve(50).expect("50 fits");

    assert!(!reservation.try_grow(51), "950 + 51 > 1000");

    assert_eq!(
        reservation.held(),
        900,
        "held is unchanged by a failed growth"
    );
    assert_eq!(budget.used(), 950, "used is unchanged by a failed growth");
    assert!(reservation.try_grow(50), "the refusal left the rest usable");
    drop(other);
}

#[test]
fn try_grow_never_overflows_the_counter() {
    let budget = BodyBudget::new(ByteLimit::new(1000));
    let mut reservation = budget.try_reserve(10).expect("10 fits");

    assert!(!reservation.try_grow(u64::MAX));

    assert_eq!(reservation.held(), 10);
    assert_eq!(budget.used(), 10);
}

#[test]
fn try_grow_by_zero_succeeds_and_changes_nothing() {
    let budget = BodyBudget::new(ByteLimit::new(100));
    let mut reservation = budget.try_reserve(100).expect("the whole budget fits");

    assert!(reservation.try_grow(0));

    assert_eq!(reservation.held(), 100);
    assert_eq!(budget.used(), 100);
}

#[test]
fn a_reservation_grown_from_zero_holds_what_it_grew_by() {
    let budget = BodyBudget::new(ByteLimit::new(1000));
    let mut reservation = budget.try_reserve(0).expect("zero fits");

    assert!(reservation.try_grow(10));
    assert!(reservation.try_grow(20));

    assert_eq!(reservation.held(), 30);
    assert_eq!(budget.used(), 30);
}

#[test]
fn drop_releases_exactly_what_the_reservation_held() {
    let budget = BodyBudget::new(ByteLimit::new(1000));
    let mut a = budget.try_reserve(100).expect("100 fits");
    let b = budget.try_reserve(200).expect("200 fits");
    assert!(a.try_grow(50));
    assert_eq!(budget.used(), 350);

    drop(a);
    assert_eq!(budget.used(), 200, "only the 150 of `a` came back");

    drop(b);
    assert_eq!(budget.used(), 0);
}

#[test]
fn a_released_reservation_can_be_taken_again() {
    let budget = BodyBudget::new(ByteLimit::new(100));
    let first = budget.try_reserve(100).expect("the whole budget fits");
    assert!(budget.try_reserve(1).is_none(), "the budget is full");

    drop(first);

    let second = budget.try_reserve(100).expect("the budget recovered");
    assert_eq!(second.held(), 100);
}

#[test]
fn a_reservation_outlives_the_handle_it_came_from() {
    // The reservation holds the budget it must release into.
    let budget = BodyBudget::new(ByteLimit::new(100));
    let reservation = budget.try_reserve(60).expect("60 fits");
    let witness = budget.clone();
    drop(budget);

    assert_eq!(witness.used(), 60);
    drop(reservation);
    assert_eq!(witness.used(), 0);
}

#[test]
fn a_refused_reserve_never_waits() {
    // No sleeping and no second thread: a call that would have to wait for room could not return
    // here at all, since nothing can ever free it.
    let budget = BodyBudget::new(ByteLimit::new(10));
    let _held = budget.try_reserve(10).expect("the whole budget fits");

    assert!(budget.try_reserve(1).is_none());
}

/// A small xorshift generator: deterministic, no dependency, and different per thread.
struct Xorshift(u64);

impl Xorshift {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

#[test]
fn budget_is_never_exceeded_under_concurrent_reservations() {
    const THREADS: u64 = 8;
    const ROUNDS: u64 = 20_000;
    // Small against the step sizes, so the workers collide at the limit all the time.
    const LIMIT: u64 = 1000;

    let budget = BodyBudget::new(ByteLimit::new(LIMIT));
    let start = Barrier::new(usize::try_from(THREADS).expect("small") + 1);
    let done = AtomicBool::new(false);

    thread::scope(|scope| {
        let workers: Vec<_> = (0..THREADS)
            .map(|id| {
                let (budget, start) = (&budget, &start);
                scope.spawn(move || {
                    let mut rng =
                        Xorshift(0x9e37_79b9_7f4a_7c15 ^ (id + 1).wrapping_mul(0xff51_afd7));
                    let mut granted = 0_u64;
                    start.wait();
                    for _ in 0..ROUNDS {
                        // A fresh reservation, then up to three growths, then the release.
                        let Some(mut reservation) = budget.try_reserve(rng.below(300)) else {
                            assert!(budget.used() <= budget.limit().get());
                            continue;
                        };
                        granted += 1;
                        assert!(
                            budget.used() <= budget.limit().get(),
                            "overshoot after reserve"
                        );
                        for _ in 0..rng.below(4) {
                            let before = reservation.held();
                            let grew = reservation.try_grow(rng.below(300));
                            assert!(
                                budget.used() <= budget.limit().get(),
                                "overshoot after grow"
                            );
                            assert!(
                                grew || reservation.held() == before,
                                "a failed growth changed what is held"
                            );
                        }
                        assert!(reservation.held() <= budget.limit().get());
                        drop(reservation);
                    }
                    granted
                })
            })
            .collect();

        // The sampler reads `used` as often as it can while the workers run.
        let sampler = {
            let (budget, start, done) = (&budget, &start, &done);
            scope.spawn(move || {
                let mut readings = 0_u64;
                start.wait();
                while !done.load(Ordering::Acquire) {
                    assert!(
                        budget.used() <= budget.limit().get(),
                        "used {} above the limit {}",
                        budget.used(),
                        budget.limit().get()
                    );
                    readings += 1;
                    thread::yield_now();
                }
                readings
            })
        };

        let granted: u64 = workers
            .into_iter()
            .map(|worker| worker.join().expect("a worker panicked"))
            .sum();
        done.store(true, Ordering::Release);
        let readings = sampler.join().expect("the sampler panicked");

        assert!(granted > 0, "the budget never granted anything");
        assert!(readings > 0, "the sampler never ran");
    });

    assert_eq!(budget.used(), 0, "every reservation was dropped");
}

#[test]
fn concurrent_reservations_that_fit_together_all_succeed() {
    // 8 threads x 100 bytes against a limit of 800: no refusal is allowed, so a counter that
    // rolls back after a transient overshoot (and so refuses a request that fits) fails here.
    const THREADS: usize = 8;
    let budget = BodyBudget::new(ByteLimit::new(800));
    let start = Barrier::new(THREADS);

    let held: Vec<_> = thread::scope(|scope| {
        let workers: Vec<_> = (0..THREADS)
            .map(|_| {
                let (budget, start) = (&budget, &start);
                scope.spawn(move || {
                    start.wait();
                    budget.try_reserve(100)
                })
            })
            .collect();
        workers
            .into_iter()
            .map(|worker| worker.join().expect("a worker panicked"))
            .collect()
    });

    assert!(held.iter().all(Option::is_some), "all eight fit exactly");
    assert_eq!(budget.used(), 800);
    drop(held);
    assert_eq!(budget.used(), 0);
}

#[test]
fn exactly_one_of_two_racing_reservations_of_the_whole_budget_wins() {
    const ROUNDS: usize = 2000;
    for _ in 0..ROUNDS {
        let budget = BodyBudget::new(ByteLimit::new(100));
        let start = Barrier::new(2);
        let wins = thread::scope(|scope| {
            let racers: Vec<_> = (0..2)
                .map(|_| {
                    let (budget, start) = (&budget, &start);
                    scope.spawn(move || {
                        start.wait();
                        budget.try_reserve(100)
                    })
                })
                .collect();
            racers
                .into_iter()
                .map(|racer| racer.join().expect("a racer panicked"))
                .collect::<Vec<_>>()
        });
        assert_eq!(
            wins.iter().flatten().count(),
            1,
            "one winner, no double grant"
        );
        assert_eq!(budget.used(), 100);
    }
}
