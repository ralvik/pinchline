//! Pool membership under a reload, which decides when a pool is in fail-static.
//!
//! The tests cover the `counted` flag of an upstream, `PoolState::reconcile_mode` and the
//! crossings that meet it.
//!
//! A reload changes which upstreams a pool counts without touching their health words, so the
//! tests here build upstreams through `Upstream::fresh` and pools through `Pool::from_parts`, as a
//! reload does, take members out and put them back with `reconcile_mode`, and then drive
//! crossings of Healthy on members and non-members. Every assertion is about the count under the
//! pool's lock, the sequence number, the fail-static gauge and the lines logged.
//!
//! No sleeps and no sockets: an interleaving is forced with the `before_lock` hook (a crossing
//! decided lock-free, paused before the lock), and one test races real threads under `within`.

use std::pin::pin;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Barrier, Mutex};
use std::thread;
use std::time::Duration;

use super::{
    Capture, ENTERED, LEFT, WakeCount, Xorshift, apply, apply_at, eject, mode, poll_with,
    pools_on_parts, upstream, within, word,
};
use crate::pool::{Event, Failure, Pool, PoolState, Reason, ReloadModeChange, State, Upstream};

/// Real-time ceiling of a race; the work itself takes well under a second.
const LIMIT: Duration = Duration::from_secs(60);

const URL_A: &str = "http://127.0.0.1:8001";
const URL_B: &str = "http://127.0.0.1:8002";
const URL_C: &str = "http://127.0.0.1:8003";

/// A `ReloadModeChange` as a comparable pair: `("entered" | "left", seq)`.
type Tag = (&'static str, u64);

/// A pool `main` of `urls` in `off`, built on fresh parts.
fn built(urls: &[&str]) -> Pool {
    pools_on_parts(urls, &["mode = \"off\""])
        .pop()
        .expect("one pool was asked for")
}

/// A pool of two upstreams, A at index 0 and B at index 1.
fn two() -> Pool {
    built(&[URL_A, URL_B])
}

/// A fresh instance of `url` bound to `state`.
///
/// It is like the one a reload allocates for an upstream that is new to the pool.
fn instance(url: &str, state: &Arc<PoolState>) -> Arc<Upstream> {
    let config = crate::test_support::minimal_config(&["m"], &[url], "");
    let configured = &config
        .pools
        .get("main")
        .expect("the pool `main` is configured")
        .upstreams[0];
    Upstream::fresh(configured, state)
}

/// Whether the pool counts `upstream`, read under the lock that guards the flag.
fn counted(upstream: &Upstream) -> bool {
    let _mode = upstream
        .pool
        .mode
        .lock()
        .expect("the mode lock is never poisoned in these tests");
    upstream.counted.load(Ordering::Relaxed)
}

fn arcs(items: &[&Arc<Upstream>]) -> Vec<Arc<Upstream>> {
    items.iter().map(|item| Arc::clone(item)).collect()
}

/// Runs `reconcile_mode` and logs what it returns, as a reload does.
///
/// A reload runs it in its commit and logs after the store. The change comes back as a [`Tag`].
fn reconcile_state(
    state: &PoolState,
    previous: &[Arc<Upstream>],
    next: &[Arc<Upstream>],
) -> Option<Tag> {
    let change = state.reconcile_mode(previous, next);
    let tag = match &change {
        None => None,
        Some(ReloadModeChange::Entered { seq }) => Some(("entered", *seq)),
        Some(ReloadModeChange::Left { seq }) => Some(("left", *seq)),
    };
    if let Some(change) = change {
        state.log_reload_mode(change);
    }
    tag
}

/// [`reconcile_state`] on the state of `pool`, with the lists given by reference.
fn reconcile(pool: &Pool, previous: &[&Arc<Upstream>], next: &[&Arc<Upstream>]) -> Option<Tag> {
    reconcile_state(&pool.state, &arcs(previous), &arcs(next))
}

/// Reports three failures that complete a `no_progress` series.
///
/// The upstream never made progress. They are reported as a request does, so a committed ejection
/// may terminate waiters.
fn eject_by_no_progress(upstream: &Upstream) {
    for _ in 0..3 {
        upstream.record_failure(None, Failure::Broken);
    }
    assert_eq!(
        word(upstream).state,
        State::Ejected,
        "three silent failures eject"
    );
}

/// Restores an Ejected upstream the way a request that started after the ejection does.
fn restore(upstream: &Upstream) {
    apply(upstream, Event::Progress(upstream.status().picked_at()))
        .expect("progress from a slot of this round restores Healthy");
    assert!(upstream.status().is_healthy());
}

// The crossing of an upstream the pool does not count moves its health word, its counters, its
// wake-ups and its `upstream.*` lines, and nothing of the pool's mode: not the count, not the
// sequence, not the gauge, not the fail-static lines.
#[test]
fn uncounted_crossing_moves_health_word_but_not_mode() {
    let (capture, _guard) = Capture::start();
    let pool = two();
    let (gone, kept) = (upstream(&pool, 0), upstream(&pool, 1));
    assert_eq!(
        reconcile(&pool, &[gone, kept], &[kept]),
        None,
        "B is Healthy: the mode does not change"
    );
    assert!(!counted(gone) && counted(kept));
    assert_eq!(mode(&pool), (1, 0));
    let (woken, waker) = WakeCount::waker();
    let mut waiting = pin!(pool.state.queue.notified());
    assert!(poll_with(waiting.as_mut(), &waker).is_pending());

    eject(gone);

    assert_eq!(word(gone).state, State::Ejected, "its own word moved");
    assert_eq!(gone.ejections(Reason::Connect), 1, "its counter moved");
    assert_eq!(woken.get(), 1, "the queue was woken");
    assert_eq!(mode(&pool), (1, 0), "the count did not move");
    assert!(!pool.state.fail_static());

    restore(gone);
    assert_eq!(
        mode(&pool),
        (1, 0),
        "a restore of a non-member is not counted"
    );

    // Out of Healthy for good this time, with the last member gone: the pool is fail-static,
    // and the restore of the non-member does not take it out.
    eject(gone);
    eject(kept);
    assert_eq!(mode(&pool), (0, 1));
    assert!(pool.state.fail_static());
    restore(gone);
    assert_eq!(
        mode(&pool),
        (0, 1),
        "a Healthy non-member is not a Healthy upstream of the pool"
    );
    assert!(pool.state.fail_static());
    restore(kept);
    assert_eq!(mode(&pool), (1, 2), "a member restoring leaves fail-static");
    assert!(!pool.state.fail_static());

    let lines = capture.mode_lines();
    assert_eq!(
        lines
            .iter()
            .map(|line| line["fields"]["event.name"].as_str())
            .collect::<Vec<_>>(),
        [Some(ENTERED), Some(LEFT)],
        "only the member's crossings wrote mode lines"
    );
    assert_eq!(lines[0]["fields"]["upstream.id"], "127.0.0.1:8002");
    let names = capture.event_names();
    assert_eq!(
        names
            .iter()
            .filter(|name| *name == "upstream.ejected")
            .count(),
        3,
        "the non-member's ejections are still logged"
    );
    assert_eq!(
        names
            .iter()
            .filter(|name| *name == "upstream.restored")
            .count(),
        3,
        "and its restores"
    );
}

// An Ejected upstream that a reload removes is not counted, so its recovery does not raise the
// count above the Healthy upstreams of the pool; re-added, it is counted again.
#[test]
fn removed_ejected_upstream_restoring_does_not_overcount() {
    let pool = two();
    let (gone, kept) = (upstream(&pool, 0), upstream(&pool, 1));
    eject(gone);
    assert_eq!(mode(&pool), (1, 0));
    assert_eq!(reconcile(&pool, &[gone, kept], &[kept]), None);
    assert_eq!(mode(&pool), (1, 0));

    restore(gone);

    assert_eq!(
        mode(&pool),
        (1, 0),
        "the pool has one Healthy upstream, not two"
    );
    assert!(!pool.state.fail_static());

    assert_eq!(reconcile(&pool, &[kept], &[gone, kept]), None);
    assert!(counted(gone));
    assert_eq!(mode(&pool), (2, 0), "re-added and Healthy: counted again");

    // The same upstream re-added while still Ejected is counted only when it recovers.
    eject(gone);
    assert_eq!(mode(&pool), (1, 0));
    assert_eq!(reconcile(&pool, &[gone, kept], &[kept]), None);
    assert_eq!(reconcile(&pool, &[kept], &[gone, kept]), None);
    assert_eq!(mode(&pool), (1, 0), "an Ejected member is not Healthy");
    restore(gone);
    assert_eq!(mode(&pool), (2, 0));
}

// The ejection of a Healthy upstream that was removed, while the pool counts no Healthy upstream,
// would take the count below zero if it were counted.
#[test]
fn removed_healthy_upstream_ejecting_does_not_underflow_or_panic() {
    let pool = two();
    let (gone, kept) = (upstream(&pool, 0), upstream(&pool, 1));
    eject(kept);
    assert_eq!(mode(&pool), (1, 0), "A is the one Healthy upstream");

    // A leaves the pool; B, the only member left, is Ejected: fail-static, by the reload.
    assert_eq!(
        reconcile(&pool, &[gone, kept], &[kept]),
        Some(("entered", 1))
    );
    assert_eq!(mode(&pool), (0, 1));

    eject(gone);

    assert_eq!(word(gone).state, State::Ejected);
    assert_eq!(gone.ejections(Reason::Connect), 1);
    assert_eq!(
        mode(&pool),
        (0, 1),
        "nothing was counted out of an empty count"
    );
    assert!(pool.state.fail_static());

    // The members still count: B restoring leaves fail-static.
    restore(kept);
    assert_eq!(mode(&pool), (1, 2));
    assert!(!pool.state.fail_static());
}

// A `no_progress` ejection ends the requests waiting on the upstream when the pool still has a
// Healthy upstream, read under the lock whether or not the ejected one is a member.
#[test]
fn uncounted_no_progress_ejection_still_terminates_waiters_when_pool_has_healthy() {
    // The pool counts a Healthy upstream: the waiters of the removed one are terminated.
    let pool = two();
    let (gone, kept) = (upstream(&pool, 0), upstream(&pool, 1));
    assert_eq!(reconcile(&pool, &[gone, kept], &[kept]), None);
    let (woken, waker) = WakeCount::waker();
    let mut waiting = pin!(gone.ejected.notified());
    assert!(poll_with(waiting.as_mut(), &waker).is_pending());
    assert_eq!(gone.ejection_epoch.load(Ordering::Acquire), 0);

    eject_by_no_progress(gone);

    assert_eq!(
        gone.ejection_epoch.load(Ordering::Acquire),
        1,
        "the epoch moved: a Healthy upstream remains to retry on"
    );
    assert_eq!(woken.get(), 1, "the waiters of the upstream were woken");
    assert_eq!(gone.ejections(Reason::NoProgress), 1);
    assert_eq!(mode(&pool), (1, 0));

    // The pool counts none: nobody is terminated, since the retry would land nowhere better.
    let pool = two();
    let (gone, kept) = (upstream(&pool, 0), upstream(&pool, 1));
    eject(kept);
    assert_eq!(
        reconcile(&pool, &[gone, kept], &[kept]),
        Some(("entered", 1))
    );
    let (woken, waker) = WakeCount::waker();
    let mut waiting = pin!(gone.ejected.notified());
    assert!(poll_with(waiting.as_mut(), &waker).is_pending());

    eject_by_no_progress(gone);

    assert_eq!(
        gone.ejection_epoch.load(Ordering::Acquire),
        0,
        "no Healthy upstream remains: the epoch stays"
    );
    assert_eq!(woken.get(), 0);
    assert_eq!(mode(&pool), (0, 1));
}

// One hold of the lock clears the flag of every previous member, then counts the next ones: an
// upstream in both lists ends counted, an old instance left behind by a move ends
// uncounted, and the count is the number of Healthy words among the next ones.
#[test]
fn reconcile_mode_clears_previous_then_counts_next_in_one_hold() {
    let pool = built(&[URL_A, URL_B, URL_C]);
    let (a, b, c) = (upstream(&pool, 0), upstream(&pool, 1), upstream(&pool, 2));
    // An old instance of C's id, left behind by an idle move, still bound to this state.
    let old = instance(URL_C, &pool.state);
    assert!(counted(&old), "a fresh instance starts counted");

    assert_eq!(reconcile(&pool, &[a, b, &old], &[b, c]), None);

    assert!(!counted(a), "removed");
    assert!(counted(b), "in both lists: cleared, then counted");
    assert!(counted(c), "new member");
    assert!(!counted(&old), "an instance the next list leaves out");
    assert_eq!(
        mode(&pool),
        (2, 0),
        "the count is recomputed from the words"
    );

    // A is re-added while Ejected: counted, but not Healthy, so not in the count.
    eject(a);
    assert_eq!(mode(&pool), (2, 0), "A did not count");
    assert_eq!(reconcile(&pool, &[b, c], &[a, b]), None);
    assert!(counted(a) && counted(b) && !counted(c));
    assert_eq!(mode(&pool), (1, 0), "only B is Healthy");

    restore(a);
    assert_eq!(mode(&pool), (2, 0), "a member crossing is counted");
    eject(c);
    assert_eq!(mode(&pool), (2, 0), "a non-member crossing is not");
}

// The sequence advances only when its parity disagrees with the count (`seq % 2 == 1` exactly
// when the count is zero), and the line it returns carries that number.
#[test]
fn reconcile_mode_advances_seq_only_on_parity_mismatch() {
    let (capture, _guard) = Capture::start();
    let pool = two();
    let (a, b) = (upstream(&pool, 0), upstream(&pool, 1));
    let c = instance(URL_C, &pool.state);

    assert_eq!(reconcile(&pool, &[a, b], &[a, b]), None);
    assert_eq!(mode(&pool), (2, 0), "even and Healthy: unchanged");

    eject(a);
    eject(b);
    assert_eq!(mode(&pool), (0, 1));
    assert!(pool.state.fail_static());
    assert_eq!(
        reconcile(&pool, &[a, b], &[a, b]),
        None,
        "odd and empty: the mode is already logged"
    );
    assert_eq!(mode(&pool), (0, 1));

    // A Healthy upstream joins while the pool is fail-static.
    assert_eq!(reconcile(&pool, &[a, b], &[&c]), Some(("left", 2)));
    assert_eq!(mode(&pool), (1, 2));
    assert!(!pool.state.fail_static(), "the gauge copies the count");

    assert_eq!(
        reconcile(&pool, &[&c], &[&c]),
        None,
        "even and Healthy: unchanged"
    );
    assert_eq!(mode(&pool), (1, 2));

    // The pool is left with an Ejected member only.
    assert_eq!(reconcile(&pool, &[&c], &[a]), Some(("entered", 3)));
    assert_eq!(mode(&pool), (0, 3));
    assert!(pool.state.fail_static());
    assert_eq!(reconcile(&pool, &[a], &[a]), None);
    assert_eq!(mode(&pool), (0, 3));

    // `reason = "reload"`, the sequence number it was given, and no upstream.
    let lines = capture.mode_lines();
    assert_eq!(
        lines.len(),
        3,
        "the crossing of B and one line per change of the reloads, none for the others"
    );
    assert_eq!(lines[0]["fields"]["event.name"], ENTERED);
    assert_eq!(lines[0]["fields"]["pool.fail_static.reason"], "connect");
    assert_eq!(lines[0]["fields"]["upstream.id"], "127.0.0.1:8002");
    assert_eq!(lines[1]["fields"]["event.name"], LEFT);
    assert_eq!(lines[1]["fields"]["pool.fail_static.seq"], 2);
    assert_eq!(lines[2]["fields"]["event.name"], ENTERED);
    assert_eq!(lines[2]["fields"]["pool.fail_static.seq"], 3);
    for line in &lines[1..] {
        assert_eq!(line["fields"]["pool.fail_static.reason"], "reload");
        assert_eq!(line["fields"]["pool.name"], "main");
        assert!(
            line["fields"]["upstream.id"].is_null(),
            "no upstream caused it: {line}"
        );
    }
}

// A pool built for a reload starts with every upstream Healthy and counted, at sequence 0, out of
// fail-static; `Pool::from_parts` keeps the given parts and the settings of the configuration.
#[test]
fn fresh_pool_starts_healthy_with_seq_zero() {
    let pools = pools_on_parts(
        &[URL_A, URL_B, URL_C],
        &["mode = \"off\"", "mode = \"http\""],
    );
    let [off, http] = pools.as_slice() else {
        panic!("two pools were asked for");
    };

    for pool in [off, http] {
        assert_eq!(mode(pool), (3, 0));
        assert!(!pool.state.fail_static());
        assert_eq!(pool.state.queued(), 0);
        assert_eq!(pool.state.name().as_str(), "main");
        assert_eq!(pool.upstreams().len(), 3);
        for each in pool.upstreams() {
            assert_eq!(each.state(), State::Healthy);
            assert!(counted(each));
            assert!(
                Arc::ptr_eq(each.pool_state(), &pool.state),
                "the upstream is bound to the state it was built on"
            );
        }
    }

    // The two pools are views of the same parts; each has its own settings.
    assert!(Arc::ptr_eq(&off.state, &http.state));
    for index in 0..3 {
        assert!(Arc::ptr_eq(upstream(off, index), upstream(http, index)));
    }
    assert!(off.unlocks_on_promotion(), "`off` frees the trial at once");
    assert!(!http.unlocks_on_promotion());
    assert_eq!(off.max_in_flight, 4, "the cap of the configuration");

    // The state is the one `Pool::new` builds.
    let by_new = super::pool(3, 4, 0, "2s");
    assert_eq!(mode(&by_new), (3, 0));
    assert!(!by_new.state.fail_static());
    assert!(by_new.upstreams().iter().all(|each| counted(each)));
}

/// The result of a reload that the hook of a paused crossing recorded.
type Seen = Arc<Mutex<Option<Option<Tag>>>>;

/// Makes `reconcile_mode` run just before the next crossing of Healthy locks.
///
/// Installs a hook that runs it on the pool at the moment that crossing, already decided
/// lock-free, is about to take the lock.
fn reload_before_the_lock(
    pool: &Pool,
    previous: &[&Arc<Upstream>],
    next: &[&Arc<Upstream>],
) -> Seen {
    let seen: Seen = Arc::new(Mutex::new(None));
    let (state, previous, next) = (Arc::clone(&pool.state), arcs(previous), arcs(next));
    pool.state.before_lock({
        let seen = Arc::clone(&seen);
        move || {
            let tag = reconcile_state(&state, &previous, &next);
            *seen.lock().expect("the probe lock is never poisoned") = Some(tag);
        }
    });
    seen
}

/// What the hook recorded; fails the test if the crossing never went for the lock.
fn reload_seen(seen: &Seen) -> Option<Tag> {
    seen.lock()
        .expect("the probe lock is never poisoned")
        .expect("the crossing went for the lock, where the reload ran")
}

// A crossing refused lock-free is repeated under the lock, where it must see the membership a
// reload left in the meantime: the ejection that started when the upstream was a
// member and ends when it is not counts nothing, and the reverse. The interleaving is forced with
// the `before_lock` hook, so a crossing that decides from the flag it read earlier fails here.
#[test]
fn crossing_paused_before_lock_meets_reconcile_mode() {
    let (capture, _guard) = Capture::start();

    // The upstream is removed between the decision and the lock.
    let pool = two();
    let (gone, kept) = (upstream(&pool, 0), upstream(&pool, 1));
    let seen = reload_before_the_lock(&pool, &[gone, kept], &[kept]);
    eject(gone);
    assert_eq!(reload_seen(&seen), None, "B is Healthy: no change of mode");
    assert_eq!(gone.ejections(Reason::Connect), 1);
    assert_eq!(
        mode(&pool),
        (1, 0),
        "the ejection, decided as a member's, is not counted once it is not one"
    );
    assert!(!pool.state.fail_static());
    restore(gone);
    assert_eq!(mode(&pool), (1, 0), "nor is its recovery");

    // The same, when the reload leaves the pool with nothing Healthy: the count was just set to
    // zero, and a crossing counted afterwards would take it below.
    let pool = two();
    let (gone, kept) = (upstream(&pool, 0), upstream(&pool, 1));
    eject(kept);
    let seen = reload_before_the_lock(&pool, &[gone, kept], &[kept]);
    eject(gone);
    assert_eq!(reload_seen(&seen), Some(("entered", 1)));
    assert_eq!(mode(&pool), (0, 1), "one entry, logged once by the reload");
    assert!(pool.state.fail_static());

    // The upstream stays a member: its crossing is counted, on the count the reload computed.
    let pool = two();
    let (first, second) = (upstream(&pool, 0), upstream(&pool, 1));
    let seen = reload_before_the_lock(&pool, &[first, second], &[first, second]);
    eject(first);
    assert_eq!(reload_seen(&seen), None);
    assert_eq!(mode(&pool), (1, 0));
    assert!(counted(first));

    // A new upstream joins between the decision and the lock: it is counted, and then the
    // crossing of the member that was ejected is counted on top of it.
    let pool = two();
    let (first, second) = (upstream(&pool, 0), upstream(&pool, 1));
    let third = instance(URL_C, &pool.state);
    assert_eq!(reconcile(&pool, &[first, second], &[second]), None);
    let seen = reload_before_the_lock(&pool, &[second], &[&third, second]);
    eject(second);
    assert_eq!(reload_seen(&seen), None, "the Healthy third remains");
    assert_eq!(
        mode(&pool),
        (1, 0),
        "third counted, second's crossing counted"
    );
    assert!(counted(&third) && counted(second) && !counted(first));

    // One entry and no exit were logged for the second case, and nothing for the others.
    assert_eq!(
        capture
            .mode_lines()
            .iter()
            .map(|line| line["fields"]["event.name"].as_str())
            .collect::<Vec<_>>(),
        [Some(ENTERED)]
    );
}

/// Asserts that the pool's count agrees with its members under one hold of the lock.
///
/// The count is the number of counted upstreams whose word is Healthy, the gauge copies "the
/// count is zero", and `seq` is odd exactly then.
fn assert_count_exact(pool: &Pool, round: u64) {
    let mode = pool
        .state
        .mode
        .lock()
        .expect("the mode lock is never poisoned in these tests");
    let healthy_members = pool
        .upstreams
        .iter()
        .filter(|each| each.counted.load(Ordering::Relaxed) && each.status().is_healthy())
        .count();
    assert_eq!(mode.healthy, healthy_members, "round {round}: the count");
    assert_eq!(
        pool.state.fail_static(),
        mode.healthy == 0,
        "round {round}: the gauge"
    );
    assert_eq!(
        mode.seq % 2 == 1,
        mode.healthy == 0,
        "round {round}: the parity of seq {}",
        mode.seq
    );
}

// The same race on real threads: three failures eject A while a reload takes it out or keeps it,
// at every relative timing the scheduler produces. Whatever the order, the count ends equal to the
// number of Healthy members, and the pool never enters fail-static because of a non-member.
#[test]
fn crossing_racing_reconcile_mode_on_real_threads_keeps_the_count_exact() {
    within(LIMIT, || {
        const ROUNDS: u64 = 400;
        let pool = two();
        let (a, b) = (upstream(&pool, 0), upstream(&pool, 1));
        let both = arcs(&[a, b]);
        let only_b = arcs(&[b]);
        let mut rng = Xorshift::new(11);
        for round in 0..ROUNDS {
            // Both Healthy and members, as a reload that changes nothing leaves them.
            assert_eq!(reconcile_state(&pool.state, &both, &both), None);
            assert_eq!(mode(&pool), (2, 0), "round {round}: the start");
            let next = if round % 2 == 0 { &only_b } else { &both };
            let (ejecting_delay, reloading_delay) = (rng.below(300), rng.below(300));
            let start = Barrier::new(2);

            thread::scope(|scope| {
                scope.spawn(|| {
                    start.wait();
                    for _ in 0..ejecting_delay {
                        std::hint::spin_loop();
                    }
                    for _ in 0..3 {
                        apply_at(a, Event::ConnectFailed(None), round * 1_000_000);
                    }
                });
                scope.spawn(|| {
                    start.wait();
                    for _ in 0..reloading_delay {
                        std::hint::spin_loop();
                    }
                    // The change, if any, is logged by the reload; here only the count matters.
                    let _change = pool.state.reconcile_mode(&both, next);
                });
            });

            assert_eq!(word(a).state, State::Ejected, "round {round}");
            assert_count_exact(&pool, round);
            assert!(
                !pool.state.fail_static(),
                "round {round}: B is a Healthy member throughout"
            );
            restore(a);
            assert_count_exact(&pool, round);
        }
    });
}
