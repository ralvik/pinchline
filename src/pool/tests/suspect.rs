//! Suspicion in selection: an upstream whose streams all went quiet is chosen only when no other
//! candidate has room, and light requests do not use it.
//!
//! A stream that produced and then went quiet is the signal: `active_streams > 0` and no
//! progress for 3 s. The streams here are `ActiveStream` guards held by the test, which is what
//! `ProxyBody` holds from its first data chunk; the clock is the paused one.

use std::sync::Arc;

use tokio::time::advance;

use super::{admitted, eject, ms, on, pool_from, take_on, upstream};
use crate::pool::Slot;
use crate::state::{Pools, Shared};
use crate::test_support::{PoolRef, one_pool_config, quoted, run_bounded};

// The stream that made progress, 3 s ago, and has not ended, makes its upstream suspect. A suspect
// upstream comes after every non-suspect candidate with room, whatever its load, and is still
// chosen when it is the only one with room; the next progress, or the end of the stream, clears the
// suspicion.
#[test]
fn a_suspect_upstream_is_picked_last() {
    run_bounded(|| async {
        let pool = pool_from(
            &["http://127.0.0.1:8001", "http://127.0.0.1:8002"],
            "max_in_flight = 4\nmax_queue_depth = 0\n",
        )
        .expect("a valid test pool");
        let (first, second) = (upstream(&pool, 0), upstream(&pool, 1));
        // A stream of the first upstream: its slot is gone, so the upstream is the less loaded,
        // and the stream is still counted.
        let mut streaming = take_on(&pool, 0);
        streaming.record_progress();
        let stream = streaming.stream();
        drop(streaming);
        let mut busy: Vec<Slot> = vec![take_on(&pool, 1)];
        assert_eq!((first.in_flight(), second.in_flight()), (0, 1));
        assert_eq!(first.active_streams(), 1);

        advance(ms(2_500)).await;
        let early = admitted(&pool).await;
        assert!(
            on(&early, first),
            "2.5 s of silence is not suspicion: the less loaded upstream wins"
        );
        drop(early);

        advance(ms(1_000)).await;
        let late = admitted(&pool).await;
        assert!(
            on(&late, second),
            "3.5 s without progress and a stream still open: suspect, so picked last, though \
             it is the busier one"
        );
        busy.push(late);

        // The only candidate with room: the suspect is chosen, never refused.
        while second.in_flight() < 4 {
            busy.push(take_on(&pool, 1));
        }
        let only = admitted(&pool).await;
        assert!(on(&only, first), "a suspect upstream is still selectable");
        drop(only);

        // Progress clears it: of any slot of the upstream, here a new one.
        busy.pop();
        let mut fresh = take_on(&pool, 0);
        fresh.record_progress();
        let cleared = admitted(&pool).await;
        assert!(
            on(&cleared, first),
            "progress, then the less loaded upstream wins again"
        );
        drop((cleared, fresh));

        // And the end of the stream clears it when no progress comes.
        advance(ms(3_500)).await;
        let suspect_again = admitted(&pool).await;
        assert!(on(&suspect_again, second), "silent again, suspect again");
        drop(suspect_again);
        drop(stream);
        assert_eq!(first.active_streams(), 0, "the guard gives the stream back");
        let ended = admitted(&pool).await;
        assert!(
            on(&ended, first),
            "no stream open: silence alone is not suspicion"
        );
    });
}

// In fail-static the free trial comes before everything, suspicion included: `without_trial` is the
// first key of the rank.
#[test]
fn in_fail_static_the_free_trial_comes_before_suspicion() {
    run_bounded(|| async {
        let pool = pool_from(
            &["http://127.0.0.1:8001", "http://127.0.0.1:8002"],
            "max_in_flight = 4\nmax_queue_depth = 0\n",
        )
        .expect("a valid test pool");
        let (first, second) = (upstream(&pool, 0), upstream(&pool, 1));
        let mut streaming = take_on(&pool, 0);
        streaming.record_progress();
        let _stream = streaming.stream();
        drop(streaming);
        advance(ms(3_500)).await;
        eject(first);
        eject(second);
        assert!(pool.state.fail_static());
        first.promote_for_test(u64::MAX, true);

        let trial = admitted(&pool).await;

        assert!(on(&trial, first), "the trial of the suspect goes first");
        assert!(trial.trial.is_some());
    });
}

// A light request takes the Healthy upstream with the fewest requests in flight; it does not use
// suspicion.
#[test]
fn light_requests_ignore_suspicion() {
    run_bounded(|| async {
        let pool = pool_from(
            &["http://127.0.0.1:8001", "http://127.0.0.1:8002"],
            "max_in_flight = 4\nmax_queue_depth = 0\n",
        )
        .expect("a valid test pool");
        let first = upstream(&pool, 0);
        let mut streaming = take_on(&pool, 0);
        streaming.record_progress();
        let _stream = streaming.stream();
        drop(streaming);
        let _busy = take_on(&pool, 1);
        advance(ms(3_500)).await;

        let light = pool.pick_light().expect("a light unit is free");

        assert!(
            Arc::ptr_eq(light.upstream(), first),
            "the suspect upstream is the less loaded one, and a light request does not mind"
        );
    });
}

// The view says what selection sees. Through the public `UpstreamView`, on the paused clock.
#[test]
fn the_view_reports_a_suspect_upstream() {
    run_bounded(|| async {
        let config = one_pool_config(
            "\"m\"",
            &quoted(&["http://127.0.0.1:8001", "http://127.0.0.1:8002"]),
            "max_in_flight = 4\nmax_queue_depth = 0\n",
            "",
        )
        .expect("a valid test config");
        let shared = Arc::new(Shared::new(&config));
        let pools = Pools::new(Arc::clone(&shared));
        let pool = PoolRef::of(&shared, 0);
        let view = pools
            .upstream("127.0.0.1:8001")
            .expect("the first upstream is in the view");
        let other = pools
            .upstream("127.0.0.1:8002")
            .expect("the second upstream is in the view");

        let mut streaming = take_on(&pool, 0);
        streaming.record_progress();
        let stream = streaming.stream();
        assert!(!view.suspect(), "it just made progress");
        advance(ms(2_999)).await;
        assert!(!view.suspect(), "just under 3 s");
        advance(ms(1_001)).await;
        assert!(view.suspect(), "a stream open and 4 s of silence");
        assert!(!other.suspect(), "a view is of its own upstream");

        streaming.record_progress();
        assert!(!view.suspect(), "progress clears it");
        advance(ms(4_000)).await;
        assert!(view.suspect());
        drop(stream);
        assert!(!view.suspect(), "no stream open, no suspicion");
    });
}
