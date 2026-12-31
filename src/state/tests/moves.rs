//! An upstream that changes pool under a reload.
//!
//! The move is rejected while any live instance of its id has a request. When it is idle, the new
//! pool gets a fresh instance bound to it.

use std::sync::Arc;

use super::{
    A, B, C, D, E, Held, TestResult, current, id, instance, pool, reload, same_state, started,
};
use crate::pool::State;
use crate::state::Error;
use crate::test_support::bounded;

/// Asserts that `result` is a rejection for the busy upstream on `port`.
fn assert_busy(result: Result<(), Error>, port: u16, what: &str) {
    match result {
        Err(Error::UpstreamBusy { upstream }) => {
            assert_eq!(upstream.to_string(), id(port), "{what}");
        }
        other => panic!("{what}: expected a rejection for {port}, got {other:?}"),
    }
}

// A move with `in_flight > 0` rejects the whole reload, which changes nothing; once the request is
// over the same reload is accepted.
#[test]
fn move_rejected_while_in_flight() -> TestResult {
    bounded(|| async {
        let reloader = started(&[("p", &[A, B]), ("q", &[C, D])]);
        let before = current(&reloader);
        let held = Held::on(pool(&before, "p"), 1).await;

        let rejected = reload(&reloader, &[("p", &[A]), ("q", &[C, D, B])]);

        assert_busy(rejected, B, "a request holds a slot of B");
        assert!(
            Arc::ptr_eq(&before, &current(&reloader)),
            "the old snapshot stays"
        );
        drop(held);
        reload(&reloader, &[("p", &[A]), ("q", &[C, D, B])])?;
        assert!(
            pool(&current(&reloader), "q")
                .upstreams()
                .iter()
                .any(|upstream| upstream.config().port() == B),
            "idle, B moves"
        );
        Ok(())
    })
}

// `light > 0` blocks a move the same way.
#[test]
fn move_rejected_while_light_in_flight() -> TestResult {
    bounded(|| async {
        let reloader = started(&[("p", &[A, B]), ("q", &[C, D])]);
        let before = current(&reloader);
        // The least loaded upstream takes each one, so two units land on A and B.
        let units = [
            pool(&before, "p")
                .pick_light()
                .expect("below the light cap"),
            pool(&before, "p")
                .pick_light()
                .expect("below the light cap"),
        ];
        assert!(
            units
                .iter()
                .any(|unit| unit.upstream().config().port() == B),
            "a light request runs on B"
        );

        let rejected = reload(&reloader, &[("p", &[A]), ("q", &[C, D, B])]);

        assert_busy(rejected, B, "a light request runs on B");
        assert!(Arc::ptr_eq(&before, &current(&reloader)));
        drop(units);
        reload(&reloader, &[("p", &[A]), ("q", &[C, D, B])])?;
        Ok(())
    })
}

// A move reuses nothing of the old instance. The new one is Healthy, counted from zero and bound
// to the new pool's state; the old one keeps its own state and pool.
#[test]
fn idle_move_gets_fresh_state() -> TestResult {
    bounded(|| async {
        let reloader = started(&[("p", &[A, B]), ("q", &[C, D])]);
        let before = current(&reloader);
        let mut held = Held::on(pool(&before, "p"), 4).await;
        held.eject(B).await;
        let old = instance(&before, B);
        drop(held);
        assert_eq!(old.state(), State::Ejected, "the old instance is ejected");
        assert_eq!(old.ejections(crate::pool::Reason::NoProgress), 1);

        reload(&reloader, &[("p", &[A]), ("q", &[C, D, B])])?;

        let after = current(&reloader);
        let moved = instance(&after, B);
        assert!(!Arc::ptr_eq(&old, &moved), "a move allocates");
        assert_eq!(moved.state(), State::Healthy, "fresh health");
        assert_eq!(moved.ejections(crate::pool::Reason::NoProgress), 0);
        assert_eq!(moved.connect_errors(), 0);
        assert_eq!(moved.in_flight() + moved.light_in_flight(), 0);
        assert!(
            same_state(moved.pool_state(), pool(&after, "q").state()),
            "bound to the state of its new pool"
        );
        assert!(
            same_state(old.pool_state(), pool(&before, "p").state()),
            "the old instance keeps the old pool"
        );
        assert_eq!(old.state(), State::Ejected, "and its own health");
        Ok(())
    })
}

// A move B -> C is rejected while an older instance of the id, left by an earlier move, still has
// a request, although the instance of the registry is idle. Reusing the old
// instance for a move back is rejected in the same way while the interim instance is busy.
#[test]
fn move_rejected_while_other_live_instance_busy() -> TestResult {
    bounded(|| async {
        let reloader = started(&[("p", &[A, B]), ("q", &[C, D]), ("s", &[E])]);
        let first = current(&reloader);
        reload(&reloader, &[("p", &[A]), ("q", &[C, D, B]), ("s", &[E])])?;
        let second = current(&reloader);

        // The instance of the registry, in `q`, is busy: the move back would reuse the old one,
        // and the engine would be counted twice until that request ends.
        let interim = Held::on(pool(&second, "q"), 1).await;
        let back = reload(&reloader, &[("p", &[A, B]), ("q", &[C, D]), ("s", &[E])]);
        assert_busy(back, B, "the interim instance is busy");
        assert!(Arc::ptr_eq(&second, &current(&reloader)));
        drop(interim);

        // The old instance, found through `draining`, is busy: a move to a third pool allocates
        // a third instance, which the busy one would double.
        let stale = Held::on(pool(&first, "p"), 1).await;
        let onward = reload(&reloader, &[("p", &[A]), ("q", &[C, D]), ("s", &[E, B])]);
        assert_busy(onward, B, "the old instance is busy");
        assert!(Arc::ptr_eq(&second, &current(&reloader)));

        drop(stale);
        reload(&reloader, &[("p", &[A]), ("q", &[C, D]), ("s", &[E, B])])?;
        assert!(
            pool(&current(&reloader), "s")
                .upstreams()
                .iter()
                .any(|upstream| upstream.config().port() == B),
            "once every instance is idle the move is accepted"
        );
        Ok(())
    })
}
