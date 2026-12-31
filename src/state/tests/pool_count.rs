//! How many pools exist on each pool state across reloads.
//!
//! The number decides whether a freed slot wakes one waiter of the queue or all of them.
//!
//! The count follows the snapshots: every live one has a pool on the state. It has to come back
//! to one when the old snapshot goes, or a release would wake the whole queue for ever, and it
//! must not move for a reload that is refused.

use super::{
    A, B, C, D, E, Held, TestResult, config, current, parse, pool, pool_state, reload, started,
    text_full,
};
use crate::config::Config;
use crate::state::{Error, Snapshot};
use crate::test_support::{Capture, bounded};

#[test]
fn a_pool_is_counted_twice_until_the_old_snapshot_is_gone() -> TestResult {
    let reloader = started(&[("p", &[A])]);
    let old = current(&reloader);
    let state = pool_state(&old, "p");
    assert_eq!(state.live_pool_count(), 1, "the first snapshot");

    reload(&reloader, &[("p", &[A, B])])?;

    let last = std::sync::Arc::clone(&old);
    assert_eq!(state.live_pool_count(), 2, "the old snapshot is still held");
    drop(old);
    assert_eq!(state.live_pool_count(), 2, "by one more holder");
    drop(last);
    assert_eq!(state.live_pool_count(), 1);
    Ok(())
}

#[test]
fn a_removed_pool_is_counted_down_to_zero_while_its_state_lives() -> TestResult {
    let reloader = started(&[("p", &[A]), ("q", &[C])]);
    let old = current(&reloader);
    let state = pool_state(&old, "q");

    reload(&reloader, &[("p", &[A])])?;

    assert_eq!(state.live_pool_count(), 1, "only the old snapshot has it");
    drop(old);
    assert_eq!(state.live_pool_count(), 0);

    // Added again while the state is alive, it is counted on the same state.
    reload(&reloader, &[("p", &[A]), ("q", &[C])])?;
    assert_eq!(state.live_pool_count(), 1);
    Ok(())
}

// `r` has left the configuration with a request on it, so the counts to keep are not all one and
// a refusal that counted anything, up or down, would show on each kind of pool.
#[test]
fn a_refused_reload_leaves_every_count_as_it_was() -> TestResult {
    bounded(|| async {
        let (_capture, _guard) = Capture::start();
        let reloader = started(&[("p", &[A, B]), ("q", &[C, D]), ("r", &[E])]);
        let first = current(&reloader);
        let states = ["p", "q", "r"].map(|name| pool_state(&first, name));
        let _on_r = Held::on(pool(&first, "r"), 1).await;
        let _on_p = Held::on(pool(&first, "p"), 1).await;
        drop(first);
        reload(&reloader, &[("p", &[A, B]), ("q", &[C, D])])?;
        let counts = || states.each_ref().map(|state| state.live_pool_count());
        let before = counts();
        assert_eq!(before, [1, 1, 0]);

        // A is busy, which is found for `q`, after `p` has been prepared.
        let busy_move = reload(&reloader, &[("p", &[B]), ("q", &[A, C, D]), ("r", &[E])]);
        assert!(
            matches!(busy_move, Err(Error::UpstreamBusy { .. })),
            "{busy_move:?}"
        );
        assert_eq!(counts(), before, "an upstream that cannot move");

        let fixed_key = reloader.apply(Ok(parse(&text_full(
            "127.0.0.1:0",
            "admin_addr = \"127.0.0.1:19090\"",
            &[("p", &[A, B]), ("q", &[C, D]), ("r", &[E])],
            "",
        ))));
        assert!(
            matches!(fixed_key, Err(Error::NotReloadable { .. })),
            "{fixed_key:?}"
        );
        assert_eq!(counts(), before, "a key that only a restart changes");

        let unloadable = reloader.apply(Config::parse("not a configuration", &|_name: &str| None));
        assert!(
            matches!(unloadable, Err(Error::Config(_))),
            "{unloadable:?}"
        );
        assert_eq!(counts(), before, "a file that does not load");
        Ok(())
    })
}

// A pool counted before the reload is accepted would change how the releases of the serving pools
// wake their queue. So a plan leaves their counts as they were, both while it is held and once it
// is dropped. The counts are read after `prepare_reload` returns, not while it runs.
#[test]
fn a_plan_counts_no_pool_until_it_is_committed() -> TestResult {
    let reloader = started(&[("p", &[A, B]), ("q", &[C])]);
    let serving = current(&reloader);
    let states = ["p", "q"].map(|name| pool_state(&serving, name));
    let counts = || states.each_ref().map(|state| state.live_pool_count());
    let next = config(&[("p", &[A]), ("q", &[C, D])]);
    let mut state = reloader
        .state
        .lock()
        .expect("the reload lock is never poisoned in this test");

    let dropped = Snapshot::prepare_reload(&next, &serving, &state.registry)?;
    assert_eq!(counts(), [1, 1], "while the plan exists");
    drop(dropped);
    assert_eq!(counts(), [1, 1], "and once it is dropped");

    let plan = Snapshot::prepare_reload(&next, &serving, &state.registry)?;
    let (snapshot, _changes) = plan.commit(&mut state.registry);
    assert_eq!(counts(), [2, 2], "the commit builds the pools");
    drop(snapshot);
    assert_eq!(counts(), [1, 1]);
    Ok(())
}
