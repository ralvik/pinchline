//! What each pool counts as its Healthy members across reloads.
//!
//! The tests cover the `counted` flag, the count recomputed under the mode lock, and the parity
//! of `seq`.
//!
//! The count and `seq` are read through their visible faces. `fail_static` is a copy of
//! "the count is zero", so a count that is exact flips it exactly when the last Healthy member is
//! ejected and when one is restored. The `seq` of the mode lines is odd exactly while the pool is
//! in fail-static, whoever moved it.

use std::collections::BTreeMap;
use std::sync::Arc;

use super::{
    A, B, C, Held, TestResult, Z, current, instance, mode_lines, mode_seqs, pool, pool_state,
    reload, same_state, started,
};
use crate::test_support::{Capture, bounded};

// The upstreams of a pool that leaves the configuration stay counted, so its count, `seq` and
// gauge stay exact while it drains: it is neither forced into fail-static nor deaf to the
// ejection of its last Healthy member, which a request still running on it can cause.
#[test]
fn removed_pool_members_stay_counted() -> TestResult {
    bounded(|| async {
        let (capture, _guard) = Capture::start();
        let reloader = started(&[("p", &[A, B]), ("q", &[Z])]);
        let before = current(&reloader);
        let state = pool_state(&before, "p");
        let mut held = Held::on(pool(&before, "p"), 8).await;
        held.eject(B).await;
        assert!(!state.fail_static(), "A is Healthy");

        reload(&reloader, &[("q", &[Z])])?;
        assert!(
            !state.fail_static(),
            "removing the pool does not push it into fail-static"
        );

        held.eject(A).await;
        assert!(state.fail_static(), "the last Healthy member ejects");
        held.restore(B);
        assert!(!state.fail_static(), "a member is Healthy again");
        held.eject(B).await;
        assert!(state.fail_static());
        held.restore(A);
        assert!(!state.fail_static());

        let lines = mode_lines(&capture, "p");
        assert_eq!(
            mode_seqs(&capture, "p"),
            [("entered", 1), ("left", 2), ("entered", 3), ("left", 4)],
            "the removed pool logs its own transitions, paired"
        );
        assert!(
            lines.iter().all(|(_kind, _seq, reason)| reason != "reload"),
            "the crossings of the members, not a reload, moved it: {lines:?}"
        );
        Ok(())
    })
}

// A pool removed while one member is Ejected and another Healthy keeps normal selection for the
// requests that hold the snapshot before the swap. A pool forced into fail-static would
// send the next one to the least loaded upstream, the Ejected one.
#[test]
fn removed_pool_keeps_normal_selection_for_pre_swap_requests() -> TestResult {
    bounded(|| async {
        let reloader = started(&[("p", &[A, B]), ("q", &[Z])]);
        let before = current(&reloader);
        let mut held = Held::on(pool(&before, "p"), 4).await;
        held.eject(B).await;
        // B holds 1 slot and A 4: the least loaded upstream of a fail-static pool is B.
        reload(&reloader, &[("q", &[Z])])?;

        let mut picks = Vec::new();
        for _ in 0..3 {
            picks.push(
                pool(&before, "p")
                    .admit_slot()
                    .await
                    .expect("the removed pool has room"),
            );
        }

        assert!(
            picks
                .iter()
                .all(|slot| slot.upstream().config().port() == A),
            "only the Healthy member takes the requests"
        );
        assert!(!pool_state(&before, "p").fail_static());
        Ok(())
    })
}

// A pool re-added with a subset of its members counts exactly that subset's Healthy ones. The
// members that stay out are uncounted, and so is their ejection.
#[test]
fn readded_pool_with_subset_has_exact_healthy_count() -> TestResult {
    bounded(|| async {
        let (capture, _guard) = Capture::start();
        let reloader = started(&[("p", &[A, B, C]), ("q", &[Z])]);
        let before = current(&reloader);
        let state = pool_state(&before, "p");
        let mut held = Held::on(pool(&before, "p"), 8).await;
        held.eject(C).await;

        reload(&reloader, &[("q", &[Z])])?;
        reload(&reloader, &[("p", &[A, C]), ("q", &[Z])])?;

        assert!(
            same_state(&pool_state(&current(&reloader), "p"), &state),
            "the pool state of the live pool comes back"
        );
        assert!(!state.fail_static(), "A is Healthy");
        held.eject(B).await;
        assert!(
            !state.fail_static(),
            "B is not a member: its ejection counts nowhere"
        );
        held.eject(A).await;
        assert!(
            state.fail_static(),
            "A was the one Healthy member: a count of 2 or 3 would still be above zero"
        );
        held.restore(C);
        assert!(!state.fail_static());
        held.restore(B);
        assert!(!state.fail_static(), "nor does the restore of B");

        assert_eq!(
            mode_seqs(&capture, "p"),
            [("entered", 1), ("left", 2)],
            "no line for B, and none from the reloads: the parity already agreed"
        );
        Ok(())
    })
}

/// What a row of the table does to a member while the pool is unconfigured.
#[derive(Clone, Copy, Debug)]
enum Act {
    Eject(u16),
    Restore(u16),
}

/// One combination of the table.
///
/// It says which members are Ejected when the pool leaves, what happens to them while it is out,
/// and which members it comes back with. `C` is a new upstream.
struct Row {
    label: &'static str,
    ejected_before: &'static [u16],
    while_removed: &'static [Act],
    readded: &'static [u16],
}

/// Asserts that the mode lines of `pool` pair up.
///
/// They alternate from `entered`, `seq` counts them from 1 (so `entered` is odd and `left` even),
/// and the last one says what the gauge says.
fn assert_paired(capture: &Capture, pool: &str, fail_static: bool, what: &str) {
    let lines = mode_seqs(capture, pool);
    for (index, (kind, seq)) in lines.iter().enumerate() {
        let expected = if index % 2 == 0 { "entered" } else { "left" };
        assert_eq!(*kind, expected, "{what}: line {index} of {lines:?}");
        assert_eq!(
            *seq,
            u64::try_from(index + 1).expect("a few lines"),
            "{what}: the seq counts the lines, none skipped or repeated: {lines:?}"
        );
    }
    assert_eq!(
        lines.len() % 2 == 1,
        fail_static,
        "{what}: the last line agrees with the gauge: {lines:?}"
    );
}

// Whatever the members' health at removal, during it and at re-addition, `seq` stays odd exactly
// while the pool is in fail-static, each change is logged once and the lines pair. A reload logs
// only when the recomputed count disagrees with the parity.
#[test]
#[expect(
    clippy::too_many_lines,
    reason = "one row per combination of the table, written out"
)]
fn pool_readd_preserves_seq_parity_and_log_pairing() -> TestResult {
    bounded(|| async {
        use Act::{Eject, Restore};
        let rows = [
            Row {
                label: "all Healthy, back as it was",
                ejected_before: &[],
                while_removed: &[],
                readded: &[A, B],
            },
            Row {
                label: "one Ejected, back as it was",
                ejected_before: &[B],
                while_removed: &[],
                readded: &[A, B],
            },
            Row {
                label: "one Ejected, restored while out",
                ejected_before: &[B],
                while_removed: &[Restore(B)],
                readded: &[A, B],
            },
            Row {
                label: "one Ejected, the Healthy one ejects while out",
                ejected_before: &[B],
                while_removed: &[Eject(A)],
                readded: &[A, B],
            },
            Row {
                label: "all Ejected, back as it was",
                ejected_before: &[A, B],
                while_removed: &[],
                readded: &[A, B],
            },
            Row {
                label: "all Ejected, one restored while out",
                ejected_before: &[A, B],
                while_removed: &[Restore(A)],
                readded: &[A, B],
            },
            Row {
                label: "all Ejected, both restored while out",
                ejected_before: &[A, B],
                while_removed: &[Restore(A), Restore(B)],
                readded: &[A, B],
            },
            Row {
                label: "all Ejected, back with a new Healthy upstream",
                ejected_before: &[A, B],
                while_removed: &[],
                readded: &[A, C],
            },
            Row {
                label: "one Ejected, back with only the Ejected one",
                ejected_before: &[B],
                while_removed: &[],
                readded: &[B],
            },
            Row {
                label: "all Ejected, the dropped one restored, back with the Ejected one",
                ejected_before: &[A, B],
                while_removed: &[Restore(A)],
                readded: &[B],
            },
            Row {
                label: "all Healthy, both eject while out, back with one",
                ejected_before: &[],
                while_removed: &[Eject(A), Eject(B)],
                readded: &[A],
            },
            Row {
                label: "all Healthy, back with a new upstream only",
                ejected_before: &[],
                while_removed: &[],
                readded: &[C],
            },
        ];

        for row in rows {
            let what = row.label;
            let (capture, _guard) = Capture::start();
            let reloader = started(&[("p", &[A, B]), ("q", &[Z])]);
            let before = current(&reloader);
            let state = pool_state(&before, "p");
            let mut held = Held::on(pool(&before, "p"), 8).await;
            let mut healthy: BTreeMap<u16, bool> = BTreeMap::from([(A, true), (B, true)]);
            for port in row.ejected_before {
                held.eject(*port).await;
                healthy.insert(*port, false);
            }

            reload(&reloader, &[("q", &[Z])])?;
            for act in row.while_removed {
                match *act {
                    Eject(port) => {
                        held.eject(port).await;
                        healthy.insert(port, false);
                    }
                    Restore(port) => {
                        held.restore(port);
                        healthy.insert(port, true);
                    }
                }
            }
            reload(&reloader, &[("p", row.readded), ("q", &[Z])])?;

            // A member the pool has never seen is a fresh instance: Healthy.
            let is_healthy = |port: &u16| healthy.get(port).copied().unwrap_or(true);
            let in_fail_static = !row.readded.iter().any(is_healthy);
            assert!(
                same_state(&pool_state(&current(&reloader), "p"), &state),
                "{what}: the pool state is the live one"
            );
            assert_eq!(state.fail_static(), in_fail_static, "{what}: the gauge");
            assert_paired(&capture, "p", in_fail_static, what);

            // The count is exact, not just the sign: ejecting the Healthy members one by one flips
            // the gauge at the last of them and not before. A new member has no slot to report with.
            if row.readded.iter().all(|port| *port == A || *port == B) {
                let members: Vec<u16> = row.readded.iter().copied().filter(is_healthy).collect();
                for (index, port) in members.iter().enumerate() {
                    held.eject(*port).await;
                    let last = index + 1 == members.len();
                    assert_eq!(state.fail_static(), last, "{what}: after ejecting {port}");
                }
                assert_paired(&capture, "p", in_fail_static || !members.is_empty(), what);
            }
        }
        Ok(())
    })
}

// An upstream removed from a surviving pool is uncounted while it drains, and counted again when
// the same pool takes it back (it is still the live instance).
#[test]
fn readding_draining_upstream_restores_membership() -> TestResult {
    bounded(|| async {
        let (capture, _guard) = Capture::start();
        let reloader = started(&[("p", &[A, B]), ("q", &[Z])]);
        let before = current(&reloader);
        let state = pool_state(&before, "p");
        let mut held = Held::on(pool(&before, "p"), 8).await;
        held.eject(B).await;
        assert!(!state.fail_static(), "A is Healthy");

        reload(&reloader, &[("p", &[B]), ("q", &[Z])])?;
        assert!(state.fail_static(), "the only member left is Ejected");
        assert_eq!(
            mode_lines(&capture, "p"),
            [("entered".to_owned(), 1, "reload".to_owned())],
            "a reload moves the mode and says so, once"
        );

        held.eject(A).await;
        held.restore(A);
        assert!(
            state.fail_static(),
            "A drains uncounted: its ejection and its restore change nothing"
        );
        assert_eq!(mode_seqs(&capture, "p").len(), 1, "and log nothing");

        reload(&reloader, &[("p", &[A, B]), ("q", &[Z])])?;
        assert!(!state.fail_static(), "A, Healthy, is a member again");
        assert!(
            Arc::ptr_eq(&held.upstream(A), &instance(&current(&reloader), A)),
            "the draining instance is the one that returns"
        );
        held.eject(A).await;
        assert!(
            state.fail_static(),
            "and it counts again: it was its last Healthy member"
        );

        assert_eq!(
            mode_lines(&capture, "p"),
            [
                ("entered".to_owned(), 1, "reload".to_owned()),
                ("left".to_owned(), 2, "reload".to_owned()),
                ("entered".to_owned(), 3, "no_progress".to_owned()),
            ]
        );
        Ok(())
    })
}

// An upstream moved out of a pool while idle, and then used by a request of the snapshot before
// the move, is not counted in the old pool: its health no longer moves the old pool's count, nor
// the new pool's, which counts its fresh instance.
#[test]
fn idle_move_with_pre_swap_request_keeps_old_pool_exact() -> TestResult {
    bounded(|| async {
        let reloader = started(&[("p", &[A, B]), ("q", &[C])]);
        let before = current(&reloader);
        let old = instance(&before, B);
        let old_state = pool_state(&before, "p");

        reload(&reloader, &[("p", &[A]), ("q", &[C, B])])?;
        let after = current(&reloader);
        let new_state = pool_state(&after, "q");
        let mut held = Held::on(pool(&before, "p"), 8).await;
        assert!(
            Arc::ptr_eq(&held.upstream(B), &old),
            "the request of the old snapshot runs on the old instance"
        );

        let (capture, _guard) = Capture::start();
        held.eject(B).await;
        assert!(
            !old_state.fail_static(),
            "the old instance is out of p: its ejection does not count there, A is Healthy"
        );
        assert!(
            !new_state.fail_static(),
            "nor in q, which counts a fresh B and C"
        );
        held.eject(A).await;
        assert!(old_state.fail_static(), "A is the one member of p left");
        held.restore(B);
        assert!(
            old_state.fail_static(),
            "the old instance does not count in p"
        );
        held.restore(A);
        assert!(!old_state.fail_static());
        assert!(!new_state.fail_static());

        assert_eq!(
            mode_seqs(&capture, "p"),
            [("entered", 1), ("left", 2)],
            "paired, and none for the old instance"
        );
        assert!(mode_seqs(&capture, "q").is_empty(), "q never changed mode");
        Ok(())
    })
}
