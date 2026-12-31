//! Which instance of an upstream a reload serves.
//!
//! It is the live one when the id comes back to the pool it was in, a fresh one when it comes from
//! another pool.

use std::sync::{Arc, Weak};

use super::{A, B, C, D, Held, TestResult, active, current, instance, pool, reload, started};
use crate::test_support::bounded;
use crate::upstream::ConnectError;

// An upstream removed and re-added keeps its counters. A request still running on it keeps it
// alive and counting while it is out of the configuration, so the registry finds it.
#[test]
fn removed_then_readded_upstream_keeps_its_counters() -> TestResult {
    bounded(|| async {
        let reloader = started(&[("p", &[A, B])]);
        let mut held = Held::on(pool(&current(&reloader), "p"), 2).await;
        held.slot_mut(A)
            .record_connect(Err(&ConnectError::ConnectLocal));
        let original = Arc::downgrade(&held.upstream(A));
        assert_eq!(held.upstream(A).connect_errors(), 1);

        reload(&reloader, &[("p", &[B])])?;
        assert!(
            active(&current(&reloader), A).is_none(),
            "removed from the active configuration"
        );
        held.slot_mut(A)
            .record_connect(Err(&ConnectError::ConnectLocal));
        reload(&reloader, &[("p", &[A, B])])?;

        let readded = instance(&current(&reloader), A);
        assert!(
            Weak::ptr_eq(&original, &Arc::downgrade(&readded)),
            "the instance that still served requests comes back"
        );
        assert_eq!(
            readded.connect_errors(),
            2,
            "its counters, the one counted while removed included"
        );
        assert_eq!(readded.in_flight(), 2, "and the requests it still serves");
        Ok(())
    })
}

// Moving an idle upstream from A to B, while a request of the old snapshot is admitted on the old
// instance, and then moving it back reuses the old instance, whose request then belongs to the
// active upstream again.
#[test]
fn move_back_reuses_old_instance() -> TestResult {
    bounded(|| async {
        let reloader = started(&[("p", &[A, B]), ("q", &[C, D])]);
        let before = current(&reloader);
        let old = instance(&before, B);

        reload(&reloader, &[("p", &[A]), ("q", &[C, D, B])])?;
        let moved = current(&reloader);
        let fresh = instance(&moved, B);
        assert!(
            !Arc::ptr_eq(&old, &fresh),
            "an idle move gets a new instance"
        );

        // A request of the snapshot before the move, admitted after it, runs on the old instance.
        let held = Held::on(pool(&before, "p"), 1).await;
        assert!(
            Arc::ptr_eq(&held.upstream(B), &old),
            "the old snapshot still serves the old instance"
        );
        assert_eq!(old.in_flight(), 1);

        reload(&reloader, &[("p", &[A, B]), ("q", &[C, D])])?;

        let back = instance(&current(&reloader), B);
        assert!(
            Arc::ptr_eq(&back, &old),
            "the old instance comes back, busy as it is"
        );
        assert_eq!(back.in_flight(), 1, "with the request it kept");
        assert!(!Arc::ptr_eq(&back, &fresh));
        Ok(())
    })
}

// `draining` leaves out the instances the new snapshot serves by identity of the allocation.
// After A -> B -> A the id is served by the old instance and the
// instance of the interim pool, same id, must still be tracked: a filter by id would drop it.
#[test]
fn draining_excludes_reused_instances_by_ptr_eq() -> TestResult {
    bounded(|| async {
        let reloader = started(&[("p", &[A, B]), ("q", &[C, D])]);
        let first = current(&reloader);
        let original = instance(&first, B);

        reload(&reloader, &[("p", &[A]), ("q", &[C, D, B])])?;
        let second = current(&reloader);
        let interim = instance(&second, B);
        assert!(
            second
                .draining
                .iter()
                .filter_map(Weak::upgrade)
                .any(|upstream| Arc::ptr_eq(&upstream, &original)),
            "the instance of the pool it left drains"
        );

        reload(&reloader, &[("p", &[A, B]), ("q", &[C, D])])?;
        let third = current(&reloader);
        let active = instance(&third, B);
        assert!(Arc::ptr_eq(&active, &original), "A -> B -> A reuses A");

        let draining: Vec<_> = third.draining.iter().filter_map(Weak::upgrade).collect();
        assert!(
            draining
                .iter()
                .any(|upstream| Arc::ptr_eq(upstream, &interim)),
            "the interim instance has the id of an active one and still drains"
        );
        assert!(
            !draining
                .iter()
                .any(|upstream| Arc::ptr_eq(upstream, &active)),
            "an instance the snapshot serves does not drain"
        );
        assert_eq!(
            draining
                .iter()
                .filter(|upstream| Arc::ptr_eq(upstream, &interim))
                .count(),
            1,
            "once"
        );
        Ok(())
    })
}
