//! The iterators over the live state of a snapshot.
//!
//! They yield the active entries and the live ones of `draining` and `draining_pools`, each once,
//! none once the state is gone.

use super::{A, B, C, D, E, Held, TestResult, current, pool, reload, started};
use crate::state::Snapshot;
use crate::test_support::bounded;

/// Ports of the upstreams `snapshot.live_upstreams()` yields, sorted.
fn live_ports(snapshot: &Snapshot) -> Vec<u16> {
    let mut ports: Vec<u16> = snapshot
        .live_upstreams()
        .map(|upstream| upstream.config().port())
        .collect();
    ports.sort_unstable();
    ports
}

/// Addresses of the allocations `snapshot.live_upstreams()` yields: two equal ones are one
/// upstream yielded twice.
fn live_addresses(snapshot: &Snapshot) -> Vec<usize> {
    let mut addresses: Vec<usize> = snapshot
        .live_upstreams()
        .map(|upstream| std::sync::Arc::as_ptr(&upstream).addr())
        .collect();
    addresses.sort_unstable();
    addresses
}

fn live_pool_names(snapshot: &Snapshot) -> Vec<String> {
    let mut names: Vec<String> = snapshot
        .live_pools()
        .map(|state| state.name().as_str().to_owned())
        .collect();
    names.sort_unstable();
    names
}

fn assert_distinct(addresses: &[usize], what: &str) {
    let mut unique = addresses.to_vec();
    unique.dedup();
    assert_eq!(unique.len(), addresses.len(), "{what}: an entry twice");
}

// `live_upstreams()` and `live_pools()` yield the active entries and every live draining one once,
// also after an A -> B -> A move that leaves two instances of an id, and stop yielding an entry
// once its state is dropped.
#[test]
fn live_state_iterators_yield_draining_once_and_drop_after() -> TestResult {
    bounded(|| async {
        let reloader = started(&[("p", &[A, B]), ("q", &[C, D]), ("r", &[E])]);
        let first = current(&reloader);
        let slots_on_p = Held::on(pool(&first, "p"), 1).await;
        let slots_on_r = Held::on(pool(&first, "r"), 1).await;

        // A leaves `p` and the pool `r` leaves the configuration; requests keep both alive.
        reload(&reloader, &[("p", &[B]), ("q", &[C, D])])?;
        let second = current(&reloader);
        assert_eq!(live_ports(&second), [A, B, C, D, E]);
        assert_distinct(&live_addresses(&second), "after the removals");
        assert_eq!(live_pool_names(&second), ["p", "q", "r"]);

        // D goes to `p` while idle, then comes back: two instances of its id are alive.
        reload(&reloader, &[("p", &[B, D]), ("q", &[C])])?;
        let interim = current(&reloader);
        reload(&reloader, &[("p", &[B]), ("q", &[C, D])])?;
        let third = current(&reloader);
        assert_eq!(
            live_ports(&third),
            [A, B, C, D, D, E],
            "the active D and the interim one, once each"
        );
        assert_distinct(&live_addresses(&third), "after A -> B -> A");
        assert_eq!(live_pool_names(&third), ["p", "q", "r"]);

        drop((first, second, interim, slots_on_p, slots_on_r));

        assert_eq!(
            live_ports(&third),
            [B, C, D],
            "what nothing holds is gone from the live state"
        );
        assert_eq!(live_pool_names(&third), ["p", "q"]);
        Ok(())
    })
}
