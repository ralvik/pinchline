//! Unit tests of the reload and of `Reloader::apply`.
//!
//! They cover the two-stage reconciliation of a snapshot, the registry that finds the live
//! instances of an upstream and a pool again, the `counted` membership each pool keeps under its
//! mode lock, and the iterators over the live state.
//!
//! Every test starts a `Reloader` on a configuration of loopback upstreams that nothing connects
//! to, reloads it with other configurations, and reports on the upstreams through `Slot`s, as
//! requests do. The mode of a pool is observed through what it makes visible: the `fail_static`
//! gauge and the `seq` of the mode lines. An exact count under the pool's lock is thus an upstream
//! that flips the gauge exactly when the last Healthy member ejects or the first one is restored.
//! Time is paused, so an upstream can be ejected again after its 3 s of silence without waiting.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::Arc;
use std::time::Duration;

use super::{Error, Reloader, Snapshot};
use crate::config::Config;
use crate::metrics::Metrics;
use crate::pool::{Failure, Pool, PoolState, Slot, State, Upstream};
use crate::test_support::{Capture, TestResult};

mod draining;
mod membership;
mod moves;
mod phase;
mod pool_count;
mod rejection;
mod reuse;
mod serialization;

/// Ports of the loopback upstreams the configurations name; nothing listens on them.
const A: u16 = 8001;
const B: u16 = 8002;
const C: u16 = 8003;
const D: u16 = 8004;
const E: u16 = 8005;
const Z: u16 = 8009;

/// A pool of a test configuration: its name and the ports of its upstreams.
type PoolSpec<'a> = (&'a str, &'a [u16]);

/// More than the 3 s of silence after which a failure counts toward `no_progress`.
const SILENCE: Duration = Duration::from_secs(4);

/// The TOML of pools `pools` listening on `listen`.
///
/// `top` keys go before the first table and `tables` after the last pool. Every health check is
/// off, so no task of the check runs beside the test.
///
/// Pool `p` serves the model `m-p`. `max_in_flight` is large enough for the slots `Held` takes.
fn text_full(listen: &str, top: &str, pools: &[PoolSpec], tables: &str) -> String {
    let mut out = format!("listen_addr = \"{listen}\"\n{top}\n");
    for (name, ports) in pools {
        let upstreams = ports
            .iter()
            .map(|port| format!("\"http://127.0.0.1:{port}\""))
            .collect::<Vec<_>>()
            .join(", ");
        // Writing to a `String` cannot fail.
        let _ = write!(
            out,
            "[pools.{name}]\nmodels = [\"m-{name}\"]\nupstreams = [{upstreams}]\n\
             max_in_flight = 16\n\n"
        );
    }
    out.push_str(tables);
    out.push_str("\n[health_check]\nmode = \"off\"\n");
    out
}

fn text(pools: &[PoolSpec]) -> String {
    text_full("127.0.0.1:0", "", pools, "")
}

/// Parses `text`, which every caller wrote valid.
fn parse(text: &str) -> Config {
    Config::parse(text, &|_name: &str| None).expect("the test configuration is valid")
}

fn config(pools: &[PoolSpec]) -> Config {
    parse(&text(pools))
}

/// A reloader serving `pools`, its first snapshot built from them.
fn started(pools: &[PoolSpec]) -> Reloader {
    Reloader::new(&config(pools), Metrics::new())
}

/// Applies the configuration of `pools`.
fn reload(reloader: &Reloader, pools: &[PoolSpec]) -> Result<(), Error> {
    reloader.apply(Ok(config(pools)))
}

/// The snapshot published now.
fn current(reloader: &Reloader) -> Arc<Snapshot> {
    reloader.shared().snapshot.load_full()
}

fn id(port: u16) -> String {
    format!("127.0.0.1:{port}")
}

/// The active pool `name` of `snapshot`.
fn pool<'a>(snapshot: &'a Snapshot, name: &str) -> &'a Pool {
    snapshot
        .pools
        .iter()
        .find(|pool| pool.state().name().as_str() == name)
        .unwrap_or_else(|| panic!("the pool {name} is not active in the snapshot"))
}

/// The instance of the upstream on `port` that `snapshot` serves, if it serves one.
fn active(snapshot: &Snapshot, port: u16) -> Option<Arc<Upstream>> {
    snapshot
        .pools
        .iter()
        .flat_map(Pool::upstreams)
        .find(|upstream| upstream.config().identity().as_str() == id(port))
        .map(Arc::clone)
}

fn instance(snapshot: &Snapshot, port: u16) -> Arc<Upstream> {
    active(snapshot, port).unwrap_or_else(|| panic!("the upstream {port} is not active"))
}

/// The state of the active pool `name`, as an `Arc`.
fn pool_state(snapshot: &Snapshot, name: &str) -> Arc<PoolState> {
    Arc::clone(pool(snapshot, name).upstreams()[0].pool_state())
}

/// Whether two states are the same allocation.
fn same_state(left: &PoolState, right: &PoolState) -> bool {
    std::ptr::eq(left, right)
}

/// Slots held on every upstream of a pool, to report on them.
///
/// They report as the requests behind them would.
/// A slot reports one failure and one progress at most, so ejecting an upstream takes three of
/// them and restoring it one. Slots taken before an ejection are what lets a test restore an
/// upstream that a pool in normal mode no longer picks.
struct Held {
    slots: BTreeMap<u16, Vec<Slot>>,
}

impl Held {
    /// `per` slots on each upstream of `pool`, by port.
    ///
    /// Selection takes the least loaded upstream, so picking `per` times as many slots as there
    /// are upstreams gives each exactly `per`.
    async fn on(pool: &Pool, per: usize) -> Self {
        let mut slots: BTreeMap<u16, Vec<Slot>> = BTreeMap::new();
        for _ in 0..per * pool.upstreams().len() {
            let slot = pool.admit_slot().await.expect("the pool has room");
            slots
                .entry(slot.upstream().config().port())
                .or_default()
                .push(slot);
        }
        for (port, held) in &slots {
            assert_eq!(held.len(), per, "slots on {port}");
        }
        Self { slots }
    }

    fn upstream(&self, port: u16) -> Arc<Upstream> {
        Arc::clone(self.slot(port).upstream())
    }

    fn slot(&self, port: u16) -> &Slot {
        self.slots
            .get(&port)
            .and_then(|held| held.first())
            .unwrap_or_else(|| panic!("no slot is held on {port}"))
    }

    fn slot_mut(&mut self, port: u16) -> &mut Slot {
        self.slots
            .get_mut(&port)
            .and_then(|held| held.first_mut())
            .unwrap_or_else(|| panic!("no slot is held on {port}"))
    }

    /// Ejects the upstream on `port` with three silent failures, after the silence they need.
    async fn eject(&mut self, port: u16) {
        tokio::time::advance(SILENCE).await;
        let held = self
            .slots
            .get_mut(&port)
            .expect("slots are held on the port");
        for _ in 0..3 {
            let mut slot = held.pop().expect("a slot is left to fail");
            slot.record_failure(Failure::Broken);
        }
        let upstream = Arc::clone(held.first().expect("a slot is left to restore").upstream());
        assert_eq!(
            upstream.state(),
            State::Ejected,
            "{port} after three failures"
        );
    }

    /// Restores the ejected upstream on `port` with the progress of an older request.
    ///
    /// The request predates the ejection; any request restores a `no_progress` ejection.
    fn restore(&mut self, port: u16) {
        let held = self
            .slots
            .get_mut(&port)
            .expect("slots are held on the port");
        let mut slot = held.pop().expect("a slot is left to report progress");
        let upstream = Arc::clone(slot.upstream());
        slot.record_progress();
        assert_eq!(upstream.state(), State::Healthy, "{port} after progress");
    }
}

/// The `pool.fail_static.*` lines of `pool` in the order written: `("entered" | "left", seq,
/// reason)`.
fn mode_lines(capture: &Capture, pool: &str) -> Vec<(String, u64, String)> {
    capture
        .lines()
        .iter()
        .filter(|line| line["fields"]["pool.name"] == pool)
        .filter_map(|line| {
            let name = line["fields"]["event.name"].as_str()?;
            let kind = name.strip_prefix("pool.fail_static.")?;
            Some((
                kind.to_owned(),
                line["fields"]["pool.fail_static.seq"].as_u64()?,
                line["fields"]["pool.fail_static.reason"]
                    .as_str()?
                    .to_owned(),
            ))
        })
        .collect()
}

/// The mode lines of `pool` as `("entered" | "left", seq)`, without the reason.
fn mode_seqs(capture: &Capture, pool: &str) -> Vec<(&'static str, u64)> {
    mode_lines(capture, pool)
        .into_iter()
        .map(|(kind, seq, _reason)| match kind.as_str() {
            "entered" => ("entered", seq),
            "left" => ("left", seq),
            other => panic!("unexpected mode line {other}"),
        })
        .collect()
}

/// A configuration whose one pool, with no model, degrades to `http` and draws a load warning.
fn warning_text() -> String {
    "listen_addr = \"127.0.0.1:0\"\ndefault_pool = \"w\"\n\n\
     [pools.w]\nmodels = []\nupstreams = [\"http://127.0.0.1:8099\"]\nmax_in_flight = 4\n"
        .to_owned()
}

#[test]
fn a_reloader_serves_the_snapshot_it_started_with() {
    let reloader = started(&[("p", &[A, B])]);

    let snapshot = current(&reloader);

    assert_eq!(pool(&snapshot, "p").upstreams().len(), 2);
    assert!(snapshot.draining.is_empty(), "nothing drains at boot");
    assert!(snapshot.draining_pools.is_empty(), "no pool drains at boot");
}

/// A clone of the reloader applies to the same state as the original.
#[test]
fn a_clone_of_the_reloader_shares_its_snapshot() -> TestResult {
    let reloader = started(&[("p", &[A, B])]);
    let clone = reloader.clone();

    reload(&clone, &[("p", &[A])])?;

    assert_eq!(pool(&current(&reloader), "p").upstreams().len(), 1);
    Ok(())
}
