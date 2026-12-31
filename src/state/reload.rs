//! Reconciliation of a reload: which live pool states and upstreams the next snapshot keeps.
//!
//! It runs in two stages. [`Snapshot::prepare_reload`] reads the serving snapshot and the
//! [`Registry`] and changes nothing, so a refusal leaves no trace; [`ReloadPlan::commit`] is
//! infallible and applies the plan just before the snapshot is stored. Both run under the reload
//! lock, which `Reloader` holds.

use std::collections::BTreeMap;
use std::sync::{Arc, Weak};

use super::{Error, Snapshot};
use crate::config::{self, Config, PoolName, UpstreamId};
use crate::pool::{Pool, PoolState, ReloadModeChange, Upstream};

impl Snapshot {
    /// Prepares a reload to `config` over the live state of `prev` and `registry`.
    ///
    /// Changes nothing that exists, so a refusal leaves no trace. It builds no [`Pool`]: that
    /// would change how the releases of the pools already serving wake their queue.
    ///
    /// A pool keeps its state when the registry still holds it. An upstream keeps its instance
    /// when one of its live instances is bound to that state; otherwise it gets a fresh one.
    ///
    /// # Errors
    ///
    /// [`Error::UpstreamBusy`] when a live instance of an upstream other than the one the next
    /// snapshot serves has a slot or a light request.
    ///
    /// # Panics
    ///
    /// As [`Snapshot::build`], for a `config` that was not validated.
    pub(crate) fn prepare_reload<'a>(
        config: &'a Config,
        prev: &Snapshot,
        registry: &Registry,
    ) -> Result<ReloadPlan<'a>, Error> {
        let draining: Vec<Arc<Upstream>> = prev.draining.iter().filter_map(Weak::upgrade).collect();
        // Every live instance of `prev`: the members whose flags the commit clears, and the
        // source of the next `draining`.
        let live: Vec<Arc<Upstream>> = prev
            .pools
            .iter()
            .flat_map(Pool::upstreams)
            .chain(&draining)
            .cloned()
            .collect();
        let mut pools = Vec::with_capacity(config.pools.len());
        for (name, pool) in &config.pools {
            let state = registry
                .pools
                .get(name)
                .and_then(Weak::upgrade)
                .unwrap_or_else(|| PoolState::fresh(name, pool.upstreams.len()));
            let upstreams = pool
                .upstreams
                .iter()
                .map(|upstream| instance_for(upstream, &state, registry, &draining))
                .collect::<Result<Vec<_>, Error>>()?;
            let previous = live
                .iter()
                .filter(|upstream| Arc::ptr_eq(upstream.pool_state(), &state))
                .cloned()
                .collect();
            pools.push(PlannedPool {
                config: pool,
                state,
                upstreams,
                previous,
            });
        }
        // By allocation, not by id: after A -> B -> A the instance left in B has the id of an
        // active one and still holds requests.
        let next_draining = live
            .iter()
            .filter(|upstream| {
                !pools
                    .iter()
                    .flat_map(|pool| &pool.upstreams)
                    .any(|served| Arc::ptr_eq(served, upstream))
            })
            .map(Arc::downgrade)
            .collect();
        let next_draining_pools = prev
            .live_pools()
            .filter(|state| !pools.iter().any(|pool| Arc::ptr_eq(&pool.state, state)))
            .map(|state| Arc::downgrade(&state))
            .collect();
        Ok(ReloadPlan {
            config,
            pools,
            draining: next_draining,
            draining_pools: next_draining_pools,
        })
    }
}

/// The instance the next snapshot serves for `config` in the pool of `state`.
///
/// The candidates are the registry's instance of the id and every live draining one. The one
/// bound to `state` is reused, with its counters, health and requests; with none, a fresh instance
/// is allocated, because an old one would wake the old pool's queue and lock the old pool's mode.
/// Busy is read from the request counters, not from whether a `Weak` upgrades: `prev` alone keeps
/// an idle instance alive.
fn instance_for(
    config: &config::Upstream,
    state: &Arc<PoolState>,
    registry: &Registry,
    draining: &[Arc<Upstream>],
) -> Result<Arc<Upstream>, Error> {
    let id = config.identity();
    let mut candidates: Vec<Arc<Upstream>> = registry
        .upstreams
        .get(id)
        .and_then(Weak::upgrade)
        .into_iter()
        .collect();
    for old in draining.iter().filter(|old| old.config().identity() == id) {
        if !candidates.iter().any(|seen| Arc::ptr_eq(seen, old)) {
            candidates.push(Arc::clone(old));
        }
    }
    let reused = candidates
        .iter()
        .position(|candidate| Arc::ptr_eq(candidate.pool_state(), state));
    let busy = candidates.iter().enumerate().any(|(index, candidate)| {
        Some(index) != reused && (candidate.in_flight() > 0 || candidate.light_in_flight() > 0)
    });
    if busy {
        return Err(Error::UpstreamBusy {
            upstream: id.clone(),
        });
    }
    Ok(match reused {
        Some(index) => candidates.swap_remove(index),
        None => Upstream::fresh(config, state),
    })
}

/// The parts of the next snapshot, chosen by [`Snapshot::prepare_reload`], with no [`Pool`] yet.
#[derive(Debug)]
#[must_use = "a plan changes nothing until it is committed"]
pub(crate) struct ReloadPlan<'a> {
    config: &'a Config,
    /// In the order of `config.pools`.
    pools: Vec<PlannedPool<'a>>,
    draining: Box<[Weak<Upstream>]>,
    draining_pools: Box<[Weak<PoolState>]>,
}

/// One pool of a [`ReloadPlan`]: what its [`Pool`] will be built on.
#[derive(Debug)]
struct PlannedPool<'a> {
    config: &'a config::Pool,
    state: Arc<PoolState>,
    upstreams: Vec<Arc<Upstream>>,
    /// The live instances of the serving snapshot bound to `state`.
    ///
    /// These are the members the commit uncounts before it counts `upstreams`.
    previous: Vec<Arc<Upstream>>,
}

impl ReloadPlan<'_> {
    /// Builds the planned snapshot and makes its members those of each pool.
    ///
    /// Infallible, and called just before the snapshot is stored. Every [`Pool`] is built first,
    /// so each counts in its state before a request can load it; then the members change, one mode
    /// lock at a time, and `registry` is pointed at the plan's instances.
    ///
    /// Returns the snapshot to store and the mode changes to log once it is published. A pool
    /// that the plan does not have is left alone: its members stay counted while it drains.
    pub(crate) fn commit(
        self,
        registry: &mut Registry,
    ) -> (Snapshot, Vec<(Arc<PoolState>, ReloadModeChange)>) {
        let (pools, previous): (Vec<_>, Vec<_>) = self
            .pools
            .into_iter()
            .map(|planned| {
                let pool = Pool::from_parts(planned.config, planned.state, planned.upstreams);
                (pool, planned.previous)
            })
            .unzip();
        let snapshot = Snapshot::assemble(self.config, pools, self.draining, self.draining_pools);
        let mut changes = Vec::new();
        for (pool, previous) in snapshot.pools.iter().zip(&previous) {
            if let Some(change) = pool.state().reconcile_mode(previous, pool.upstreams()) {
                changes.push((Arc::clone(pool.shared_state()), change));
            }
        }
        registry.record(&snapshot.pools);
        (snapshot, changes)
    }
}

/// The live instance of each upstream id and the live state of each pool name.
///
/// A reload finds them again by name. Control plane only: never read on the request path or by
/// `Pools`.
#[derive(Debug, Default)]
pub(crate) struct Registry {
    /// The most recent instance of each id; older live ones are in `Snapshot::draining`.
    upstreams: BTreeMap<UpstreamId, Weak<Upstream>>,
    pools: BTreeMap<PoolName, Weak<PoolState>>,
}

impl Registry {
    /// Points every entry named by `pools` at its instance there.
    ///
    /// Drops the entries whose state is gone. The entries of removed upstreams and pools stay
    /// while they are alive.
    pub(super) fn record(&mut self, pools: &[Pool]) {
        for pool in pools {
            let state = pool.shared_state();
            set_entry(&mut self.pools, state.name(), Arc::downgrade(state));
            for upstream in pool.upstreams() {
                set_entry(
                    &mut self.upstreams,
                    upstream.config().identity(),
                    Arc::downgrade(upstream),
                );
            }
        }
        self.upstreams.retain(|_, entry| entry.strong_count() > 0);
        self.pools.retain(|_, entry| entry.strong_count() > 0);
    }
}

/// Sets `map[key]` to `value`, cloning the key only for a new entry.
fn set_entry<K: Ord + Clone, V>(map: &mut BTreeMap<K, V>, key: &K, value: V) {
    match map.get_mut(key) {
        Some(entry) => *entry = value,
        None => {
            map.insert(key.clone(), value);
        }
    }
}
