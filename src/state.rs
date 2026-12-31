//! State shared by every request of one proxy instance, and the reload that replaces it.
//!
//! This file holds the request state (`Shared`, `Snapshot`), the read-only view of the pools
//! ([`Pools`], [`UpstreamView`], [`UpstreamState`], [`EjectionReason`], [`CheckResult`]), and
//! [`Reloader`], the one entry point of a configuration reload, with its [`Error`]. Clones of
//! these handles share the same underlying state, and a reload never awaits.
//!
//! The global request-body byte budget ([`BodyBudget`], [`BodyReservation`]) and the cap on
//! concurrent blocking DNS lookups ([`LookupLimit`], [`LookupPermit`]) live in `budget`; dropping
//! a guard of either releases its capacity at once. The phase of the drain with the per-request
//! listener of its forced stop (`Phase`, `Stop`) lives in `phase`, and the reconciliation of a
//! reload (`Registry`, `ReloadPlan`) in `reload`.

mod budget;
mod phase;
mod reload;

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use arc_swap::ArcSwap;
use hyper::server::conn::http1;
use hyper_util::rt::TokioTimer;
use tokio::sync::{Notify, Semaphore};
use tracing::{Level, event};

use crate::config::{self, Config, Limits, ModelName, Timeouts, UpstreamId, Warning};
use crate::metrics::{Histogram, Metrics, Outcome, ReloadResult};
#[doc(inline)]
pub use crate::pool::CheckResult;
use crate::pool::{Pool, PoolState, ReloadModeChange, Upstream};
#[doc(inline)]
pub use crate::pool::{Reason as EjectionReason, State as UpstreamState};
use crate::reply::RetryAfter;
pub use budget::{BodyBudget, BodyReservation, LOOKUP_CAP, LookupLimit, LookupPermit};
use phase::PhaseCell;
pub(crate) use phase::{Phase, Stop};
pub(crate) use reload::Registry;

/// Why a reload was refused; the configuration that was serving stays, untouched.
///
/// Names the key or the upstream, never a configured value.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The file could not be read, parsed or validated.
    #[error(transparent)]
    Config(#[from] config::Error),
    /// A key that only a restart can change differs from the configuration that is serving.
    #[error("`{key}` cannot change on reload; restart the proxy to change it")]
    NotReloadable {
        /// The key that changed.
        key: FixedKey,
    },
    /// An upstream would serve a pool while another live instance of it is busy.
    ///
    /// That instance still has requests, so the engine would be counted twice until they end.
    #[error(
        "upstream {upstream} changes pool while it has requests in flight; remove it, let it \
         drain, then add it"
    )]
    UpstreamBusy {
        /// Identity (`host:port`) of the upstream.
        upstream: UpstreamId,
    },
}

/// A key that a reload cannot change; its `Display` is the dotted path of the key.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FixedKey {
    /// `listen_addr`.
    ListenAddr,
    /// `admin_addr`, also when it is added or removed.
    AdminAddr,
    /// `limits.max_connections`.
    MaxConnections,
    /// `limits.global_body_budget_bytes`.
    GlobalBodyBudgetBytes,
}

impl FixedKey {
    /// The dotted path of the key in the configuration file.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ListenAddr => "listen_addr",
            Self::AdminAddr => "admin_addr",
            Self::MaxConnections => "limits.max_connections",
            Self::GlobalBodyBudgetBytes => "limits.global_body_budget_bytes",
        }
    }
}

impl std::fmt::Display for FixedKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// State shared by every request of one proxy instance, holding no copy of `Config`.
#[derive(Debug)]
pub(crate) struct Shared {
    pub(crate) metrics: Metrics,
    pub(crate) retry_after: RetryAfter,
    /// Global request-body byte budget.
    pub(crate) body_budget: BodyBudget,
    /// Configuration snapshot read by the request path.
    ///
    /// Each request loads it once (`load_full`) and keeps it until its handler returns the
    /// response, so an open stream holds none; only [`Reloader`] stores into it, under its lock.
    pub(crate) snapshot: ArcSwap<Snapshot>,
    /// Permits for the CPU-heavy body work, one per core.
    ///
    /// Probes on the blocking pool and growth copies of more than 1 MiB each take one, so neither
    /// can pile up ahead of the cores that would run them. A request never holds two.
    pub(crate) body_permits: Arc<Semaphore>,
    /// Bound on concurrent blocking DNS lookups.
    pub(crate) lookup_limit: LookupLimit,
    /// Where the drain stands; the admin listener reads it for `/readyz` and `/metrics`.
    pub(crate) phase: Arc<PhaseCell>,
    /// Announces the forced stop to every [`Stop`] listener, once.
    stop: Arc<Notify>,
}

impl Shared {
    /// Requests ended with `outcome`, in the live pools and before any pool.
    pub(crate) fn requests(&self, outcome: Outcome) -> u64 {
        let routed: u64 = self
            .snapshot
            .load()
            .live_pools()
            .map(|state| state.requests(outcome))
            .sum();
        self.metrics.unrouted_requests(outcome) + routed
    }

    /// Starts the drain: `/readyz` turns `503`. Never moves the phase back from `Stopping`.
    pub(crate) fn begin_draining(&self) {
        self.phase.advance(Phase::Draining);
    }

    /// Starts the forced stop: every request holding a [`Stop`] ends at its next poll.
    ///
    /// The phase is written before the wake, so a woken listener reads `Stopping`, and a listener
    /// created after the wake reads it on creation.
    pub(crate) fn announce_stopping(&self) {
        self.phase.advance(Phase::Stopping);
        self.stop.notify_waiters();
    }

    /// Builds the shared state and the first routing snapshot of `config`, with no registry.
    ///
    /// For tests that never reload: a server builds its state through [`Reloader::new`], which
    /// keeps the registry the first snapshot fills.
    #[cfg(test)]
    pub(crate) fn new(config: &Config) -> Self {
        let snapshot = Snapshot::build(config, &mut Registry::default());
        Self::with_snapshot(config, snapshot, Metrics::new())
    }

    fn with_snapshot(config: &Config, snapshot: Snapshot, metrics: Metrics) -> Self {
        let body_budget = BodyBudget::new(config.limits.global_body_budget_bytes);
        // One permit if the parallelism cannot be read: probes then run one at a time.
        let cores = std::thread::available_parallelism().map_or(1, NonZeroUsize::get);
        Self {
            snapshot: ArcSwap::from_pointee(snapshot),
            metrics,
            retry_after: RetryAfter::new(),
            body_budget,
            body_permits: Arc::new(Semaphore::new(cores)),
            lookup_limit: LookupLimit::default(),
            phase: Arc::new(PhaseCell::default()),
            stop: Arc::new(Notify::new()),
        }
    }
}

/// Immutable request-path configuration snapshot.
///
/// A request that starts on a snapshot finishes on it, unaffected by concurrent reloads.
#[derive(Debug)]
pub(crate) struct Snapshot {
    pub(crate) timeouts: Timeouts,
    pub(crate) limits: Limits,
    /// Time between two health-check ticks, from the start of one to the next.
    pub(crate) health_interval: Duration,
    /// Bound on one health check, never above `health_interval`.
    pub(crate) health_timeout: Duration,
    /// The hyper settings of a connection accepted on this snapshot.
    ///
    /// `client_idle` and `max_header_bytes` are included. Built once here, not at every accept.
    pub(crate) http: http1::Builder,
    /// In the order of the configuration's pool names; `by_model` and `default_pool` index it.
    pub(crate) pools: Vec<Pool>,
    pub(crate) by_model: BTreeMap<ModelName, usize>,
    pub(crate) default_pool: Option<usize>,
    pub(crate) allowed_paths: Vec<String>,
    /// Upstreams of earlier snapshots only, listed while something still holds them.
    ///
    /// `Pools` counts their requests, and a reload finds older instances of an id here. Never an
    /// instance of `pools`, compared by allocation, not by id.
    pub(crate) draining: Box<[Weak<Upstream>]>,
    /// The pool states of earlier snapshots that `pools` no longer has, for their queues.
    pub(crate) draining_pools: Box<[Weak<PoolState>]>,
}

impl Snapshot {
    /// Builds the first snapshot of `config` and records its instances in `registry`.
    ///
    /// Nothing drains yet.
    ///
    /// # Panics
    ///
    /// Panics if `config` was not validated: a pool with no upstream, an identity that is not a
    /// valid header value, or a `max_header_bytes` below the 8 KiB that hyper accepts.
    pub(crate) fn build(config: &Config, registry: &mut Registry) -> Self {
        let pools: Vec<Pool> = config
            .pools
            .iter()
            .map(|(name, pool)| Pool::new(name, pool))
            .collect();
        registry.record(&pools);
        Self::assemble(config, pools, Box::default(), Box::default())
    }

    /// The snapshot of `config` over `pools`, built in the order of `config.pools`.
    fn assemble(
        config: &Config,
        pools: Vec<Pool>,
        draining: Box<[Weak<Upstream>]>,
        draining_pools: Box<[Weak<PoolState>]>,
    ) -> Self {
        let mut by_model = BTreeMap::new();
        let mut default_pool = None;
        for (index, (name, pool)) in config.pools.iter().enumerate() {
            // Config validation enforces that a model appears in at most one pool, so no entry
            // replaces another.
            by_model.extend(pool.models.iter().map(|model| (model.clone(), index)));
            if config.default_pool.as_ref() == Some(name) {
                default_pool = Some(index);
            }
        }
        Self {
            timeouts: config.timeouts,
            limits: config.limits,
            health_interval: config.health_interval,
            health_timeout: config.health_timeout,
            http: http_builder(config),
            pools,
            by_model,
            default_pool,
            allowed_paths: config.allowed_path_prefixes.clone(),
            draining,
            draining_pools,
        }
    }

    /// The pool at `index`, an index this snapshot handed out.
    ///
    /// # Panics
    ///
    /// Panics if `index` is not one of this snapshot's: a bug of the caller.
    pub(crate) fn pool(&self, index: usize) -> &Pool {
        self.pools
            .get(index)
            .expect("pool indexes come from the snapshot that holds the pools")
    }

    /// Every upstream instance alive on this snapshot, each once.
    ///
    /// The active ones come first, then the draining ones something still holds.
    pub(crate) fn live_upstreams(&self) -> impl Iterator<Item = Arc<Upstream>> {
        self.pools
            .iter()
            .flat_map(Pool::upstreams)
            .cloned()
            .chain(self.draining.iter().filter_map(Weak::upgrade))
    }

    /// Every pool state alive on this snapshot, each once.
    ///
    /// The active ones come first, then the draining ones something still holds.
    pub(crate) fn live_pools(&self) -> impl Iterator<Item = Arc<PoolState>> {
        self.pools
            .iter()
            .map(|pool| Arc::clone(pool.shared_state()))
            .chain(self.draining_pools.iter().filter_map(Weak::upgrade))
    }
}

/// The hyper server settings for the connections of `config`.
///
/// Every setting is explicit, because hyper applies its own 30 s header timeout when a timer is
/// installed and none is given, and panics if a timeout has no timer.
///
/// # Panics
///
/// Panics if `max_header_bytes` is below the 8 KiB minimum that hyper accepts, which validation
/// excludes.
fn http_builder(config: &Config) -> http1::Builder {
    let max_header_bytes =
        usize::try_from(config.limits.max_header_bytes.get()).unwrap_or(usize::MAX);
    let mut http = http1::Builder::new();
    // `half_close(false)` makes hyper drop the response future as soon as the client sends FIN,
    // propagating cancellation to the upstream instead of finishing a response nobody will read.
    http.half_close(false)
        .header_read_timeout(config.timeouts.client_idle)
        .max_buf_size(max_header_bytes)
        .keep_alive(true)
        .timer(TokioTimer::new());
    http
}

/// What a reload compares and reconciles against, behind the reload lock.
#[derive(Debug)]
struct ReloadState {
    registry: Registry,
    /// As configured, not as bound.
    ///
    /// A port 0 stays 0, so a file that still says 0 changes nothing.
    listen_addr: SocketAddr,
    admin_addr: Option<SocketAddr>,
}

impl ReloadState {
    /// The first key that `config` changes and a reload cannot.
    ///
    /// The addresses are compared against those configured at start, the limits against the
    /// snapshot that serves.
    fn fixed_key_changed(&self, config: &Config, serving: &Limits) -> Option<FixedKey> {
        [
            (FixedKey::ListenAddr, config.listen_addr != self.listen_addr),
            (FixedKey::AdminAddr, config.admin_addr != self.admin_addr),
            (
                FixedKey::MaxConnections,
                config.limits.max_connections != serving.max_connections,
            ),
            (
                FixedKey::GlobalBodyBudgetBytes,
                config.limits.global_body_budget_bytes != serving.global_body_budget_bytes,
            ),
        ]
        .into_iter()
        .find_map(|(key, changed)| changed.then_some(key))
    }
}

/// Applies a configuration to a serving proxy: the one entry point of a reload.
///
/// Clones share the proxy's state and one reload lock, so two reloads never interleave and only
/// the lock holder stores a snapshot. A reload never awaits, and a refused one changes nothing.
#[derive(Clone, Debug)]
pub struct Reloader {
    shared: Arc<Shared>,
    state: Arc<Mutex<ReloadState>>,
}

impl Reloader {
    /// The shared state of a new proxy on `config`, its first snapshot recorded in the registry.
    ///
    /// The proxy counts in `metrics`.
    ///
    /// # Panics
    ///
    /// As [`Snapshot::build`], for a `config` that was not validated.
    pub(crate) fn new(config: &Config, metrics: Metrics) -> Self {
        let mut registry = Registry::default();
        let snapshot = Snapshot::build(config, &mut registry);
        Self {
            shared: Arc::new(Shared::with_snapshot(config, snapshot, metrics)),
            state: Arc::new(Mutex::new(ReloadState {
                registry,
                listen_addr: config.listen_addr,
                admin_addr: config.admin_addr,
            })),
        }
    }

    pub(crate) fn shared(&self) -> &Arc<Shared> {
        &self.shared
    }

    /// Applies `loaded`, the result of loading the configuration file, to the serving proxy.
    ///
    /// Counts the result in the metrics and logs it, with the load warnings and the mode changes
    /// of the pools, once the new snapshot is published. Never awaits; blocks only while another
    /// reload of the same proxy runs.
    ///
    /// # Errors
    ///
    /// [`Error::Config`] when the file did not load, [`Error::NotReloadable`] when it changes a
    /// key that only a restart can change, [`Error::UpstreamBusy`] when it moves an upstream that
    /// still has requests. The serving configuration then stays as it was.
    ///
    /// # Panics
    ///
    /// Panics if an earlier reload panicked under the lock, which is a bug: the registry may then
    /// disagree with the snapshot.
    pub fn apply(&self, loaded: Result<Config, config::Error>) -> Result<(), Error> {
        let published = match loaded {
            Ok(config) => self.publish(&config).map(|changes| (config, changes)),
            Err(error) => Err(Error::Config(error)),
        };
        // Everything below runs after the store and outside the lock: a line never describes a
        // snapshot that is not published, and the next reload does not wait while lines are formatted.
        let metrics = &self.shared.metrics;
        match published {
            Ok((config, changes)) => {
                metrics.record_reload(ReloadResult::Success);
                log_load_warnings(&config.warnings);
                for (pool, change) in changes {
                    pool.log_reload_mode(change);
                }
                let upstreams: usize = config.pools.values().map(|p| p.upstreams.len()).sum();
                event!(
                    name: "config.reload.completed",
                    Level::INFO,
                    event.name = "config.reload.completed",
                    pool.count = config.pools.len(),
                    upstream.count = upstreams,
                    "configuration reloaded: {{pool.count}} pools, {{upstream.count}} upstreams"
                );
                Ok(())
            }
            Err(error) => {
                metrics.record_reload(ReloadResult::Rejected);
                // Safe to log whole: every variant names a key or an upstream, never a value.
                event!(
                    name: "config.reload.rejected",
                    Level::WARN,
                    event.name = "config.reload.rejected",
                    error.message = %error,
                    "configuration reload rejected, the previous configuration keeps serving: \
                     {{error.message}}"
                );
                Err(error)
            }
        }
    }

    /// Builds and stores the next snapshot under the reload lock.
    ///
    /// Compares the fixed keys first, then prepares and commits the plan. Returns the mode changes
    /// to log.
    fn publish(&self, config: &Config) -> Result<Vec<(Arc<PoolState>, ReloadModeChange)>, Error> {
        let mut state = self
            .state
            .lock()
            .expect("the reload lock is poisoned: an earlier reload panicked on a bug");
        // Loaded under the lock: a snapshot loaded before it could be replaced by another
        // reload before this one stores, and `store` is enough only with a single writer.
        let prev = self.shared.snapshot.load_full();
        if let Some(key) = state.fixed_key_changed(config, &prev.limits) {
            return Err(Error::NotReloadable { key });
        }
        let plan = Snapshot::prepare_reload(config, &prev, &state.registry)?;
        let (next, changes) = plan.commit(&mut state.registry);
        self.shared.snapshot.store(Arc::new(next));
        drop(state);
        Ok(changes)
    }
}

/// Logs the warnings of a configuration load, at start or at a reload.
pub(crate) fn log_load_warnings(warnings: &[Warning]) {
    for warning in warnings {
        event!(
            name: "config.load.warning",
            Level::WARN,
            event.name = "config.load.warning",
            warning.message = %warning,
            "configuration warning: {{warning.message}}"
        );
    }
}

/// Read-only view of every pool's admission and health state, and of what requests recorded.
///
/// Reads the current snapshot at every call, lock-free and without the registry, so a view taken
/// before a reload keeps describing the pools that serve requests. The totals also count what a
/// reload took out of the configuration for as long as something holds it, so the counts of a
/// removed pool leave them with its last holder; the lookups by name read the active
/// configuration only. Every figure is a sum of independent relaxed loads: exact when the proxy
/// is quiet, a hint while requests come and go.
#[derive(Clone, Debug)]
pub struct Pools {
    shared: Arc<Shared>,
}

impl Pools {
    pub(crate) fn new(shared: Arc<Shared>) -> Self {
        Self { shared }
    }

    /// Slots held now, over every live upstream, draining ones included.
    #[must_use]
    pub fn in_flight(&self) -> u64 {
        self.shared
            .snapshot
            .load()
            .live_upstreams()
            .map(|upstream| u64::from(upstream.in_flight()))
            .sum()
    }

    /// Light requests running now, over every live upstream, draining ones included.
    #[must_use]
    pub fn light(&self) -> u64 {
        self.shared
            .snapshot
            .load()
            .live_upstreams()
            .map(|upstream| u64::from(upstream.light_in_flight()))
            .sum()
    }

    /// Requests waiting in a pool queue now, over every live pool, removed ones included.
    #[must_use]
    pub fn queued(&self) -> u64 {
        self.shared
            .snapshot
            .load()
            .live_pools()
            .map(|state| u64::from(state.queued()))
            .sum()
    }

    /// Requests ended with `outcome`, over every live pool and those that never had one.
    #[must_use]
    pub fn requests(&self, outcome: Outcome) -> u64 {
        self.shared.requests(outcome)
    }

    /// Response body bytes relayed by every live pool, removed ones included.
    #[must_use]
    pub fn response_bytes(&self) -> u64 {
        self.shared
            .snapshot
            .load()
            .live_pools()
            .map(|state| state.response_bytes())
            .sum()
    }

    /// Whether the active pool named `pool` has no Healthy upstream.
    ///
    /// `None` for a pool the configuration does not have.
    #[must_use]
    pub fn fail_static(&self, pool: &str) -> Option<bool> {
        self.shared
            .snapshot
            .load()
            .pools
            .iter()
            .find(|candidate| candidate.state().name().as_str() == pool)
            .map(|found| found.state().fail_static())
    }

    /// The active upstream whose identity (`host:port`) is `id`; `None` if no pool has it.
    ///
    /// An identity belongs to one active pool at most, which loading enforces; a draining
    /// instance of the same id is not looked up. A view keeps reading its own upstream after a
    /// reload.
    #[must_use]
    pub fn upstream(&self, id: &str) -> Option<UpstreamView> {
        self.shared
            .snapshot
            .load()
            .pools
            .iter()
            .flat_map(Pool::upstreams)
            .find(|upstream| upstream.config().identity().as_str() == id)
            .map(|upstream| UpstreamView {
                upstream: Arc::clone(upstream),
            })
    }
}

/// Read-only view of one upstream's health and counters.
#[derive(Clone, Debug)]
pub struct UpstreamView {
    upstream: Arc<Upstream>,
}

impl UpstreamView {
    /// The health state now.
    #[must_use]
    pub fn state(&self) -> UpstreamState {
        self.upstream.state()
    }

    /// Whether selection currently takes this upstream last.
    ///
    /// Set when all open streams on it have been silent for 3 s, or a health check failed.
    #[must_use]
    pub fn suspect(&self) -> bool {
        self.upstream.suspect()
    }

    /// Slots held now.
    #[must_use]
    pub fn in_flight(&self) -> u32 {
        self.upstream.in_flight()
    }

    /// Time-to-first-token histogram of the SSE responses it served, in seconds.
    #[must_use]
    pub fn ttft(&self) -> &Histogram {
        self.upstream.ttft()
    }

    /// Light requests running now.
    #[must_use]
    pub fn light(&self) -> u32 {
        self.upstream.light_in_flight()
    }

    /// Failed connect attempts of every kind since start.
    #[must_use]
    pub fn connect_errors(&self) -> u64 {
        self.upstream.connect_errors()
    }

    /// Ejections for `reason` since start.
    #[must_use]
    pub fn ejections(&self, reason: EjectionReason) -> u64 {
        self.upstream.ejections(reason)
    }

    /// Active health checks that ended with `result` since start.
    ///
    /// A check cancelled by shutdown records no result.
    #[must_use]
    pub fn health_checks(&self, result: CheckResult) -> u64 {
        self.upstream.health_checks(result)
    }
}

#[cfg(test)]
mod tests;
