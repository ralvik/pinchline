//! Counters, gauges, histograms, the guards that record request outcomes and the access log.
//!
//! The guards record in `Drop`, never at the end of a happy path: a client that disconnects
//! drops the response future, and only `Drop` runs. A [`RequestTimer`] records the outcome it was
//! marked with; unmarked, it records `slow_reader` if its connection was evicted (marked via
//! [`StallMark`]) and `client_aborted` otherwise. The same drop then writes the one access-log
//! line of the request. An [`InFlightGuard`] always gives its count back.
//!
//! Each series is updated once, on the object that owns it: a request counts on its pool, its
//! upstream holding what differs from engine to engine, and [`Metrics`] holds only what belongs
//! to the process, requests that never had a pool included. The text exposition of all of them
//! lives in `render`.

mod render;

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use http::{Method, StatusCode};
use tokio::time::Instant;
use tracing::{Level, event};

use crate::io::StallMark;
use crate::pool::{PoolState, Upstream};
pub(crate) use render::render;

/// Queue-wait histogram bounds in seconds.
pub const QUEUE_BUCKETS: [f64; 9] = [0.001, 0.005, 0.01, 0.05, 0.1, 0.25, 0.5, 1.0, 2.0];

/// Time-to-first-token histogram bounds in seconds.
pub const TTFT_BUCKETS: [f64; 11] = [0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 20.0, 30.0, 60.0];

/// Request-duration histogram bounds in seconds.
pub const DURATION_BUCKETS: [f64; 11] = [
    0.1, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0, 120.0, 300.0, 600.0,
];

/// Monotonic counter; clones share the same value.
#[derive(Clone, Debug, Default)]
pub struct Counter(Arc<AtomicU64>);

impl Counter {
    /// Creates a counter at zero.
    #[must_use]
    pub fn new() -> Self {
        Self(Arc::new(AtomicU64::new(0)))
    }

    /// Adds one.
    pub fn inc(&self) {
        // A counter orders nothing else, so a relaxed add is enough.
        self.0.fetch_add(1, Ordering::Relaxed);
    }

    /// Current value.
    #[must_use]
    pub fn get(&self) -> u64 {
        self.0.load(Ordering::Relaxed)
    }
}

/// Gauge that can go up and down; clones share the same value.
#[derive(Clone, Debug, Default)]
pub struct Gauge(Arc<AtomicU64>);

impl Gauge {
    /// Creates a gauge at zero.
    #[must_use]
    pub fn new() -> Self {
        Self(Arc::new(AtomicU64::new(0)))
    }

    /// Adds one.
    pub(crate) fn inc(&self) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }

    /// Subtracts one; the caller must never go below zero.
    ///
    /// A decrement without a matching increment is a bug of the caller. It is not clamped:
    /// the value wraps and shows up as an absurd gauge instead of hiding the bug.
    pub(crate) fn dec(&self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }

    /// Current value.
    #[must_use]
    pub fn get(&self) -> u64 {
        self.0.load(Ordering::Relaxed)
    }
}

/// Fixed-bucket histogram with lock-free atomic counters.
///
/// Updates to buckets and the running sum are independent relaxed atomics rather than a locked
/// snapshot, so concurrent calls to [`count`](Self::count), [`sum`](Self::sum), and
/// [`bucket_counts`](Self::bucket_counts) may briefly disagree while observations are in flight.
#[derive(Debug)]
pub struct Histogram {
    bounds: &'static [f64],
    /// One slot per bound plus a last one for `+Inf`; not cumulative.
    buckets: Box<[AtomicU64]>,
    /// Bit pattern of the `f64` sum, updated by compare-and-swap so no lock is needed.
    sum_bits: AtomicU64,
}

impl Histogram {
    /// Creates an empty histogram with the given upper bounds.
    ///
    /// `bounds` must be finite and sorted in ascending order; unsorted bounds cause
    /// `partition_point` in [`observe`](Self::observe) to assign observations to wrong buckets.
    #[must_use]
    pub fn new(bounds: &'static [f64]) -> Self {
        Self {
            bounds,
            buckets: (0..=bounds.len()).map(|_| AtomicU64::new(0)).collect(),
            sum_bits: AtomicU64::new(0.0_f64.to_bits()),
        }
    }

    /// Records one observation; a value equal to a bound falls in that bucket.
    ///
    /// Non-finite observations are ignored, because one would make the sum useless forever.
    /// Negative ones are ignored too: Prometheus reads `_sum` as a counter that never decreases.
    pub fn observe(&self, v: f64) {
        if !v.is_finite() || v < 0.0 {
            return;
        }
        // First bound that is >= v; `bounds.len()` is the `+Inf` slot. Bounds are inclusive
        // (Prometheus `le`).
        let slot = self.bounds.partition_point(|bound| *bound < v);
        // `slot` is at most `bounds.len()` and `buckets` has length `bounds.len() + 1`, so `get`
        // always hits `Some` while avoiding a bounds-check panic path on the hot path.
        if let Some(bucket) = self.buckets.get(slot) {
            bucket.fetch_add(1, Ordering::Relaxed);
        }
        // Adding zero (either sign) never changes the sum, so the admission fast path, which
        // observes 0, costs only the bucket add.
        if v == 0.0 {
            return;
        }
        self.sum_bits
            .update(Ordering::Relaxed, Ordering::Relaxed, |bits| {
                (f64::from_bits(bits) + v).to_bits()
            });
    }

    /// Upper bounds of the buckets, `+Inf` excluded.
    pub(crate) fn bounds(&self) -> &'static [f64] {
        self.bounds
    }

    /// Number of observations.
    ///
    /// Summed across buckets with relaxed loads, so it is not atomic with respect to concurrent
    /// observations or separate calls to [`sum`](Self::sum) and
    /// [`bucket_counts`](Self::bucket_counts).
    #[must_use]
    pub fn count(&self) -> u64 {
        self.buckets
            .iter()
            .map(|bucket| bucket.load(Ordering::Relaxed))
            .sum()
    }

    /// Sum of all observations.
    ///
    /// Updated after the bucket increment in [`observe`](Self::observe), so a concurrent scrape
    /// may briefly see an older sum than [`count`](Self::count) or
    /// [`bucket_counts`](Self::bucket_counts).
    #[must_use]
    pub fn sum(&self) -> f64 {
        f64::from_bits(self.sum_bits.load(Ordering::Relaxed))
    }

    /// Non-cumulative counts, one per bound plus one for `+Inf`.
    ///
    /// Each bucket is read with an independent relaxed load; a concurrent scrape is not a
    /// point-in-time snapshot across buckets.
    #[must_use]
    pub fn bucket_counts(&self) -> Vec<u64> {
        self.buckets
            .iter()
            .map(|bucket| bucket.load(Ordering::Relaxed))
            .collect()
    }
}

/// How a proxied request ended; the label is the `outcome` metric value.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Outcome {
    /// The upstream response was relayed in full.
    Completed,
    /// The client disconnected or the request was abandoned.
    ClientAborted,
    /// The client read too slowly and was cut off.
    SlowReader,
    /// The proxy refused the request with a 4xx.
    Rejected,
    /// The pool queue was full.
    ShedQueueFull,
    /// The queue wait expired.
    ShedQueueTimeout,
    /// The request-body memory budget was exhausted.
    ShedBodyBudget,
    /// The light-request cap was reached.
    ShedLightCap,
    /// Connecting to the upstream failed.
    UpstreamConnectFailed,
    /// The upstream was ejected while the request waited.
    UpstreamEjected,
    /// The upstream failed before or during the response.
    UpstreamError,
    /// No first token arrived before the TTFT deadline.
    TtftTimeout,
    /// The stream was idle past its deadline.
    IdleTimeout,
    /// The request exceeded its total deadline.
    TotalTimeout,
    /// The request was cut at the end of the drain window.
    Shutdown,
}

impl Outcome {
    /// Every outcome exactly once, in canonical exposition order.
    pub const ALL: [Outcome; 15] = [
        Outcome::Completed,
        Outcome::ClientAborted,
        Outcome::SlowReader,
        Outcome::Rejected,
        Outcome::ShedQueueFull,
        Outcome::ShedQueueTimeout,
        Outcome::ShedBodyBudget,
        Outcome::ShedLightCap,
        Outcome::UpstreamConnectFailed,
        Outcome::UpstreamEjected,
        Outcome::UpstreamError,
        Outcome::TtftTimeout,
        Outcome::IdleTimeout,
        Outcome::TotalTimeout,
        Outcome::Shutdown,
    ];

    /// Position in [`Outcome::ALL`], the slot of its counter.
    pub(crate) fn index(self) -> usize {
        match self {
            Outcome::Completed => 0,
            Outcome::ClientAborted => 1,
            Outcome::SlowReader => 2,
            Outcome::Rejected => 3,
            Outcome::ShedQueueFull => 4,
            Outcome::ShedQueueTimeout => 5,
            Outcome::ShedBodyBudget => 6,
            Outcome::ShedLightCap => 7,
            Outcome::UpstreamConnectFailed => 8,
            Outcome::UpstreamEjected => 9,
            Outcome::UpstreamError => 10,
            Outcome::TtftTimeout => 11,
            Outcome::IdleTimeout => 12,
            Outcome::TotalTimeout => 13,
            Outcome::Shutdown => 14,
        }
    }

    /// The snake-case `outcome` label value.
    #[must_use]
    pub fn label(self) -> &'static str {
        match self {
            Outcome::Completed => "completed",
            Outcome::ClientAborted => "client_aborted",
            Outcome::SlowReader => "slow_reader",
            Outcome::Rejected => "rejected",
            Outcome::ShedQueueFull => "shed_queue_full",
            Outcome::ShedQueueTimeout => "shed_queue_timeout",
            Outcome::ShedBodyBudget => "shed_body_budget",
            Outcome::ShedLightCap => "shed_light_cap",
            Outcome::UpstreamConnectFailed => "upstream_connect_failed",
            Outcome::UpstreamEjected => "upstream_ejected",
            Outcome::UpstreamError => "upstream_error",
            Outcome::TtftTimeout => "ttft_timeout",
            Outcome::IdleTimeout => "idle_timeout",
            Outcome::TotalTimeout => "total_timeout",
            Outcome::Shutdown => "shutdown",
        }
    }
}

/// How a response was delivered, the `mode` label of the request duration.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RequestMode {
    /// An SSE response that reached its first data chunk.
    Stream,
    /// Everything else, an SSE response that ended before that chunk included.
    Unary,
}

impl RequestMode {
    /// Every mode exactly once, in exposition order.
    pub(crate) const ALL: [RequestMode; 2] = [RequestMode::Stream, RequestMode::Unary];

    /// Position in [`RequestMode::ALL`].
    pub(crate) fn index(self) -> usize {
        match self {
            RequestMode::Stream => 0,
            RequestMode::Unary => 1,
        }
    }

    /// The `mode` label value.
    pub(crate) fn label(self) -> &'static str {
        match self {
            RequestMode::Stream => "stream",
            RequestMode::Unary => "unary",
        }
    }
}

/// Class of an upstream response status, the `class` label of the upstream responses.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum StatusClass {
    /// `200` to `299`.
    Success,
    /// `400` to `499`.
    ClientError,
    /// `500` to `599`.
    ServerError,
    /// Any other status, informational and redirect ones included.
    Other,
}

impl StatusClass {
    /// Every class exactly once, in exposition order.
    pub(crate) const ALL: [StatusClass; 4] = [
        StatusClass::Success,
        StatusClass::ClientError,
        StatusClass::ServerError,
        StatusClass::Other,
    ];

    /// The class of `status`.
    pub(crate) fn from_status(status: StatusCode) -> Self {
        if status.is_success() {
            StatusClass::Success
        } else if status.is_client_error() {
            StatusClass::ClientError
        } else if status.is_server_error() {
            StatusClass::ServerError
        } else {
            StatusClass::Other
        }
    }

    /// Position in [`StatusClass::ALL`].
    pub(crate) fn index(self) -> usize {
        match self {
            StatusClass::Success => 0,
            StatusClass::ClientError => 1,
            StatusClass::ServerError => 2,
            StatusClass::Other => 3,
        }
    }

    /// The `class` label value.
    pub(crate) fn label(self) -> &'static str {
        match self {
            StatusClass::Success => "2xx",
            StatusClass::ClientError => "4xx",
            StatusClass::ServerError => "5xx",
            StatusClass::Other => "other",
        }
    }
}

/// Kind of accept error, the `kind` label of `pinchline_accept_errors_total`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum AcceptKind {
    /// Resource exhaustion such as `EMFILE`; the loop backs off.
    Resource,
    /// A per-connection failure of the peer; not worth a backoff.
    Other,
}

impl AcceptKind {
    /// Every kind exactly once, in declaration order.
    pub const ALL: [AcceptKind; 2] = [AcceptKind::Resource, AcceptKind::Other];

    fn index(self) -> usize {
        match self {
            AcceptKind::Resource => 0,
            AcceptKind::Other => 1,
        }
    }

    /// The snake-case `kind` label value.
    #[must_use]
    pub fn label(self) -> &'static str {
        match self {
            AcceptKind::Resource => "resource",
            AcceptKind::Other => "other",
        }
    }
}

/// Result of one configuration reload, the `result` label of `pinchline_config_reloads_total`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ReloadResult {
    /// The new snapshot was published.
    Success,
    /// The file did not load, or it changed a key that cannot change, and nothing was applied.
    Rejected,
}

impl ReloadResult {
    /// Every result exactly once, in declaration order.
    pub const ALL: [ReloadResult; 2] = [ReloadResult::Success, ReloadResult::Rejected];

    fn index(self) -> usize {
        match self {
            ReloadResult::Success => 0,
            ReloadResult::Rejected => 1,
        }
    }

    /// The snake-case `result` label value.
    #[must_use]
    pub fn label(self) -> &'static str {
        match self {
            ReloadResult::Success => "success",
            ReloadResult::Rejected => "rejected",
        }
    }
}

/// The series that belong to no pool; clones share the same counters.
///
/// Everything else a request records lives in its pool and its upstream.
#[derive(Clone, Debug)]
pub struct Metrics {
    inner: Arc<Inner>,
}

#[derive(Debug)]
struct Inner {
    connections_active: Gauge,
    connections_accepted: Counter,
    /// Requests that ended before they had a pool, indexed by [`Outcome::index`].
    unrouted_requests: [Counter; Outcome::ALL.len()],
    /// Their durations, all of them unary: a stream has an upstream.
    unrouted_duration: Histogram,
    /// Indexed by [`AcceptKind::index`].
    accept_errors: [Counter; AcceptKind::ALL.len()],
    /// Indexed by [`ReloadResult::index`].
    config_reloads: [Counter; ReloadResult::ALL.len()],
    /// Unix time in seconds of the last successful reload, 0 before the first one.
    last_reload_success: AtomicU64,
    log_lines_dropped: Counter,
    /// Requests timed so far, which numbers each of them in the access log.
    requests_started: AtomicU64,
    /// Test-only hook, kept behind the `Arc`.
    ///
    /// `Metrics`, and so the record of a timer, thus has the same size in test builds.
    #[cfg(test)]
    record_hook: RecordHook,
}

/// Test-only callback run by the next dropping [`RequestTimer`] before it records.
///
/// Lets tests inspect which resource guards are still held at the moment the timer drops,
/// verifying release order.
#[cfg(test)]
#[derive(Default)]
struct RecordHook(std::sync::Mutex<Option<Box<dyn FnOnce() + Send>>>);

#[cfg(test)]
impl std::fmt::Debug for RecordHook {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("RecordHook")
    }
}

impl Metrics {
    /// Creates all counters at zero.
    #[must_use]
    pub fn new() -> Self {
        Self {
            inner: Arc::new(Inner {
                connections_active: Gauge::new(),
                connections_accepted: Counter::new(),
                unrouted_requests: std::array::from_fn(|_| Counter::new()),
                unrouted_duration: Histogram::new(&DURATION_BUCKETS),
                accept_errors: std::array::from_fn(|_| Counter::new()),
                config_reloads: std::array::from_fn(|_| Counter::new()),
                last_reload_success: AtomicU64::new(0),
                log_lines_dropped: Counter::new(),
                requests_started: AtomicU64::new(0),
                #[cfg(test)]
                record_hook: RecordHook::default(),
            }),
        }
    }

    /// Runs `hook` inside the next [`RequestTimer`] drop on these metrics, before it records.
    ///
    /// The hook must not capture these `Metrics`: it would keep them alive until it runs.
    #[cfg(test)]
    pub(crate) fn on_record(&self, hook: impl FnOnce() + Send + 'static) {
        *self.hook_slot() = Some(Box::new(hook));
    }

    #[cfg(test)]
    fn run_hook(&self) {
        // Taken before it runs, so the lock is free if the hook drops another timer.
        let hook = self.hook_slot().take();
        if let Some(hook) = hook {
            hook();
        }
    }

    #[cfg(test)]
    fn hook_slot(&self) -> std::sync::MutexGuard<'_, Option<Box<dyn FnOnce() + Send>>> {
        // Poison is ignored: a test that panicked in a hook has already failed.
        self.inner
            .record_hook
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Connections currently open.
    #[must_use]
    pub fn connections_active(&self) -> u64 {
        self.active_gauge().get()
    }

    /// Connections accepted since start.
    #[must_use]
    pub fn connections_accepted(&self) -> u64 {
        self.accepted_counter().get()
    }

    /// Requests that ended with `outcome` before they had a pool.
    ///
    /// [`Pools::requests`](crate::state::Pools::requests) adds those of the pools.
    #[must_use]
    pub fn unrouted_requests(&self, outcome: Outcome) -> u64 {
        self.inner.unrouted_requests[outcome.index()].get()
    }

    /// Duration histogram of the requests that ended before they had a pool, in seconds.
    #[must_use]
    pub fn unrouted_duration(&self) -> &Histogram {
        &self.inner.unrouted_duration
    }

    /// The id of the next request, from 1.
    fn next_request_id(&self) -> u64 {
        // Relaxed: ids only have to differ, and they order no other memory.
        self.inner.requests_started.fetch_add(1, Ordering::Relaxed) + 1
    }

    /// Records one request that ended before it had a pool.
    fn record_unrouted(&self, outcome: Outcome, seconds: f64) {
        self.inner.unrouted_requests[outcome.index()].inc();
        self.inner.unrouted_duration.observe(seconds);
    }

    /// Accept errors of `kind`.
    #[must_use]
    pub fn accept_errors(&self, kind: AcceptKind) -> u64 {
        self.error_counter(kind).get()
    }

    /// Configuration reloads that ended with `result`.
    #[must_use]
    pub fn config_reloads(&self, result: ReloadResult) -> u64 {
        self.inner.config_reloads[result.index()].get()
    }

    /// Unix time in seconds of the last successful reload; 0 until the first one.
    #[must_use]
    pub fn config_last_reload_success_seconds(&self) -> u64 {
        self.inner.last_reload_success.load(Ordering::Relaxed)
    }

    /// Counts one reload with `result` and, on success, records the time it was applied.
    pub(crate) fn record_reload(&self, result: ReloadResult) {
        self.inner.config_reloads[result.index()].inc();
        if result == ReloadResult::Success {
            // A wall clock before 1970 is a host misconfiguration; 0 reads as "never" then, and
            // no reload is refused because of it.
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |since| since.as_secs());
            // Relaxed: a gauge read on its own, ordered with nothing else.
            self.inner.last_reload_success.store(now, Ordering::Relaxed);
        }
    }

    /// Log lines dropped because too many were waiting to be written.
    ///
    /// A clone of it is what [`Log::to_stdout`](crate::log::Log::to_stdout) counts in.
    #[must_use]
    pub fn log_lines_dropped(&self) -> &Counter {
        &self.inner.log_lines_dropped
    }

    pub(crate) fn active_gauge(&self) -> &Gauge {
        &self.inner.connections_active
    }

    pub(crate) fn accepted_counter(&self) -> &Counter {
        &self.inner.connections_accepted
    }

    pub(crate) fn error_counter(&self, kind: AcceptKind) -> &Counter {
        &self.inner.accept_errors[kind.index()]
    }
}

impl Default for Metrics {
    fn default() -> Self {
        Self::new()
    }
}

/// Holds one unit of an in-flight gauge for its lifetime.
#[derive(Debug)]
#[must_use = "dropping it takes the unit off the gauge"]
pub struct InFlightGuard {
    gauge: Gauge,
}

impl InFlightGuard {
    /// Increments `gauge` now; the matching decrement happens on drop.
    pub fn new(gauge: &Gauge) -> Self {
        gauge.inc();
        Self {
            gauge: gauge.clone(),
        }
    }
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        self.gauge.dec();
    }
}

/// Times one request and, on drop, records its outcome and writes its access-log line.
///
/// A marked outcome always wins, even `ClientAborted` and even after an eviction. Unmarked, the
/// drop records `SlowReader` if the connection's [`StallMark`] is set and `ClientAborted`
/// otherwise. It records on the pool the request was routed to, on none before that.
#[derive(Debug)]
#[must_use = "dropping it records the request outcome"]
// Boxed: the timer is held across every await of a request, and each byte of it inline grows the
// handler's future several times over.
pub struct RequestTimer(Box<Record>);

/// What a [`RequestTimer`] has gathered.
///
/// Its drop writes it to the series of its route and to the access log.
#[derive(Debug)]
struct Record {
    id: u64,
    /// As the access log names it, never the client's own text.
    method: &'static str,
    started: Instant,
    outcome: Option<Outcome>,
    /// Status of the response head chosen for the client, if one was.
    status: Option<StatusCode>,
    /// Time waited for a slot, absent if the request was not admitted.
    queue_wait: Option<Duration>,
    /// Time to the first SSE data chunk; a request with one is a stream.
    ttft: Option<Duration>,
    response_bytes: u64,
    route: Route,
    metrics: Metrics,
    stall_mark: StallMark,
}

/// How far a request got, and so where it is counted.
///
/// One value, so that a record cannot name a pool and an upstream of another.
#[derive(Debug)]
enum Route {
    /// No pool was chosen.
    Unrouted,
    /// A pool was chosen and no upstream claimed: shed, or abandoned in the queue.
    Pool(Arc<PoolState>),
    /// The upstream holding the request's claim, which names its pool.
    Upstream(Arc<Upstream>),
}

impl RequestTimer {
    /// Starts timing a request now; `stall_mark` is the eviction flag of its connection.
    ///
    /// The request takes the next id of `metrics`.
    pub fn start(metrics: &Metrics, stall_mark: &StallMark) -> Self {
        Self(Box::new(Record {
            id: metrics.next_request_id(),
            method: OTHER_METHOD,
            started: Instant::now(),
            outcome: None,
            status: None,
            queue_wait: None,
            ttft: None,
            response_bytes: 0,
            route: Route::Unrouted,
            metrics: metrics.clone(),
            stall_mark: stall_mark.clone(),
        }))
    }

    /// Sets the method the access log names; `_OTHER` until then.
    pub(crate) fn set_method(&mut self, method: &Method) {
        self.0.method = known_method(method);
    }

    /// Sets how long the request waited for its slot, which also says that it was admitted.
    pub(crate) fn set_queue_wait(&mut self, wait: Duration) {
        self.0.queue_wait = Some(wait);
    }

    /// Sets the status of the response head chosen for the client.
    pub(crate) fn set_status(&mut self, status: StatusCode) {
        self.0.status = Some(status);
    }

    /// Sets the pool the request counts on, before it is admitted to it.
    pub(crate) fn set_pool(&mut self, pool: &Arc<PoolState>) {
        self.0.route = Route::Pool(Arc::clone(pool));
    }

    /// Sets the upstream that holds the request's claim, and with it its pool.
    pub(crate) fn set_upstream(&mut self, upstream: &Arc<Upstream>) {
        self.0.route = Route::Upstream(Arc::clone(upstream));
    }

    /// Sets the outcome that the drop will record.
    pub fn mark(&mut self, outcome: Outcome) {
        self.0.outcome = Some(outcome);
    }

    /// Records the time to the first SSE data chunk on the request's upstream.
    ///
    /// The request then counts as a stream. Without an upstream there is none to record on, and
    /// nothing changes.
    pub(crate) fn observe_ttft(&mut self, elapsed: Duration) {
        if let Route::Upstream(upstream) = &self.0.route {
            upstream.ttft().observe(elapsed.as_secs_f64());
            self.0.ttft = Some(elapsed);
        }
    }

    /// Accumulates `bytes` into the response byte count flushed once on drop.
    ///
    /// Only the bytes of a routed request are exported.
    pub(crate) fn add_bytes(&mut self, bytes: u64) {
        self.0.response_bytes = self.0.response_bytes.saturating_add(bytes);
    }
}

impl Record {
    fn mode(&self) -> RequestMode {
        match self.ttft {
            Some(_) => RequestMode::Stream,
            None => RequestMode::Unary,
        }
    }

    /// Writes the request to the series of its route.
    fn count(&self, outcome: Outcome, duration: Duration) {
        let seconds = duration.as_secs_f64();
        let pool = match &self.route {
            // No bytes to write: only a relayed response counts any, and it has an upstream.
            Route::Unrouted => return self.metrics.record_unrouted(outcome, seconds),
            Route::Pool(pool) => pool,
            Route::Upstream(upstream) => upstream.pool_state(),
        };
        pool.record_request(outcome, self.mode(), seconds, self.response_bytes);
    }

    /// Writes the access-log line of the request.
    ///
    /// The field names, and when each field is absent, are a contract with whoever reads the
    /// logs. A `None` records nothing, so its key is not in the line at all.
    fn log(&self, outcome: Outcome, duration: Duration) {
        let (pool, upstream) = match &self.route {
            Route::Unrouted => (render::NO_POOL, None),
            Route::Pool(pool) => (pool.name().as_str(), None),
            Route::Upstream(upstream) => (
                upstream.pool_state().name().as_str(),
                Some(upstream.config().identity().as_str()),
            ),
        };
        event!(
            name: "http.request.completed",
            Level::INFO,
            event.name = "http.request.completed",
            request.id = self.id,
            pool.name = pool,
            upstream.id = upstream,
            http.request.method = self.method,
            http.response.status_code = self.status.map(|status| status.as_u16()),
            request.outcome = outcome.label(),
            request.mode = self.mode().label(),
            request.queue_wait_ms = self.queue_wait.map(whole_millis),
            request.ttft_ms = self.ttft.map(whole_millis),
            request.duration_ms = whole_millis(duration),
            http.response.body.size = self.response_bytes,
            "{{http.request.method}} request to pool {{pool.name}} ended: {{request.outcome}}"
        );
    }
}

impl Drop for Record {
    fn drop(&mut self) {
        #[cfg(test)]
        self.metrics.run_hook();
        let outcome = match self.outcome {
            Some(outcome) => outcome,
            None if self.stall_mark.is_set() => Outcome::SlowReader,
            None => Outcome::ClientAborted,
        };
        // One reading of the clock, so the histogram and the log line agree.
        let duration = self.started.elapsed();
        self.count(outcome, duration);
        self.log(outcome, duration);
    }
}

/// What the access log names a method that is not a known one.
const OTHER_METHOD: &str = "_OTHER";

/// The method as the access log names it: a known one as sent, any other as [`OTHER_METHOD`].
///
/// A custom method is client-supplied text, so it must not reach a log. The known methods are
/// those of RFC 9110 §9.3, `PATCH` (RFC 5789) and `QUERY` (RFC 10008); they are case-sensitive.
fn known_method(method: &Method) -> &'static str {
    match method.as_str() {
        "GET" => "GET",
        "HEAD" => "HEAD",
        "POST" => "POST",
        "PUT" => "PUT",
        "DELETE" => "DELETE",
        "CONNECT" => "CONNECT",
        "OPTIONS" => "OPTIONS",
        "TRACE" => "TRACE",
        "PATCH" => "PATCH",
        "QUERY" => "QUERY",
        _ => OTHER_METHOD,
    }
}

/// Whole milliseconds, rounded down.
///
/// Not `Duration::as_millis` as it is: the JSON formatter writes a `u128` as a string.
fn whole_millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests;
