//! Upstream pools: admission, bounded queueing, selection, light-request caps, and health tracking.
//!
//! Each upstream's health is a single 64-bit word updated only by compare-and-swap of the pure
//! function [`step`]; counters, wake-ups and logs are derived from the committed pair of words,
//! never from inside the compare-and-swap. Each pool counts its Healthy members under a mutex
//! taken only by transitions that cross Healthy and by reloads that change pool membership, never
//! by selection, admission or release.
//!
//! The health word and transition table live in `health`, active-check decisions and recording in
//! `check`, upstream selection in `select`, RAII capacity guards in `guards`, and test-only
//! synchronization hooks in `hooks`.

mod check;
mod guards;
mod health;
#[cfg(test)]
mod hooks;
mod select;

use std::pin::pin;
use std::ptr;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use http::{HeaderValue, StatusCode};
use tokio::sync::Notify;
use tokio::time::Instant;
use tracing::{Level, event};

use crate::config::{self, PoolName};
use crate::metrics::{
    DURATION_BUCKETS, Histogram, Outcome, QUEUE_BUCKETS, RequestMode, StatusClass, TTFT_BUCKETS,
};
pub use check::CheckResult;
pub(crate) use check::{CheckOutcome, CheckSpec, InconclusiveTransition, Ticket};
use guards::QueueGuard;
pub(crate) use guards::{ActiveStream, Claim, LightGuard, Slot};
use health::{Clock, Event, PickedAt, Round, SILENCE_MS, Status, cooldown_ms, since, step};
pub use health::{Reason, State};
#[cfg(test)]
use hooks::Hooks;

/// Maximum concurrent light requests permitted on one upstream.
pub(crate) const LIGHT_CAP: u32 = 32;

/// Why a request could not be given an upstream.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub(crate) enum Error {
    /// No slot was free and the queue was full, or a retry found every other upstream full.
    #[error("pool queue full")]
    QueueFull,
    /// No slot came free within `queue_timeout`.
    #[error("timed out waiting in the pool queue")]
    QueueTimeout,
    /// Every upstream a light request may use already runs [`LIGHT_CAP`] light requests.
    #[error("light request cap reached")]
    LightCap,
    /// A retry has no eligible upstream besides the one that failed.
    #[error("no other eligible upstream")]
    NoOtherUpstream,
}

/// Upstream failure reported by a request.
///
/// Both variants count equally toward `no_progress`, but only a streak completed by
/// [`Failure::Broken`] terminates other requests waiting on the ejected upstream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Failure {
    /// A `5xx` head other than `501`: the engine answers, so it is not hung.
    ServerError,
    /// An expired deadline, a close or a protocol error.
    Broken,
}

/// A configured upstream with its runtime counters and health word.
#[derive(Debug)]
pub(crate) struct Upstream {
    config: config::Upstream,
    /// The `Host` header of the requests sent here, built once instead of for each of them.
    host: HeaderValue,
    pool: Arc<PoolState>,
    /// Origin for health-word timestamps; tracks paused Tokio time in tests.
    base: Instant,
    health: AtomicU64,
    /// Last progress timestamp: `0` for *never*, else milliseconds since `base` plus one.
    last_progress: AtomicU64,
    /// Last live-request progress, encoded like `last_progress`.
    ///
    /// Canary passes never update it, so health-check ticks skip an upstream only on live traffic.
    last_traffic_progress: AtomicU64,
    /// Whether the last active check was inconclusive, kept here so edge-triggered logging
    /// survives reloads without occupying bits in `health`.
    check_inconclusive: AtomicBool,
    /// SSE responses past their first data chunk and not yet ended.
    active_streams: AtomicU32,
    /// Whether the pool counts this upstream in `mode.healthy`.
    ///
    /// False once a reload takes it out of the pool. Read and written only under `pool.mode`,
    /// which orders it, so `Relaxed`.
    counted: AtomicBool,
    /// Incremented only on ejections that terminate waiting requests.
    ejection_epoch: AtomicU64,
    /// Wakes requests waiting on this upstream whenever `ejection_epoch` advances.
    ejected: Notify,
    in_flight: AtomicU32,
    light: AtomicU32,
    connect_errors: AtomicU64,
    ejections: [AtomicU64; Reason::ALL.len()],
    health_checks: [AtomicU64; CheckResult::ALL.len()],
    /// Time to the first data chunk of the SSE responses served here.
    ///
    /// Per upstream, because an engine that is slow but still progresses is not ejected, and a
    /// figure for the whole pool would hide it.
    ttft: Histogram,
    /// Response heads of client requests, indexed by [`StatusClass::index`].
    responses: [AtomicU64; StatusClass::ALL.len()],
}

/// Shared state of a pool: its queue, its mode and the series of its requests.
#[derive(Debug)]
pub(crate) struct PoolState {
    name: PoolName,
    queue: Notify,
    queued: AtomicU32,
    /// How many [`Pool`]s built on this state still exist.
    ///
    /// More than one only while a snapshot from before a reload is still held. Each snapshot has a
    /// `Pool` of its own, with its upstreams and its cap, while the queue is shared. With one
    /// `Pool` any waiter can use a freed slot as well as any other, so a release wakes one; with
    /// more, the first in the queue may be unable to, so a release wakes them all. Unrelated to
    /// `Snapshot::live_pools`, which iterates over pool states.
    live_pools: AtomicUsize,
    rotation: AtomicUsize,
    queue_wait: Histogram,
    /// Requests ended, indexed by [`Outcome::index`].
    requests: [AtomicU64; Outcome::ALL.len()],
    /// Request durations, indexed by [`RequestMode::index`].
    request_duration: [Histogram; RequestMode::ALL.len()],
    response_bytes: AtomicU64,
    /// Taken only by the transitions that cross Healthy and by [`PoolState::reconcile_mode`].
    mode: Mutex<Mode>,
    /// A copy of `mode.healthy == 0`, written under `mode`.
    fail_static: AtomicBool,
    #[cfg(test)]
    hooks: Hooks,
}

/// The pool's count of Healthy members and the sequence number of its mode changes.
///
/// `seq` is odd exactly when `healthy` is zero: each logged change of mode advances it once.
#[derive(Debug)]
struct Mode {
    healthy: usize,
    seq: u64,
}

/// A change of a pool's mode made by a reload, not yet logged.
///
/// Its sequence number is computed under the lock; the line is logged only after the new snapshot
/// is published.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReloadModeChange {
    /// The pool's members include no Healthy upstream any more.
    Entered { seq: u64 },
    /// The pool's members include a Healthy upstream again.
    Left { seq: u64 },
}

/// A change of the pool's mode, with the sequence number computed under the lock.
#[derive(Debug, Clone, Copy)]
enum ModeChange {
    /// The last Healthy upstream was ejected for `reason`.
    Entered { seq: u64, reason: Reason },
    /// An upstream is Healthy again.
    Left { seq: u64 },
}

/// A committed transition that moves the pool's count of Healthy upstreams.
#[derive(Debug, Clone, Copy)]
enum Crossing {
    Into,
    /// Out of Healthy, ejected for the reason.
    OutOf(Reason),
}

/// Committed change of an upstream's health state, used for counters and logs.
#[derive(Debug, Clone, Copy)]
enum Transition {
    Ejected(Reason),
    Probation,
    /// Healthy again, out of Ejected or Probation.
    Restored,
}

impl Transition {
    /// The change from `before` to `after` that `event` committed, `None` when the state is the
    /// same.
    fn between(before: State, after: State, event: Event) -> Option<Self> {
        if before == after {
            return None;
        }
        Some(match after {
            State::Ejected => Transition::Ejected(ejection_reason(before, event)),
            State::Probation => Transition::Probation,
            State::Healthy => Transition::Restored,
        })
    }
}

/// Determines why `event` ejected an upstream that was in `before`.
///
/// The prior state alone is insufficient: a trial failure from an earlier round landing on a
/// Healthy upstream ejects with the trigger it completes. Only `ConnectFailed`, `Failed` and
/// `CheckFailed` eject (see [`step`]); a failed check is `check` from either state, and from
/// Probation any other ejection is a failed trial.
fn ejection_reason(before: State, event: Event) -> Reason {
    match (before, event) {
        (_, Event::CheckFailed { .. }) => Reason::Check,
        (State::Healthy, Event::ConnectFailed(_)) => Reason::Connect,
        (State::Healthy, _) => Reason::NoProgress,
        (State::Ejected | State::Probation, _) => Reason::Trial,
    }
}

/// A pool of upstreams.
#[derive(Debug)]
pub(crate) struct Pool {
    upstreams: Vec<Arc<Upstream>>,
    state: Arc<PoolState>,
    /// Pool active-check mode; determines whether promotion unlocks the trial immediately.
    health: config::Health,
    max_in_flight: u32,
    max_queue_depth: u32,
    queue_timeout: Duration,
}

impl Upstream {
    /// A new, counted instance of `config` bound to `pool`.
    ///
    /// It is Healthy, never ejected and idle, and counted as [`PoolState::fresh`] counts it.
    ///
    /// # Panics
    ///
    /// Panics if the identity is not a valid header value, which validation at load time excludes.
    pub(crate) fn fresh(config: &config::Upstream, pool: &Arc<PoolState>) -> Arc<Self> {
        let host = HeaderValue::from_str(config.identity().as_str())
            .expect("a validated upstream identity is visible ASCII, valid in a header value");
        Arc::new(Self {
            config: config.clone(),
            host,
            pool: Arc::clone(pool),
            base: Instant::now(),
            // Encodes `State::Healthy` with `level == 0` (never ejected) and all counters/flags 0.
            health: AtomicU64::new(0),
            last_progress: AtomicU64::new(0),
            last_traffic_progress: AtomicU64::new(0),
            check_inconclusive: AtomicBool::new(false),
            active_streams: AtomicU32::new(0),
            counted: AtomicBool::new(true),
            ejection_epoch: AtomicU64::new(0),
            ejected: Notify::new(),
            in_flight: AtomicU32::new(0),
            light: AtomicU32::new(0),
            connect_errors: AtomicU64::new(0),
            ejections: std::array::from_fn(|_| AtomicU64::new(0)),
            health_checks: std::array::from_fn(|_| AtomicU64::new(0)),
            ttft: Histogram::new(&TTFT_BUCKETS),
            responses: std::array::from_fn(|_| AtomicU64::new(0)),
        })
    }

    /// The pool state this instance is permanently bound to.
    ///
    /// A reload that moves its id to another pool allocates a new instance instead.
    pub(crate) fn pool_state(&self) -> &Arc<PoolState> {
        &self.pool
    }

    pub(crate) fn config(&self) -> &config::Upstream {
        &self.config
    }

    pub(crate) fn host(&self) -> &HeaderValue {
        &self.host
    }

    pub(crate) fn light_in_flight(&self) -> u32 {
        self.light.load(Ordering::Relaxed)
    }

    pub(crate) fn in_flight(&self) -> u32 {
        self.in_flight.load(Ordering::Relaxed)
    }

    pub(crate) fn state(&self) -> State {
        self.status().state()
    }

    pub(crate) fn connect_errors(&self) -> u64 {
        self.connect_errors.load(Ordering::Relaxed)
    }

    pub(crate) fn ejections(&self, reason: Reason) -> u64 {
        self.ejections[reason.index()].load(Ordering::Relaxed)
    }

    pub(crate) fn health_checks(&self, result: CheckResult) -> u64 {
        self.health_checks[result.index()].load(Ordering::Relaxed)
    }

    pub(crate) fn pool_name(&self) -> &PoolName {
        &self.pool.name
    }

    pub(crate) fn ttft(&self) -> &Histogram {
        &self.ttft
    }

    pub(crate) fn responses(&self, class: StatusClass) -> u64 {
        self.responses[class.index()].load(Ordering::Relaxed)
    }

    /// Counts the response head of a client request.
    pub(crate) fn record_response(&self, status: StatusCode) {
        self.responses[StatusClass::from_status(status).index()].fetch_add(1, Ordering::Relaxed);
    }

    #[cfg(test)]
    pub(crate) fn active_streams(&self) -> u32 {
        self.active_streams.load(Ordering::Relaxed)
    }

    /// Returns whether this upstream is suspect: a check failed, or open streams have been silent
    /// for at least 3 s.
    ///
    /// Reads the clock only while a stream is open.
    pub(crate) fn suspect(&self) -> bool {
        self.suspect_at(self.status(), &mut None)
    }

    /// Evaluates [`Upstream::suspect`] against `status`, lazily reading the clock into `now` so a
    /// full pool scan reads it at most once.
    fn suspect_at(&self, status: Status, now: &mut Option<Instant>) -> bool {
        if status.decode().check > 0 {
            return true;
        }
        // Acquire, before `last_progress`: pairs with the Release in `Slot::stream`, so a stream
        // counted here sees the progress that opened it.
        if self.active_streams.load(Ordering::Acquire) == 0 {
            return false;
        }
        let now_ms = since(self.base, *now.get_or_insert_with(Instant::now));
        self.last_progress_ms()
            .is_none_or(|last_ms| now_ms.saturating_sub(last_ms) >= SILENCE_MS)
    }

    /// The health word now: a hint, which any transition revalidates by compare-and-swap.
    fn status(&self) -> Status {
        Status(self.health.load(Ordering::Relaxed))
    }

    /// Time of the last progress in milliseconds from the base instant, `None` for *never*.
    fn last_progress_ms(&self) -> Option<u64> {
        // Relaxed: inside the compare-and-swap on `health`, whose Acquire load orders it after
        // any progress that wrote `health`; in `suspect_at`, ordered by the Acquire load of
        // `active_streams`; in `since_last_progress`, a gauge read on its own.
        self.last_progress.load(Ordering::Relaxed).checked_sub(1)
    }

    /// Time from the last progress, of traffic or of a canary, to `now`; `None` for *never*.
    pub(crate) fn since_last_progress(&self, now: Instant) -> Option<Duration> {
        let last_ms = self.last_progress_ms()?;
        Some(Duration::from_millis(
            since(self.base, now).saturating_sub(last_ms),
        ))
    }

    /// Records an upstream request failure, deciding the trial if `trial` is `Some`.
    ///
    /// Only a [`Failure::Broken`] completing a `no_progress` ejection terminates other requests
    /// waiting on the upstream.
    fn record_failure(&self, trial: Option<Round>, failure: Failure) {
        let terminate = failure == Failure::Broken;
        // Refused or unchanged is all the same to the reporter: the word decides.
        let _ = self.update_inner(Event::Failed(trial), &mut self.clock(), terminate);
    }

    /// Records live-request progress for a `Slot` acquired at `picked_at`.
    ///
    /// Updates both progress timestamps before applying `Progress` to the health word.
    fn record_progress(&self, picked_at: PickedAt, clock: &mut Clock) {
        // Relaxed: read only by health-check ticks to decide skipping, never for word transitions.
        self.last_traffic_progress
            .fetch_max(stored_time(clock), Ordering::Relaxed);
        self.record_any_progress(picked_at, clock);
    }

    /// Progress of a request or a canary pass: `last_progress`, then `Progress` on the word.
    fn record_any_progress(&self, picked_at: PickedAt, clock: &mut Clock) {
        // Relaxed: the compare-and-swap of `Progress` comes after it and, when it writes the
        // word, publishes it to every later `no_progress` reading of the word.
        self.last_progress
            .fetch_max(stored_time(clock), Ordering::Relaxed);
        self.apply(Event::Progress(picked_at), clock);
    }

    /// A clock on this upstream's base, not read yet.
    fn clock(&self) -> Clock {
        Clock {
            base: self.base,
            now: None,
        }
    }

    /// A clock on this upstream's base that reads `now`, so one scan reads the time once.
    fn clock_at(&self, now: Instant) -> Clock {
        Clock {
            base: self.base,
            now: Some(since(self.base, now)),
        }
    }

    /// Promotes an Ejected upstream as a pick would at `at_ms` from its base instant, freeing
    /// the trial if `unlock`, through the real compare-and-swap, so tests need not wait out a
    /// cooldown on a real clock.
    #[cfg(test)]
    pub(crate) fn promote_for_test(&self, at_ms: u64, unlock: bool) {
        self.apply(Event::Promote { unlock }, &mut Clock::fixed(at_ms));
    }

    /// Applies `event` and its effects; returns the committed word, `None` if nothing changed.
    fn apply(&self, event: Event, clock: &mut Clock) -> Option<Status> {
        self.update(event, clock).ok()
    }

    /// Applies `event` and its effects: `Ok` with the committed word, or `Err` with the fresh
    /// word that refused it.
    ///
    /// A transition into or out of Healthy is refused lock-free and repeated under the pool's
    /// lock, where the count of Healthy upstreams moves only if the committed one crosses.
    fn update(&self, event: Event, clock: &mut Clock) -> Result<Status, Status> {
        self.update_inner(event, clock, false)
    }

    /// Applies `event`, letting a committed `no_progress` ejection terminate waiting requests when
    /// `terminate` is true.
    fn update_inner(
        &self,
        event: Event,
        clock: &mut Clock,
        terminate: bool,
    ) -> Result<Status, Status> {
        // Rewritten at every evaluation of the closure: the last one is the one that counts,
        // and `None` means both "no change" and "a crossing, refused here".
        let mut wants_lock = false;
        let mut next = Status(0);
        // SeqCst on success, for the release of a trial, which always commits here: it must come
        // before the release of its slot in the one order that `Slot::drop` relies on. Every other
        // event needs only the AcqRel in it: a `Progress` that writes the word publishes the
        // `last_progress` it stored before to the `no_progress` reading below.
        let lock_free = self
            .health
            .try_update(Ordering::SeqCst, Ordering::Acquire, |bits| {
                let old = Status(bits);
                let new = step(old, event, clock, self.silence_input(event));
                wants_lock = new.is_some_and(|new| new.is_healthy() != old.is_healthy());
                next = new.filter(|_| !wants_lock)?;
                Some(next.0)
            });
        match lock_free {
            Ok(old) => {
                // Crossing nothing, so no ejection out of Healthy: nobody to terminate.
                self.settle(Status(old), next, event, None, false);
                Ok(next)
            }
            Err(fresh) if !wants_lock => Err(Status(fresh)),
            Err(_) => self.update_locked(event, clock, terminate),
        }
    }

    fn update_locked(
        &self,
        event: Event,
        clock: &mut Clock,
        terminate: bool,
    ) -> Result<Status, Status> {
        #[cfg(test)]
        self.pool.hooks.run_before_lock();
        let mut mode = self
            .pool
            .mode
            .lock()
            .expect("the pool's mode lock is poisoned: a crossing panicked on a counting bug");
        let mut next = Status(0);
        // AcqRel/Acquire, although under the mutex, because the lock-free path updates this word
        // outside it: a `Progress` that writes the word publishes its `last_progress` to every
        // later `no_progress` reading. No SeqCst: a trial is never released here.
        let committed = self
            .health
            .try_update(Ordering::AcqRel, Ordering::Acquire, |bits| {
                next = step(Status(bits), event, clock, self.silence_input(event))?;
                Some(next.0)
            });
        let old = Status(committed.map_err(Status)?);
        let (change, wake_ejected) = if old.is_healthy() == next.is_healthy() {
            // A concurrent change (a success resetting `connect`) made it no crossing.
            (None, false)
        } else {
            #[cfg(test)]
            self.pool.hooks.run_under_lock();
            let crossing = if next.is_healthy() {
                Crossing::Into
            } else {
                Crossing::OutOf(ejection_reason(old.state(), event))
            };
            // Read here, under the lock, never at the lock-free decision: a reload may have taken
            // the upstream out of the pool, or put it back, while this crossing waited.
            let change = if self.counted.load(Ordering::Relaxed) {
                mode.cross(crossing, &self.pool.fail_static)
            } else {
                None
            };
            // The count after this ejection, member or not: a Healthy upstream must remain for
            // the client's retry to land somewhere better.
            let wake_ejected = terminate
                && matches!(crossing, Crossing::OutOf(Reason::NoProgress))
                && mode.healthy > 0;
            if wake_ejected {
                // Under the lock, before a recovery can restore Healthy; Release after the
                // compare-and-swap, so a pick that loads this epoch also sees the Ejected word.
                self.ejection_epoch.fetch_add(1, Ordering::Release);
            }
            (change, wake_ejected)
        };
        drop(mode);
        self.settle(old, next, event, change, wake_ejected);
        Ok(next)
    }

    /// Reads `last_progress` only for `Failed` (the sole event that uses it), re-evaluated on each
    /// compare-and-swap retry.
    fn silence_input(&self, event: Event) -> Option<u64> {
        if matches!(event, Event::Failed(_)) {
            self.last_progress_ms()
        } else {
            None
        }
    }

    /// Applies post-commit side effects after releasing the pool lock: counters, wake-ups, logs.
    ///
    /// `wake_ejected` is true only when this transition advanced `ejection_epoch`; requests
    /// waiting on the upstream are woken before the pool queue.
    fn settle(
        &self,
        old: Status,
        new: Status,
        event: Event,
        change: Option<ModeChange>,
        wake_ejected: bool,
    ) {
        let Some(transition) = Transition::between(old.state(), new.state(), event) else {
            // A check unlocked the trial without changing state; wake queued waiters so one can
            // claim it immediately instead of waiting for the next slot release.
            if !old.is_unlocked() && new.is_unlocked() {
                self.pool.queue.notify_waiters();
            }
            return;
        };
        if let Transition::Ejected(reason) = transition {
            self.ejections[reason.index()].fetch_add(1, Ordering::Relaxed);
        }
        if wake_ejected {
            self.ejected.notify_waiters();
        }
        self.pool.queue.notify_waiters();
        self.log_transition(transition, new);
        if let Some(change) = change {
            self.pool.log_mode(change, self);
        }
    }

    fn log_transition(&self, transition: Transition, new: Status) {
        let pool = self.pool.name.as_str();
        let upstream = self.config.identity().as_str();
        match transition {
            Transition::Ejected(reason) => event!(
                name: "upstream.ejected",
                Level::WARN,
                event.name = "upstream.ejected",
                pool.name = pool,
                upstream.id = upstream,
                upstream.ejection.reason = reason.label(),
                upstream.ejection.cooldown_ms = cooldown_ms(new.decode().level),
                "upstream {{upstream.id}} of pool {{pool.name}} ejected ({{upstream.ejection.reason}})"
            ),
            Transition::Probation => event!(
                name: "upstream.probation.started",
                Level::INFO,
                event.name = "upstream.probation.started",
                pool.name = pool,
                upstream.id = upstream,
                "upstream {{upstream.id}} of pool {{pool.name}} in probation"
            ),
            Transition::Restored => event!(
                name: "upstream.restored",
                Level::INFO,
                event.name = "upstream.restored",
                pool.name = pool,
                upstream.id = upstream,
                "upstream {{upstream.id}} of pool {{pool.name}} is Healthy again"
            ),
        }
    }
}

/// Encodes `clock`'s timestamp for `last_progress` and `last_traffic_progress`.
///
/// Stores milliseconds plus one so zero uniquely means *never*; `now` is clamped to `AT_MAX`, so
/// it never wraps.
fn stored_time(clock: &mut Clock) -> u64 {
    clock.now().saturating_add(1)
}

impl Mode {
    /// Counts one upstream into or out of Healthy; `Some` when the pool's mode changes.
    ///
    /// # Panics
    ///
    /// Panics if the count would overflow or go below zero: a crossing was counted twice or
    /// not at all, which is a bug.
    fn cross(&mut self, crossing: Crossing, fail_static: &AtomicBool) -> Option<ModeChange> {
        match crossing {
            Crossing::Into => {
                self.healthy = self.healthy.checked_add(1).expect(
                    "the count of Healthy upstreams overflowed: a crossing was counted twice",
                );
                if self.healthy != 1 {
                    return None;
                }
            }
            Crossing::OutOf(_) => {
                self.healthy = self
                    .healthy
                    .checked_sub(1)
                    .expect("an upstream left Healthy without having been counted as Healthy");
                if self.healthy != 0 {
                    return None;
                }
            }
        }
        // 2^64 crossings are out of reach, so wrapping needs no check.
        self.seq = self.seq.wrapping_add(1);
        let seq = self.seq;
        // Relaxed: the gauge is one location, read alone; the lock orders it with the count.
        fail_static.store(matches!(crossing, Crossing::OutOf(_)), Ordering::Relaxed);
        Some(match crossing {
            Crossing::Into => ModeChange::Left { seq },
            Crossing::OutOf(reason) => ModeChange::Entered { seq, reason },
        })
    }
}

impl PoolState {
    pub(crate) fn queued(&self) -> u32 {
        self.queued.load(Ordering::Relaxed)
    }

    pub(crate) fn fail_static(&self) -> bool {
        self.fail_static.load(Ordering::Relaxed)
    }

    pub(crate) fn name(&self) -> &PoolName {
        &self.name
    }

    pub(crate) fn queue_wait(&self) -> &Histogram {
        &self.queue_wait
    }

    pub(crate) fn requests(&self, outcome: Outcome) -> u64 {
        self.requests[outcome.index()].load(Ordering::Relaxed)
    }

    pub(crate) fn request_duration(&self, mode: RequestMode) -> &Histogram {
        &self.request_duration[mode.index()]
    }

    pub(crate) fn response_bytes(&self) -> u64 {
        self.response_bytes.load(Ordering::Relaxed)
    }

    /// Counts one ended request of this pool.
    pub(crate) fn record_request(
        &self,
        outcome: Outcome,
        mode: RequestMode,
        seconds: f64,
        bytes: u64,
    ) {
        self.response_bytes.fetch_add(bytes, Ordering::Relaxed);
        self.requests[outcome.index()].fetch_add(1, Ordering::Relaxed);
        self.request_duration(mode).observe(seconds);
    }

    #[cfg(test)]
    pub(crate) fn live_pool_count(&self) -> usize {
        self.live_pools.load(Ordering::SeqCst)
    }

    /// A new pool state counting `upstreams` Healthy members, out of fail-static.
    ///
    /// Its sequence starts at 0. This is the state [`Upstream::fresh`] instances start in.
    ///
    /// # Panics
    ///
    /// Panics if `upstreams` is 0, which validation at load time excludes: an even `seq` with an
    /// empty count would break the parity every mode line relies on.
    pub(crate) fn fresh(name: &PoolName, upstreams: usize) -> Arc<Self> {
        assert!(upstreams > 0, "a validated pool has at least one upstream");
        Arc::new(Self {
            name: name.clone(),
            queue: Notify::new(),
            queued: AtomicU32::new(0),
            live_pools: AtomicUsize::new(0),
            rotation: AtomicUsize::new(0),
            queue_wait: Histogram::new(&QUEUE_BUCKETS),
            requests: std::array::from_fn(|_| AtomicU64::new(0)),
            request_duration: std::array::from_fn(|_| Histogram::new(&DURATION_BUCKETS)),
            response_bytes: AtomicU64::new(0),
            mode: Mutex::new(Mode {
                healthy: upstreams,
                seq: 0,
            }),
            fail_static: AtomicBool::new(false),
            #[cfg(test)]
            hooks: Hooks::default(),
        })
    }

    /// Makes `next` the members of the pool in place of `previous`.
    ///
    /// In one hold of the mode lock it uncounts every previous member, counts every next one,
    /// recomputes the count from their health words and copies it to the fail-static gauge.
    ///
    /// Returns the change of mode to log, once the new snapshot is published, when the parity of
    /// `seq` disagreed with the new count; `seq` then advances by one.
    ///
    /// # Panics
    ///
    /// Panics if an upstream of either list is bound to another pool state: its flag is guarded
    /// by that pool's lock, not this one, so the caller has a bug.
    pub(crate) fn reconcile_mode(
        &self,
        previous: &[Arc<Upstream>],
        next: &[Arc<Upstream>],
    ) -> Option<ReloadModeChange> {
        assert!(
            previous
                .iter()
                .chain(next)
                .all(|upstream| ptr::eq(Arc::as_ptr(&upstream.pool), self)),
            "reconcile_mode of pool {} was given an upstream of another pool state",
            self.name.as_str()
        );
        let mut mode = self
            .mode
            .lock()
            .expect("the pool's mode lock is poisoned: a crossing panicked on a counting bug");
        // Every `false` before any `true`: an upstream in both lists must end counted.
        for upstream in previous {
            upstream.counted.store(false, Ordering::Relaxed);
        }
        for upstream in next {
            upstream.counted.store(true, Ordering::Relaxed);
        }
        // Relaxed: a crossing of Healthy commits its word under this lock, so no word read here
        // can change `is_healthy()` before the lock is released.
        mode.healthy = next
            .iter()
            .filter(|upstream| upstream.status().is_healthy())
            .count();
        let empty = mode.healthy == 0;
        // Relaxed: as in `Mode::cross`, the lock orders the gauge with the count.
        self.fail_static.store(empty, Ordering::Relaxed);
        if (mode.seq % 2 == 1) == empty {
            return None;
        }
        // Wrapping: no panic path while the lock is held.
        mode.seq = mode.seq.wrapping_add(1);
        let seq = mode.seq;
        Some(if empty {
            ReloadModeChange::Entered { seq }
        } else {
            ReloadModeChange::Left { seq }
        })
    }

    /// Logs a change of mode made by a reload.
    ///
    /// No upstream caused it, so the line names none.
    pub(crate) fn log_reload_mode(&self, change: ReloadModeChange) {
        let pool = self.name.as_str();
        match change {
            ReloadModeChange::Entered { seq } => event!(
                name: "pool.fail_static.entered",
                Level::WARN,
                event.name = "pool.fail_static.entered",
                pool.name = pool,
                pool.fail_static.reason = "reload",
                pool.fail_static.seq = seq,
                "pool {{pool.name}} has no Healthy upstream and serves on every upstream"
            ),
            ReloadModeChange::Left { seq } => event!(
                name: "pool.fail_static.left",
                Level::INFO,
                event.name = "pool.fail_static.left",
                pool.name = pool,
                pool.fail_static.reason = "reload",
                pool.fail_static.seq = seq,
                "pool {{pool.name}} has a Healthy upstream again"
            ),
        }
    }

    fn log_mode(&self, change: ModeChange, upstream: &Upstream) {
        let pool = self.name.as_str();
        let id = upstream.config.identity().as_str();
        match change {
            ModeChange::Entered { seq, reason } => event!(
                name: "pool.fail_static.entered",
                Level::WARN,
                event.name = "pool.fail_static.entered",
                pool.name = pool,
                upstream.id = id,
                pool.fail_static.reason = reason.label(),
                pool.fail_static.seq = seq,
                "pool {{pool.name}} has no Healthy upstream and serves on every upstream"
            ),
            ModeChange::Left { seq } => event!(
                name: "pool.fail_static.left",
                Level::INFO,
                event.name = "pool.fail_static.left",
                pool.name = pool,
                upstream.id = id,
                pool.fail_static.reason = "progress",
                pool.fail_static.seq = seq,
                "pool {{pool.name}} has a Healthy upstream again"
            ),
        }
    }
}

impl Pool {
    /// Builds the pool from its validated configuration, every upstream Healthy.
    ///
    /// # Panics
    ///
    /// Panics if the pool has no upstream or an identity that is not a valid header value;
    /// validation at load time excludes both.
    pub(crate) fn new(name: &PoolName, config: &config::Pool) -> Self {
        let state = PoolState::fresh(name, config.upstreams.len());
        let upstreams = config
            .upstreams
            .iter()
            .map(|upstream| Upstream::fresh(upstream, &state))
            .collect();
        Self::from_parts(config, state, upstreams)
    }

    /// A pool on existing parts, with the settings of `config`.
    ///
    /// It is the view of one snapshot over a state and upstreams that a reload may share with the
    /// snapshot before it. Until it is dropped it counts in `live_pools` of `state`, so a reload
    /// that may still be refused must not build one.
    ///
    /// # Panics
    ///
    /// Panics if `upstreams` is empty, which validation at load time excludes, or if an upstream
    /// is bound to another pool state, which is a bug of the caller.
    pub(crate) fn from_parts(
        config: &config::Pool,
        state: Arc<PoolState>,
        upstreams: Vec<Arc<Upstream>>,
    ) -> Self {
        assert!(
            !upstreams.is_empty(),
            "a validated pool has at least one upstream"
        );
        assert!(
            upstreams
                .iter()
                .all(|upstream| Arc::ptr_eq(&upstream.pool, &state)),
            "pool {} was built on an upstream of another pool state",
            state.name.as_str()
        );
        // After the checks: only a pool that exists lowers the count again, in its drop. SeqCst:
        // see `Slot::drop`, which may miss this increment.
        state.live_pools.fetch_add(1, Ordering::SeqCst);
        Self {
            upstreams,
            state,
            health: config.health.clone(),
            max_in_flight: config.max_in_flight,
            max_queue_depth: config.max_queue_depth,
            queue_timeout: config.queue_timeout,
        }
    }

    pub(crate) fn upstreams(&self) -> &[Arc<Upstream>] {
        &self.upstreams
    }

    pub(crate) fn max_in_flight(&self) -> u32 {
        self.max_in_flight
    }

    pub(crate) fn max_queue_depth(&self) -> u32 {
        self.max_queue_depth
    }

    pub(crate) fn state(&self) -> &PoolState {
        &self.state
    }

    /// Returns the shared `Arc<PoolState>` that reloads retain and compare by pointer.
    pub(crate) fn shared_state(&self) -> &Arc<PoolState> {
        &self.state
    }

    /// Admits a routed request, taking a free slot or waiting in the bounded queue.
    ///
    /// Returns with the slot the time spent in the queue, zero on the fast path: the value the
    /// pool's queue-wait histogram observes.
    ///
    /// Cancellation-safe: dropping the future releases its queue position, and any wake-up
    /// delivered solely to it passes on to the next waiter.
    ///
    /// # Errors
    ///
    /// [`Error::QueueFull`] when the queue has no room, or [`Error::QueueTimeout`] when no slot
    /// frees within `queue_timeout`.
    pub(crate) async fn admit(&self) -> Result<(Slot, Duration), Error> {
        if let Ok(slot) = self.try_pick() {
            // Fast path skips the queue timer and records a zero wait; `scan` reads the clock at
            // most once, only if needed for promotion or suspicion.
            self.state.queue_wait.observe(0.0);
            return Ok((slot, Duration::ZERO));
        }
        let _position = QueueGuard::reserve(&self.state.queued, self.max_queue_depth)
            .ok_or(Error::QueueFull)?;
        let queued_at = Instant::now();
        let slot = tokio::time::timeout(self.queue_timeout, self.wait())
            .await
            .map_err(|_elapsed| Error::QueueTimeout)?;
        let waited = queued_at.elapsed();
        self.state.queue_wait.observe(waited.as_secs_f64());
        Ok((slot, waited))
    }

    /// [`Pool::admit`] for a test that wants the slot alone.
    #[cfg(test)]
    pub(crate) async fn admit_slot(&self) -> Result<Slot, Error> {
        self.admit().await.map(|(slot, _waited)| slot)
    }

    /// Waits on the queue until a pick succeeds.
    async fn wait(&self) -> Slot {
        let mut notified = pin!(self.state.queue.notified());
        loop {
            // Enabled before the pick, so a release between the pick and the await is not lost.
            notified.as_mut().enable();
            if let Ok(slot) = self.try_pick() {
                return slot;
            }
            #[cfg(test)]
            self.state.hooks.run_after_failed_pick();
            notified.as_mut().await;
            notified.set(self.state.queue.notified());
        }
    }

    /// Returns whether promotion unlocks the trial immediately (only when active checks are off).
    fn unlocks_on_promotion(&self) -> bool {
        matches!(self.health, config::Health::Off)
    }
}

impl Drop for Pool {
    fn drop(&mut self) {
        // Release: the waiters of this pool borrowed it, so all of them have left the queue. A
        // `Slot::drop` that reads the lower count sees them gone, and its single wake-up cannot
        // go to one of them.
        self.state.live_pools.fetch_sub(1, Ordering::Release);
    }
}

#[cfg(test)]
mod tests;
