//! RAII capacity guards held by requests on a pool: slots, light units, and queue positions.
//!
//! Kept separate from selection so every release path and its drop ordering live in one place:
//! the pool constructs guards, and only their `Drop` implementations return capacity.

use std::num::NonZeroU64;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

use tokio::time::Instant;

use super::health::{Event, PickedAt, Round};
use super::{Failure, Upstream};
use crate::upstream::ConnectError;

/// Minimum interval between two progress reports from the same `Slot`.
const REPORT_INTERVAL_MS: u64 = 250;

/// One admitted request on an upstream, with the trial token if it took one.
///
/// Dropping it releases the token it still holds, then the slot, then wakes the queue, in that
/// order, so a woken waiter finds both free. It wakes one waiter, or all of them while the pools
/// of several snapshots share the queue.
#[derive(Debug)]
#[must_use = "dropping it frees the slot on the upstream"]
pub(crate) struct Slot {
    pub(super) upstream: Arc<Upstream>,
    pub(super) trial: Option<Round>,
    /// Last ejection observed in the health word when this slot was acquired.
    pub(super) picked_at: PickedAt,
    /// `ejection_epoch` loaded at acquisition; [`Claim::ejected`] resolves once it advances.
    epoch: u64,
    /// Timestamp of the last progress report (as `last_progress` encodes it); `None` before the
    /// first report, which is never throttled.
    last_report: Option<NonZeroU64>,
    /// Whether this slot has already reported its single allowed failure.
    failure_reported: bool,
}

/// One running light request on an upstream; the count drops when this does.
#[derive(Debug)]
#[must_use = "dropping it frees the light unit"]
pub(crate) struct LightGuard {
    pub(super) upstream: Arc<Upstream>,
}

/// Capacity held on an upstream: a `Slot` for a routed request or a `LightGuard` for a light one.
#[derive(Debug)]
#[must_use = "dropping it frees the slot or light unit"]
pub(crate) enum Claim {
    Slot(Slot),
    Light(LightGuard),
}

/// Counts an SSE response past its first data chunk in `active_streams` until dropped.
#[derive(Debug)]
#[must_use = "dropping it ends the stream in the count of its upstream"]
pub(crate) struct ActiveStream(Arc<Upstream>);

/// A position in the pool's queue; given back on drop.
#[derive(Debug)]
#[must_use = "dropping it gives back the queue position"]
pub(super) struct QueueGuard<'a>(&'a AtomicU32);

impl Slot {
    /// A slot on `upstream`, whose `in_flight` the caller has already raised, with the
    /// `ejection_epoch` it loaded after that; acquired before any ejection until the caller says
    /// otherwise.
    pub(super) fn new(upstream: Arc<Upstream>, epoch: u64) -> Self {
        Self {
            upstream,
            trial: None,
            picked_at: PickedAt::NEVER,
            epoch,
            last_report: None,
            failure_reported: false,
        }
    }

    pub(crate) fn upstream(&self) -> &Arc<Upstream> {
        &self.upstream
    }

    /// Records the result of connecting to the upstream.
    ///
    /// Every error increments `connect_errors`, but only `Connect` counts toward ejection and
    /// decides a trial. Local errors release the trial immediately; success keeps it for the body.
    pub(crate) fn record_connect(&mut self, result: Result<(), &ConnectError>) {
        let upstream = &self.upstream;
        let Err(error) = result else {
            upstream.apply(Event::ConnectOk, &mut upstream.clock());
            return;
        };
        upstream.connect_errors.fetch_add(1, Ordering::Relaxed);
        // Taken on every error so `Drop` cannot release the trial again in the same round.
        let trial = self.trial.take();
        match error {
            ConnectError::Connect => {
                upstream.apply(Event::ConnectFailed(trial), &mut upstream.clock());
            }
            ConnectError::ConnectLocal | ConnectError::LookupShed => {
                if let Some(round) = trial {
                    upstream.apply(Event::ReleaseTrial(round), &mut upstream.clock());
                }
            }
        }
    }

    /// Records progress at the current instant; see [`Slot::record_progress_at`].
    #[cfg(test)]
    pub(crate) fn record_progress(&mut self) {
        self.record_progress_at(Instant::now());
    }

    /// Records generation progress observed at `now`.
    ///
    /// Passes any held trial and restores the upstream to Healthy unless this slot predates a
    /// connect-caused ejection. The first report always writes; subsequent ones are throttled to
    /// at most once per 250 ms so high token rates bound shared-memory writes.
    pub(crate) fn record_progress_at(&mut self, now: Instant) {
        let upstream = &self.upstream;
        let mut clock = upstream.clock_at(now);
        let now_ms = clock.now();
        if let Some(last) = self.last_report
            && now_ms.saturating_sub(last.get() - 1) < REPORT_INTERVAL_MS
        {
            return;
        }
        self.last_report = Some(NonZeroU64::MIN.saturating_add(now_ms));
        self.trial = None;
        upstream.record_progress(self.picked_at, &mut clock);
    }

    /// Records an upstream failure, deciding any held trial or advancing `no_progress`.
    ///
    /// Applied at most once per slot regardless of prior progress: a `5xx` head that later breaks
    /// off mid-body counts as one [`Failure::ServerError`], not two failures.
    pub(crate) fn record_failure(&mut self, failure: Failure) {
        if self.failure_reported {
            return;
        }
        self.failure_reported = true;
        let trial = self.trial.take();
        self.upstream.record_failure(trial, failure);
    }

    /// Resolves when a terminating ejection occurs on this upstream; otherwise stays pending.
    ///
    /// Cancel-safe: holds only a `Notify` registration. The request path uses [`Claim::ejected`].
    #[cfg(test)]
    pub(crate) fn ejected(&self) -> impl Future<Output = ()> {
        wait_ejected(Some(self))
    }

    /// Registers an active SSE stream on this upstream until the returned guard drops.
    ///
    /// Must be called after recording the first data chunk's progress, which this increment
    /// publishes to suspicion checks.
    pub(crate) fn stream(&self) -> ActiveStream {
        // Release, after the `last_progress` store from the first chunk: any `suspect` check that
        // sees this stream counted also observes that progress.
        self.upstream.active_streams.fetch_add(1, Ordering::Release);
        ActiveStream(Arc::clone(&self.upstream))
    }
}

/// Waits for a terminating ejection on `slot`; `None` (a light claim) stays pending forever.
///
/// Creating `Notified` before loading `ejection_epoch` ensures an ejection in between still wakes
/// the waiter, while a spurious or late `notify_waiters` with an unchanged epoch loops and waits
/// again.
async fn wait_ejected(slot: Option<&Slot>) {
    let Some(slot) = slot else {
        return std::future::pending().await;
    };
    loop {
        // No `enable()` needed: `Notify::notified()` snapshots `notify_waiters_calls` with
        // `Acquire` on creation, and `ejected` uses only `notify_waiters()` (never
        // `notify_one()`).
        let notified = slot.upstream.ejected.notified();
        // Acquire: pairs with the Release of the ejection that moved it.
        if slot.upstream.ejection_epoch.load(Ordering::Acquire) != slot.epoch {
            return;
        }
        notified.await;
    }
}

impl Drop for Slot {
    fn drop(&mut self) {
        let upstream = &self.upstream;
        if let Some(round) = self.trial.take() {
            upstream.apply(Event::ReleaseTrial(round), &mut upstream.clock());
        }
        #[cfg(test)]
        upstream.pool.hooks.run_before_slot_free();
        // SeqCst, like the release of the trial above, the load below, the increment of
        // `live_pools` in `Pool::from_parts` and the loads of `Pool::scan`: one order of them all.
        // If the load misses a pool that a reload is building, every pick on that pool comes later
        // in that order. It finds the trial and the slot free, or taken again by a `Slot` whose own
        // drop wakes the queue, so it needs no wake-up from here.
        upstream.in_flight.fetch_sub(1, Ordering::SeqCst);
        #[cfg(test)]
        upstream.pool.hooks.run_before_pool_count();
        let shared = upstream.pool.live_pools.load(Ordering::SeqCst) > 1;
        #[cfg(test)]
        upstream.pool.hooks.run_before_queue_wake();
        if shared {
            // The first waiter may be on a pool without this upstream, or with a lower cap: a
            // single wake-up would be lost on it. This stores no permit, and needs none: a waiter
            // registers in the queue before it picks.
            upstream.pool.queue.notify_waiters();
        } else {
            upstream.pool.queue.notify_one();
        }
    }
}

impl LightGuard {
    pub(crate) fn upstream(&self) -> &Arc<Upstream> {
        &self.upstream
    }

    /// Records a connect result for a light request.
    ///
    /// Advances the upstream's `connect` streak like any routed request, but never decides a
    /// probation trial.
    pub(crate) fn record_connect(&self, result: Result<(), &ConnectError>) {
        let upstream = &self.upstream;
        match result {
            Ok(()) => {
                upstream.apply(Event::ConnectOk, &mut upstream.clock());
            }
            Err(error) => {
                upstream.connect_errors.fetch_add(1, Ordering::Relaxed);
                if *error == ConnectError::Connect {
                    upstream.apply(Event::ConnectFailed(None), &mut upstream.clock());
                }
            }
        }
    }
}

impl Claim {
    pub(crate) fn upstream(&self) -> &Arc<Upstream> {
        match self {
            Self::Slot(slot) => slot.upstream(),
            Self::Light(light) => light.upstream(),
        }
    }

    /// Records a connect result; delegates to [`Slot::record_connect`] or
    /// [`LightGuard::record_connect`].
    pub(crate) fn record_connect(&mut self, result: Result<(), &ConnectError>) {
        match self {
            Self::Slot(slot) => slot.record_connect(result),
            Self::Light(light) => light.record_connect(result),
        }
    }

    /// Resolves on a terminating ejection for a slot, or stays pending for a light claim.
    ///
    /// Light claims are never terminated on ejection because their fixed 10 s timeout already
    /// bounds the wait.
    pub(crate) fn ejected(&self) -> impl Future<Output = ()> {
        wait_ejected(match self {
            Self::Slot(slot) => Some(slot),
            Self::Light(_) => None,
        })
    }

    #[cfg(test)]
    pub(crate) fn run_on_header_hold(&self) {
        self.upstream().pool_state().hooks.run_on_header_hold();
    }
}

impl Drop for ActiveStream {
    fn drop(&mut self) {
        // Relaxed: a read-modify-write, which does not break the release sequence of the
        // increments that `suspect` reads.
        self.0.active_streams.fetch_sub(1, Ordering::Relaxed);
    }
}

impl Drop for LightGuard {
    fn drop(&mut self) {
        // Relaxed: pairs with the `increment_below` in `pick_light_unit` on the same counter.
        self.upstream.light.fetch_sub(1, Ordering::Relaxed);
    }
}

impl<'a> QueueGuard<'a> {
    /// Reserves a queue position if fewer than `depth` are held.
    pub(super) fn reserve(queued: &'a AtomicU32, depth: u32) -> Option<Self> {
        // Built only for a position that is held: dropping a guard gives one back.
        if !increment_below(queued, depth) {
            return None;
        }
        Some(Self(queued))
    }
}

impl Drop for QueueGuard<'_> {
    fn drop(&mut self) {
        // Relaxed: pairs with the `increment_below` in `QueueGuard::reserve` on the same counter.
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Adds one to `count` if it is below `cap`; on `false` nothing changed.
///
/// A compare-and-swap, not add-then-roll-back: a transient overshoot would refuse a concurrent
/// caller that fits.
#[must_use = "on `true` the caller owns one unit, which a guard must give back"]
pub(super) fn increment_below(count: &AtomicU32, cap: u32) -> bool {
    // Relaxed: the total order of read-modify-writes on one counter keeps the cap.
    count
        .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
            (n < cap).then_some(n + 1)
        })
        .is_ok()
}
