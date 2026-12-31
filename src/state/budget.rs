//! Shared capacity that requests draw on: request-body bytes and blocking DNS lookups.
//!
//! [`BodyBudget`] hands out a [`BodyReservation`] and [`LookupLimit`] a [`LookupPermit`]: RAII
//! guards that return their capacity when dropped. [`PendingGrowth`] rolls back a reservation's
//! growth unless it is committed. Reserving body bytes never waits; a lookup permit can be waited
//! for.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::config::ByteLimit;

/// Default cap on concurrent blocking DNS lookups.
///
/// Bounds how many `getaddrinfo` calls can occupy Tokio's blocking pool at once so a stalled
/// resolver cannot starve the large-body probes that share that pool. Raising it increases
/// worst-case blocking-thread and descriptor pressure during resolver outages; lowering it
/// tightens how many distinct hostnames can be dialed concurrently.
pub const LOOKUP_CAP: usize = 16;

/// Global byte budget of buffered request bodies.
///
/// A cheap-to-clone handle: every clone shares the one atomic counter, so reservations made
/// through any of them count against the same limit. Reservations never wait.
#[derive(Clone, Debug)]
pub struct BodyBudget {
    inner: Arc<BudgetInner>,
}

#[derive(Debug)]
struct BudgetInner {
    used: AtomicU64,
    limit: u64,
}

impl BodyBudget {
    /// A budget of `limit` bytes, none used.
    #[must_use]
    pub fn new(limit: ByteLimit) -> Self {
        Self {
            inner: Arc::new(BudgetInner {
                used: AtomicU64::new(0),
                limit: limit.get(),
            }),
        }
    }

    /// Reserves `n` bytes, or returns `None` if that would exceed the limit. Never waits.
    #[must_use]
    pub fn try_reserve(&self, n: u64) -> Option<BodyReservation> {
        self.try_add(n).then(|| BodyReservation {
            budget: self.clone(),
            held: n,
        })
    }

    /// Bytes reserved now.
    #[must_use]
    pub fn used(&self) -> u64 {
        self.inner.used.load(Ordering::Relaxed)
    }

    /// The configured limit.
    #[must_use]
    pub fn limit(&self) -> ByteLimit {
        ByteLimit::new(self.inner.limit)
    }

    // A compare-and-swap, not add-then-roll-back: a transient overshoot would cause a concurrent
    // request that fits to be refused. `Relaxed` suffices because `used` guards no other shared
    // memory; the single atomic's modification order alone enforces `used <= limit`.
    fn try_add(&self, n: u64) -> bool {
        if n == 0 {
            return true;
        }
        self.inner
            .used
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |used| {
                used.checked_add(n)
                    .filter(|total| *total <= self.inner.limit)
            })
            .is_ok()
    }
}

/// Bytes held from a [`BodyBudget`]; released exactly when this is dropped.
#[derive(Debug)]
#[must_use = "dropping it releases the reserved bytes"]
pub struct BodyReservation {
    budget: BodyBudget,
    held: u64,
}

impl BodyReservation {
    /// Reserves `extra` more bytes; on `false` nothing changed.
    #[must_use]
    pub fn try_grow(&mut self, extra: u64) -> bool {
        if !self.budget.try_add(extra) {
            return false;
        }
        // `held` is part of `used`, which `try_add` just checked against the limit, so this
        // cannot overflow.
        self.held += extra;
        true
    }

    /// Reserves `extra` more bytes behind an RAII guard that rolls them back unless committed.
    #[must_use]
    pub(crate) fn try_grow_guarded(&mut self, extra: u64) -> Option<PendingGrowth<'_>> {
        if !self.try_grow(extra) {
            return None;
        }
        Some(PendingGrowth {
            reservation: self,
            extra,
        })
    }

    /// Bytes this reservation holds.
    #[must_use]
    pub fn held(&self) -> u64 {
        self.held
    }
}

/// Tentative reservation growth that rolls back its increment on drop unless committed.
///
/// Keeps a cancellable growth step (such as `BodyBuf::push`) consistent with its buffer capacity
/// across `.await` points without exposing rollback outside the crate.
#[derive(Debug)]
#[must_use = "dropping it without `commit` rolls the growth back"]
pub(crate) struct PendingGrowth<'a> {
    reservation: &'a mut BodyReservation,
    extra: u64,
}

impl PendingGrowth<'_> {
    /// Keeps the tentative growth charged to the reservation; dropping after this does nothing.
    pub(crate) fn commit(mut self) {
        self.extra = 0;
    }
}

impl Drop for PendingGrowth<'_> {
    fn drop(&mut self) {
        if self.extra > 0 {
            // `extra` was added to both `held` and `used` when this guard was created.
            self.reservation.held -= self.extra;
            self.reservation
                .budget
                .inner
                .used
                .fetch_sub(self.extra, Ordering::Relaxed);
        }
    }
}

impl Drop for BodyReservation {
    fn drop(&mut self) {
        if self.held > 0 {
            self.budget
                .inner
                .used
                .fetch_sub(self.held, Ordering::Relaxed);
        }
    }
}

/// Bound on concurrent blocking DNS lookups; clones share the same permits.
///
/// A connect attempt first tries for a permit at once ([`try_acquire`](Self::try_acquire)) and
/// queues for one in FIFO order only if none is free, so a burst larger than the cap is delayed,
/// not refused. Whether it had to queue determines whether a connect timeout is attributed to
/// lookup contention or to the upstream.
#[derive(Clone, Debug)]
pub struct LookupLimit {
    permits: Arc<Semaphore>,
}

/// One permit from a [`LookupLimit`]; released when dropped.
#[derive(Debug)]
#[must_use = "dropping it frees the lookup permit"]
pub struct LookupPermit {
    /// Held only for its `Drop`, which returns the permit to the semaphore.
    _permit: OwnedSemaphorePermit,
}

impl LookupLimit {
    /// Creates a limiter with `cap` concurrent lookup permits.
    ///
    /// Clamped to `Semaphore::MAX_PERMITS` so large inputs never panic.
    #[must_use]
    pub fn new(cap: usize) -> Self {
        Self {
            permits: Arc::new(Semaphore::new(cap.min(Semaphore::MAX_PERMITS))),
        }
    }

    /// Waits for a permit, in FIFO order and without holding a thread.
    ///
    /// Cancel-safe: a dropped wait takes no permit and loses no place for the others. The caller
    /// bounds the wait with a deadline.
    ///
    /// # Panics
    ///
    /// If the semaphore is closed, which would be a bug: nothing holds it besides `self` and its
    /// permits, and nothing closes it.
    #[must_use = "the permit is held only while the awaited value lives"]
    pub(crate) async fn acquire(&self) -> LookupPermit {
        let permit = Arc::clone(&self.permits)
            .acquire_owned()
            .await
            .expect("the lookup permits are never closed");
        LookupPermit { _permit: permit }
    }

    /// Acquires a permit without waiting; returns `None` when the cap is exhausted.
    #[must_use]
    pub fn try_acquire(&self) -> Option<LookupPermit> {
        Arc::clone(&self.permits)
            .try_acquire_owned()
            .ok()
            .map(|permit| LookupPermit { _permit: permit })
    }

    /// Permits currently available.
    #[must_use]
    pub fn available(&self) -> usize {
        self.permits.available_permits()
    }
}

impl Default for LookupLimit {
    fn default() -> Self {
        Self::new(LOOKUP_CAP)
    }
}

/// Checked at compile time: lookup handles cross tasks and `spawn_blocking` boundaries.
const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<LookupLimit>();
    assert_send_sync::<LookupPermit>();
};
