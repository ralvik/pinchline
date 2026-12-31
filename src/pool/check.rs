//! Pool-side active health check scheduling and result recording.
//!
//! Covers per-upstream tick decisions, the [`Ticket`] handed to the check task, and recording
//! check outcomes (counters first, then the health-word transition).

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use http::HeaderValue;
use http::uri::PathAndQuery;
use tokio::time::Instant;

use super::guards::increment_below;
use super::health::{Event, PickedAt, State, Status, since};
use super::{Pool, Slot, Upstream};
use crate::config;
use crate::upstream::ConnectError;

/// Check mode that produced a result, determining what a pass proves.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum CheckKind {
    /// A `generate` canary, holding a `Slot`: a pass is progress.
    Canary,
    /// `GET http_path`, without a `Slot`: a pass says the process answers, not that it generates.
    Http,
}

/// Outcome of an active health check as classified by the `health` task.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CheckOutcome {
    /// A `2xx` read to its end, an empty body or past 64 KiB included.
    Passed,
    /// A timeout, a protocol error, a `5xx` other than `501`, or a `2xx` that broke off.
    Failed,
    /// The check could not connect: only [`ConnectError::Connect`] is a failure, the local
    /// errors are inconclusive.
    Connect(ConnectError),
    /// A `3xx`, a `4xx` or a `501`: no evidence either way.
    Inconclusive,
}

/// Edge transition in whether an upstream's checks are inconclusive, logged once each way.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum InconclusiveTransition {
    /// The last check was conclusive and this one is not.
    Entered,
    /// The last check was inconclusive and this one is not.
    Cleared,
}

/// Health check outcome, the `result` label of `pinchline_upstream_health_checks_total`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CheckResult {
    /// The check passed.
    Ok,
    /// The check failed, a check that could not connect included.
    Fail,
    /// The check gave no evidence either way.
    Inconclusive,
}

impl CheckResult {
    /// Every result once, in canonical metric exposition order.
    pub(crate) const ALL: [CheckResult; 3] = [
        CheckResult::Ok,
        CheckResult::Fail,
        CheckResult::Inconclusive,
    ];

    /// The metric label of this result.
    pub(crate) const fn label(self) -> &'static str {
        match self {
            CheckResult::Ok => "ok",
            CheckResult::Fail => "fail",
            CheckResult::Inconclusive => "inconclusive",
        }
    }

    /// Position of this result in [`CheckResult::ALL`].
    pub(crate) const fn index(self) -> usize {
        match self {
            CheckResult::Ok => 0,
            CheckResult::Fail => 1,
            CheckResult::Inconclusive => 2,
        }
    }
}

/// The request a check sends, borrowed from its [`Ticket`].
#[derive(Debug, Clone, Copy)]
pub(crate) enum CheckSpec<'a> {
    /// The canary of a `generate` pool.
    Canary(&'a config::Canary),
    /// `GET` of the `http_path` of an `http` pool.
    Http(&'a PathAndQuery),
}

/// Scheduled health check handed from a pool tick to the task that runs it.
///
/// Owns the resources held on the upstream—either a canary's `Slot` or an `http` check's
/// `picked_at`—so [`Ticket::finish`] records the result with the right kind and round before
/// releasing the `Slot`. Dropping a ticket unfinished (such as during shutdown) records nothing
/// and releases the `Slot`.
#[derive(Debug)]
pub(crate) struct Ticket {
    probe: Probe,
    /// The `Bearer` value of the pool, marked sensitive.
    authorization: Option<HeaderValue>,
}

/// What a [`Ticket`] holds, by kind of check; owned, so the ticket can cross into a task.
#[derive(Debug)]
enum Probe {
    Canary {
        slot: Slot,
        canary: config::Canary,
    },
    Http {
        upstream: Arc<Upstream>,
        picked_at: PickedAt,
        path: PathAndQuery,
    },
}

impl Ticket {
    pub(crate) fn upstream(&self) -> &Arc<Upstream> {
        match &self.probe {
            Probe::Canary { slot, .. } => slot.upstream(),
            Probe::Http { upstream, .. } => upstream,
        }
    }

    pub(crate) fn spec(&self) -> CheckSpec<'_> {
        match &self.probe {
            Probe::Canary { canary, .. } => CheckSpec::Canary(canary),
            Probe::Http { path, .. } => CheckSpec::Http(path),
        }
    }

    pub(crate) fn authorization(&self) -> Option<&HeaderValue> {
        self.authorization.as_ref()
    }

    /// Records `outcome` with this check's kind and `picked_at`, then releases any canary `Slot`.
    ///
    /// Ordering matters: the health transition commits while the slot is still held so any waiter
    /// woken by dropping the `Slot` observes the updated state.
    pub(crate) fn finish(self, outcome: CheckOutcome) -> Option<InconclusiveTransition> {
        match &self.probe {
            Probe::Canary { slot, .. } => {
                slot.upstream
                    .record_check(CheckKind::Canary, outcome, slot.picked_at)
            }
            Probe::Http {
                upstream,
                picked_at,
                ..
            } => upstream.record_check(CheckKind::Http, outcome, *picked_at),
        }
    }
}

impl Upstream {
    /// Records a check result and returns any edge transition in inconclusive status.
    ///
    /// `picked_at` is the ejection timestamp observed when the check's `Slot` or start began.
    /// Counters update before the health-word transition; the return value is for logging only.
    ///
    /// All connect errors increment `connect_errors`, but a failed check connect advances only
    /// the `check` failure streak, never the request `connect` streak.
    pub(super) fn record_check(
        &self,
        kind: CheckKind,
        outcome: CheckOutcome,
        picked_at: PickedAt,
    ) -> Option<InconclusiveTransition> {
        let (result, event) = match outcome {
            CheckOutcome::Passed => (
                CheckResult::Ok,
                match kind {
                    // Applied below as progress, not as a check event.
                    CheckKind::Canary => None,
                    CheckKind::Http => Some(Event::CheckPassed(picked_at)),
                },
            ),
            CheckOutcome::Failed => (
                CheckResult::Fail,
                Some(Event::CheckFailed {
                    picked_at,
                    connect: false,
                }),
            ),
            CheckOutcome::Connect(ConnectError::Connect) => (
                CheckResult::Fail,
                Some(Event::CheckFailed {
                    picked_at,
                    connect: true,
                }),
            ),
            CheckOutcome::Connect(ConnectError::ConnectLocal | ConnectError::LookupShed)
            | CheckOutcome::Inconclusive => (
                CheckResult::Inconclusive,
                Some(Event::CheckInconclusive(picked_at)),
            ),
        };
        if matches!(outcome, CheckOutcome::Connect(_)) {
            self.connect_errors.fetch_add(1, Ordering::Relaxed);
        }
        self.health_checks[result.index()].fetch_add(1, Ordering::Relaxed);
        let mut clock = self.clock();
        match event {
            Some(event) => {
                self.apply(event, &mut clock);
            }
            None => self.record_any_progress(picked_at, &mut clock),
        }
        let inconclusive = result == CheckResult::Inconclusive;
        // Relaxed: at most one check per upstream runs at a time, so these swaps never race.
        let was = self
            .check_inconclusive
            .swap(inconclusive, Ordering::Relaxed);
        match (was, inconclusive) {
            (false, true) => Some(InconclusiveTransition::Entered),
            (true, false) => Some(InconclusiveTransition::Cleared),
            _ => None,
        }
    }

    /// Returns whether live traffic made progress within `interval` before `now` (*never* is
    /// false).
    fn traffic_within(&self, now: Instant, interval: Duration) -> bool {
        let interval_ms = u64::try_from(interval.as_millis()).unwrap_or(u64::MAX);
        let now_ms = since(self.base, now);
        self.last_traffic_progress
            .load(Ordering::Relaxed)
            .checked_sub(1)
            .is_some_and(|last_ms| now_ms.saturating_sub(last_ms) < interval_ms)
    }
}

impl Pool {
    /// What the tick at `now` does for `upstream`.
    ///
    /// It promotes an upstream that is Ejected past its cooldown, then hands out the check to run,
    /// if any. In an `off` pool it unlocks the trial of a probation left locked instead.
    ///
    /// `None` when the upstream is still cooling down, the pool is `off` (checked before the
    /// traffic clock is read), the upstream is Healthy and its traffic made progress within
    /// `interval`, a canary finds no free `Slot` (it never waits), or the upstream was ejected
    /// after the tick looked at it: a pass would then readmit it in the middle of its cooldown.
    pub(crate) fn check(
        &self,
        upstream: &Arc<Upstream>,
        now: Instant,
        interval: Duration,
    ) -> Option<Ticket> {
        let mut status = upstream.status();
        if status.state() == State::Ejected {
            // Also in `off`, where nothing else would promote it before the next pick and the
            // queue would wait on it.
            let promote = Event::Promote {
                unlock: self.unlocks_on_promotion(),
            };
            status = match upstream.update(promote, &mut upstream.clock_at(now)) {
                Ok(status) | Err(status) => status,
            };
            if status.state() == State::Ejected {
                return None;
            }
        }
        // Checked before live traffic so an `off` pool avoids loading `last_traffic_progress`.
        if matches!(self.health, config::Health::Off) {
            // A probation locked by a promotion under a checked mode, before a reload to `off`
            // or from a holder of the old snapshot after it, has no check left to unlock it.
            // The word read above is a hint: the compare-and-swap revalidates it, and `settle`
            // wakes the queue for the trial that became eligible.
            if status.state() == State::Probation && !status.is_unlocked() {
                upstream.apply(Event::Unlock, &mut upstream.clock());
            }
            return None;
        }
        // Live traffic already proves generation; canary passes do not update
        // `last_traffic_progress`.
        if status.is_healthy() && upstream.traffic_within(now, interval) {
            return None;
        }
        let (mut probe, authorization) = match &self.health {
            // Already answered above; the arm only keeps the match exhaustive.
            config::Health::Off => return None,
            config::Health::Generate {
                canary,
                authorization,
            } => (
                Probe::Canary {
                    slot: self.take_slot_now(upstream)?,
                    canary: canary.clone(),
                },
                authorization,
            ),
            config::Health::Http {
                path,
                authorization,
            } => (
                Probe::Http {
                    upstream: Arc::clone(upstream),
                    picked_at: PickedAt::NEVER,
                    path: path.clone(),
                },
                authorization,
            ),
        };
        #[cfg(test)]
        self.state.hooks.run_before_check_recheck();
        // Acquire: re-check after taking any canary `Slot` so a check whose upstream was ejected
        // in the meantime is discarded (releasing its `Slot`) before connecting.
        let fresh = Status(upstream.health.load(Ordering::Acquire));
        if fresh.state() == State::Ejected {
            return None;
        }
        // Capture `picked_at` from the fresh word so a check of this round is never mistaken for
        // one that started before the ejection.
        match &mut probe {
            Probe::Canary { slot, .. } => slot.picked_at = fresh.picked_at(),
            Probe::Http { picked_at, .. } => *picked_at = fresh.picked_at(),
        }
        Some(Ticket {
            probe,
            authorization: authorization.clone(),
        })
    }

    /// Takes a free `Slot` on `upstream` for a canary without queueing or exceeding
    /// `max_in_flight`.
    fn take_slot_now(&self, upstream: &Arc<Upstream>) -> Option<Slot> {
        if !increment_below(&upstream.in_flight, self.max_in_flight) {
            return None;
        }
        // Every `Slot` carries an epoch; a canary never waits on it.
        let epoch = upstream.ejection_epoch.load(Ordering::Acquire);
        Some(Slot::new(Arc::clone(upstream), epoch))
    }
}
