//! Upstream selection: ranks the candidates of one scan and claims capacity on the best one.
//!
//! Every pick here returns at once, with a capacity guard or a typed error; waiting for a slot
//! belongs to the queue in the parent module, which only repeats these picks. A scan takes no
//! lock, so its answer may be out of date when it is used: a pick claims capacity by
//! compare-and-swap, and one that takes a slot then checks the health word again before it hands
//! the slot out.

use std::ptr;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use tokio::time::Instant;

use super::guards::increment_below;
use super::health::{Event, State, Status};
use super::{Error, LIGHT_CAP, LightGuard, Pool, Slot, Upstream};

/// What a pick takes on the upstream it chooses.
#[derive(Debug, Clone, Copy)]
enum Kind {
    /// A `Slot`, below `max_in_flight`; may carry the trial.
    Slot(u32),
    /// A light-request unit, below [`LIGHT_CAP`]; never the trial.
    Light,
}

/// The candidate of one scan, in one mode.
#[derive(Debug, Clone, Copy)]
struct Pick {
    index: usize,
    /// Lower is better; ties keep the first seen, which the rotating start decides.
    rank: Rank,
    trial: bool,
}

/// How a candidate ranks in one mode, compared field by field in declaration order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Rank {
    /// Fail-static only: prefers an upstream with a free trial ahead of any other.
    without_trial: bool,
    /// Taken only when no non-suspect candidate has room.
    suspect: bool,
    in_flight: u32,
}

/// The best candidate seen so far in one mode.
#[derive(Debug, Clone, Copy, Default)]
struct Best {
    /// A candidate exists, with or without room.
    any: bool,
    pick: Option<Pick>,
}

impl Best {
    fn offer(&mut self, room: bool, pick: Pick) {
        self.any = true;
        if room && self.pick.is_none_or(|best| pick.rank < best.rank) {
            self.pick = Some(pick);
        }
    }
}

/// What one reading of the pool found.
#[derive(Debug, Clone, Copy)]
struct Scan {
    pick: Option<Pick>,
    any: bool,
    fail_static: bool,
}

impl Pool {
    /// Claims a light-request unit on the least loaded eligible upstream.
    ///
    /// Skips upstreams at [`LIGHT_CAP`], never queues, and never claims a probation trial.
    ///
    /// # Errors
    ///
    /// [`Error::LightCap`] when every eligible upstream is at the cap.
    pub(crate) fn pick_light(&self) -> Result<LightGuard, Error> {
        self.pick_light_unit(None)
    }

    pub(super) fn try_pick(&self) -> Result<Slot, Error> {
        self.pick_slot(None)
    }

    /// Picks a retry slot for a routed request after a failed connect on `failed`.
    ///
    /// # Errors
    ///
    /// [`Error::NoOtherUpstream`] when no other upstream is eligible in the pool's mode, or
    /// [`Error::QueueFull`] when others are eligible but none has a free slot; retries never
    /// queue.
    pub(crate) fn try_pick_excluding(&self, failed: &Upstream) -> Result<Slot, Error> {
        self.pick_slot(Some(failed))
    }

    /// Picks a retry light-request unit after a failed connect on `failed`.
    ///
    /// # Errors
    ///
    /// [`Error::NoOtherUpstream`] when no other upstream is eligible, or [`Error::LightCap`] when
    /// every other eligible upstream is at the cap.
    pub(crate) fn pick_light_excluding(&self, failed: &Upstream) -> Result<LightGuard, Error> {
        self.pick_light_unit(Some(failed))
    }

    /// Claims capacity first, then validates health or claims the probation trial token.
    fn pick_slot(&self, excluded: Option<&Upstream>) -> Result<Slot, Error> {
        let max = self.max_in_flight;
        // Once per call: a pick repeated for contention keeps its place in the rotation.
        let start = self.state.rotation.fetch_add(1, Ordering::Relaxed);
        loop {
            let scan = self.scan(Kind::Slot(max), excluded, start);
            let Some(pick) = scan.pick else {
                return Err(if scan.any {
                    Error::QueueFull
                } else {
                    Error::NoOtherUpstream
                });
            };
            let upstream = &self.upstreams[pick.index];
            if !increment_below(&upstream.in_flight, max) {
                continue;
            }
            // Acquire, before re-reading `health`: pairs with the Release on terminating ejections
            // so a slot that reads the post-ejection epoch cannot reorder `health` before it and
            // must observe the Ejected word.
            let epoch = upstream.ejection_epoch.load(Ordering::Acquire);
            // Owned from here, so every exit below gives the slot back through `Drop`.
            let mut slot = Slot::new(Arc::clone(upstream), epoch);
            #[cfg(test)]
            self.state.hooks.run_before_health_recheck();
            let fresh = if pick.trial {
                #[cfg(test)]
                self.state.hooks.run_before_take_trial();
                match upstream.update(Event::TakeTrial, &mut upstream.clock()) {
                    Ok(taken) => {
                        slot.trial = Some(taken.round());
                        slot.picked_at = taken.picked_at();
                        return Ok(slot);
                    }
                    Err(fresh) => fresh,
                }
            } else {
                // Ordered after `ejection_epoch` by the Acquire load above; Acquire here pairs
                // with `health` transitions so subsequent reads observe any state they published.
                Status(upstream.health.load(Ordering::Acquire))
            };
            // Still a candidate: in fail-static, or Healthy. Capturing `picked_at` from this word
            // keeps a fail-static pick after a connect ejection from looking like a pre-ejection
            // slot that could never restore the upstream.
            if scan.fail_static || fresh.is_healthy() {
                slot.picked_at = fresh.picked_at();
                return Ok(slot);
            }
            // Not a candidate any more: the drop gives the slot back and wakes the queue.
            drop(slot);
        }
    }

    /// Claims a light-request unit; never claims a probation trial.
    fn pick_light_unit(&self, excluded: Option<&Upstream>) -> Result<LightGuard, Error> {
        let start = self.state.rotation.fetch_add(1, Ordering::Relaxed);
        loop {
            let scan = self.scan(Kind::Light, excluded, start);
            let Some(pick) = scan.pick else {
                return Err(if scan.any {
                    Error::LightCap
                } else {
                    Error::NoOtherUpstream
                });
            };
            let upstream = &self.upstreams[pick.index];
            if increment_below(&upstream.light, LIGHT_CAP) {
                return Ok(LightGuard {
                    upstream: Arc::clone(upstream),
                });
            }
        }
    }

    /// Scans every upstream once without locking or allocating, promoting eligible Ejected ones.
    ///
    /// Determines normal vs fail-static mode across the whole pool (including `excluded`) and
    /// returns the best eligible candidate, leaving `excluded` out only of candidacy.
    fn scan(&self, kind: Kind, excluded: Option<&Upstream>, start: usize) -> Scan {
        let count = self.upstreams.len();
        let mut now = None;
        let mut any_healthy = false;
        let (mut normal, mut fail_static) = (Best::default(), Best::default());
        // For a slot, the word first and `in_flight` second, both SeqCst: a pick that comes after
        // a release in the order `Slot::drop` relies on must see its slot free, and must not see
        // it free with the trial still taken, because no other wake-up would follow. A light
        // request never queues, so a hint is enough for it.
        let order = match kind {
            Kind::Slot(_) => Ordering::SeqCst,
            Kind::Light => Ordering::Relaxed,
        };
        for offset in 0..count {
            let index = (start % count + offset) % count;
            let upstream = &self.upstreams[index];
            let mut status = Status(upstream.health.load(order));
            if status.state() == State::Ejected {
                let now = *now.get_or_insert_with(Instant::now);
                // The pass goes on with the word the promotion left, written or fresh.
                let promote = Event::Promote {
                    unlock: self.unlocks_on_promotion(),
                };
                status = match upstream.update(promote, &mut upstream.clock_at(now)) {
                    Ok(status) | Err(status) => status,
                };
            }
            let healthy = status.is_healthy();
            any_healthy |= healthy;
            if excluded.is_some_and(|failed| ptr::eq(failed, Arc::as_ptr(upstream))) {
                continue;
            }
            let in_flight = upstream.in_flight.load(order);
            // Light requests ignore suspicion.
            let (room, trial, suspect) = match kind {
                Kind::Slot(max) => (
                    in_flight < max,
                    status.has_free_trial(),
                    upstream.suspect_at(status, &mut now),
                ),
                Kind::Light => (upstream.light_in_flight() < LIGHT_CAP, false, false),
            };
            if healthy || trial {
                normal.offer(
                    room,
                    Pick {
                        index,
                        rank: Rank {
                            without_trial: false,
                            suspect,
                            in_flight,
                        },
                        trial,
                    },
                );
            }
            // In fail-static mode, a free trial outranks suspicion.
            fail_static.offer(
                room,
                Pick {
                    index,
                    rank: Rank {
                        without_trial: !trial,
                        suspect,
                        in_flight,
                    },
                    trial,
                },
            );
        }
        let (best, fail_static) = if any_healthy {
            (normal, false)
        } else {
            (fail_static, true)
        };
        Scan {
            pick: best.pick,
            any: best.any,
            fail_static,
        }
    }
}
