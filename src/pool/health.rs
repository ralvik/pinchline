//! Upstream health state machine: 64-bit word layout and pure [`step`] transitions.
//!
//! Kept separate from the pool so the transition table holds no atomics, locks or side effects:
//! the pool applies [`step`] via compare-and-swap and derives counters, wake-ups and logs from
//! the committed word pair.

use std::num::NonZeroU64;

use tokio::time::Instant;

/// Largest timestamp `at` can hold: 50 bits of milliseconds.
pub(super) const AT_MAX: u64 = (1 << 50) - 1;

/// Consecutive remote connect failures that eject a Healthy upstream.
const CONNECT_EJECTS_AT: u8 = 3;

/// Consecutive silent upstream failures that eject a Healthy upstream.
const SILENT_EJECTS_AT: u8 = 3;

/// Consecutive failed checks that eject a Healthy upstream.
const CHECK_EJECTS_AT: u8 = 3;

/// Minimum silence without progress before a failure counts toward `no_progress` or an open
/// stream marks its upstream suspect (inclusive).
pub(super) const SILENCE_MS: u64 = 3_000;

/// Quiet period after which the next ejection resets the cooldown back to 5 s.
const COOLDOWN_RESET_MS: u64 = 600_000;

/// Health state of an upstream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum State {
    /// Serving normally.
    Healthy,
    /// Out of rotation until its cooldown elapses.
    Ejected,
    /// Cooldown elapsed; one trial request decides whether it is Healthy again.
    Probation,
}

/// Why an upstream was ejected, the `reason` label of `pinchline_upstream_ejections_total`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reason {
    /// Consecutive remote connect failures.
    Connect,
    /// Upstream failures without progress.
    NoProgress,
    /// Failed active health checks.
    Check,
    /// The trial request of a probation failed.
    Trial,
}

impl Reason {
    /// Every reason once, in canonical metric exposition order.
    pub(crate) const ALL: [Reason; 4] = [
        Reason::Connect,
        Reason::NoProgress,
        Reason::Check,
        Reason::Trial,
    ];

    /// Position of this reason in [`Reason::ALL`].
    pub(crate) const fn index(self) -> usize {
        match self {
            Reason::Connect => 0,
            Reason::NoProgress => 1,
            Reason::Check => 2,
            Reason::Trial => 3,
        }
    }

    /// The metric label of this reason.
    pub(crate) const fn label(self) -> &'static str {
        match self {
            Reason::Connect => "connect",
            Reason::NoProgress => "no_progress",
            Reason::Check => "check",
            Reason::Trial => "trial",
        }
    }
}

/// The round of a probation: the time of the ejection that opened it, plus one.
///
/// A trial carries its round, so a verdict or a release from an earlier round changes nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Round(pub(super) NonZeroU64);

/// Last ejection observed when a `Slot` was acquired ([`PickedAt::NEVER`] before any).
///
/// Taken from the health word rather than a clock, so the fast path reads no clock and a slot
/// acquired during the millisecond of an ejection still orders at it, never before it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct PickedAt(Option<NonZeroU64>);

impl PickedAt {
    /// Acquired before the first ejection; orders before every time.
    pub(super) const NEVER: PickedAt = PickedAt(None);

    /// Acquired when the last ejection was at `ms`, clamped like `at` so it never overflows.
    pub(super) fn at(ms: u64) -> PickedAt {
        PickedAt(Some(NonZeroU64::MIN.saturating_add(ms.min(AT_MAX))))
    }
}

// Bit layout of the 64-bit health word, starting from the least significant bit.
const STATE_BITS: u64 = 0b11;
const UNLOCKED: u64 = 1 << 2;
const TRIAL: u64 = 1 << 3;
const LEVEL_SHIFT: u32 = 4;
const LEVEL_MASK: u64 = 0b111;
const CONNECT_SHIFT: u32 = 7;
const SILENT_SHIFT: u32 = 9;
const CHECK_SHIFT: u32 = 11;
const COUNTER_MASK: u64 = 0b11;
const CONNECT_EJECTED: u64 = 1 << 13;
const AT_SHIFT: u32 = 14;
const EJECTED: u64 = 1;
const PROBATION: u64 = 2;

/// Packed 64-bit health word stored in [`Upstream`](super::Upstream).
///
/// [`Status::encode`] is the only writer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Status(pub(super) u64);

/// The fields of a health word, decoded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Fields {
    pub(super) state: State,
    /// Probation only: whether the trial may be taken (left clear on promotion under `http` and
    /// `generate` modes until a check unlocks it).
    pub(super) unlocked: bool,
    /// Probation only: the trial token is taken.
    pub(super) trial: bool,
    /// 0 = never ejected; 1 to 5 select the cooldown.
    pub(super) level: u8,
    /// Consecutive remote connect failures while Healthy.
    pub(super) connect: u8,
    /// Consecutive `no_progress` failures while Healthy.
    pub(super) silent: u8,
    /// Consecutive failed active checks while Healthy.
    pub(super) check: u8,
    /// The last ejection was caused by a remote connect failure; never set while Healthy.
    pub(super) connect_ejected: bool,
    /// Milliseconds from the upstream's base instant to its last ejection.
    pub(super) at: u64,
}

impl Status {
    /// Encodes `fields` into a normalized 64-bit health word.
    ///
    /// Outside Probation trial flags are cleared, outside Healthy failure counters are cleared, in
    /// Healthy `connect_ejected` is cleared, and Ejected or Probation enforce `level >= 1`. Values
    /// wider than their bitfield saturate at its maximum.
    pub(super) fn encode(fields: Fields) -> Status {
        let state = match fields.state {
            State::Healthy => 0,
            State::Ejected => EJECTED,
            State::Probation => PROBATION,
        };
        let healthy = fields.state == State::Healthy;
        let probation = fields.state == State::Probation;
        let level = if healthy {
            fields.level
        } else {
            fields.level.max(1)
        };
        let counter = |value: u8, shift: u32| {
            if healthy {
                u64::from(value).min(COUNTER_MASK) << shift
            } else {
                0
            }
        };
        let mut bits = state
            | (u64::from(level).min(LEVEL_MASK) << LEVEL_SHIFT)
            | counter(fields.connect, CONNECT_SHIFT)
            | counter(fields.silent, SILENT_SHIFT)
            | counter(fields.check, CHECK_SHIFT)
            | (fields.at.min(AT_MAX) << AT_SHIFT);
        if probation && fields.unlocked {
            bits |= UNLOCKED;
        }
        if probation && fields.trial {
            bits |= TRIAL;
        }
        if !healthy && fields.connect_ejected {
            bits |= CONNECT_EJECTED;
        }
        Status(bits)
    }

    /// Decodes every field.
    ///
    /// # Panics
    ///
    /// Panics on state 3, which [`Status::encode`] never writes: reading it is a bug.
    pub(super) fn decode(self) -> Fields {
        Fields {
            state: self.state(),
            unlocked: self.0 & UNLOCKED != 0,
            trial: self.0 & TRIAL != 0,
            level: narrow(self.0 >> LEVEL_SHIFT, LEVEL_MASK),
            connect: narrow(self.0 >> CONNECT_SHIFT, COUNTER_MASK),
            silent: narrow(self.0 >> SILENT_SHIFT, COUNTER_MASK),
            check: narrow(self.0 >> CHECK_SHIFT, COUNTER_MASK),
            connect_ejected: self.0 & CONNECT_EJECTED != 0,
            at: self.0 >> AT_SHIFT,
        }
    }

    /// The state alone.
    ///
    /// # Panics
    ///
    /// Panics on state 3, as [`Status::decode`].
    pub(super) fn state(self) -> State {
        match self.0 & STATE_BITS {
            0 => State::Healthy,
            EJECTED => State::Ejected,
            PROBATION => State::Probation,
            _ => panic!(
                "health word {:#x} holds state 3, which the encoder never writes",
                self.0
            ),
        }
    }

    pub(super) fn is_healthy(self) -> bool {
        self.0 & STATE_BITS == 0
    }

    /// In probation with the trial unlocked, its token free or not.
    pub(super) fn is_unlocked(self) -> bool {
        self.0 & UNLOCKED != 0
    }

    /// In probation, with the trial unlocked and its token free: the upstream is eligible.
    pub(super) fn has_free_trial(self) -> bool {
        self.0 & (STATE_BITS | UNLOCKED | TRIAL) == PROBATION | UNLOCKED
    }

    /// The round named by the last ejection; never zero, with no panic path.
    pub(super) fn round(self) -> Round {
        Round(NonZeroU64::MIN.saturating_add(self.0 >> AT_SHIFT))
    }

    /// What a `Slot` acquired on this word records: [`PickedAt::NEVER`] if the upstream was
    /// never ejected (`level` 0), else the time of its last ejection.
    pub(super) fn picked_at(self) -> PickedAt {
        if (self.0 >> LEVEL_SHIFT) & LEVEL_MASK == 0 {
            PickedAt::NEVER
        } else {
            PickedAt::at(self.0 >> AT_SHIFT)
        }
    }
}

/// `bits & mask` as a `u8`; every mask of the layout is at most 3 bits wide.
#[expect(
    clippy::cast_possible_truncation,
    reason = "masked to at most 3 bits, which a u8 holds"
)]
fn narrow(bits: u64, mask: u64) -> u8 {
    (bits & mask) as u8
}

/// Events applied to an upstream's health word via [`step`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Event {
    /// Promotes an Ejected upstream once its cooldown has elapsed.
    ///
    /// `unlock` frees the trial immediately, which only a pool without active checks does.
    Promote { unlock: bool },
    /// A routed request claims the probation trial token.
    TakeTrial,
    /// A probation trial ends without a verdict.
    ReleaseTrial(Round),
    /// Evidence of generation from a `Slot` acquired at `PickedAt`.
    Progress(PickedAt),
    /// A remote connect failure, carrying the round if it belongs to a trial.
    ConnectFailed(Option<Round>),
    /// A connect attempt succeeded.
    ConnectOk,
    /// An upstream request failure, carrying the round if it belongs to a trial.
    Failed(Option<Round>),
    /// An `http` check passed; a canary pass reports [`Event::Progress`] instead.
    CheckPassed(PickedAt),
    /// An active check failed; `connect` is set if connecting failed, latching `connect_ejected`
    /// on ejection.
    CheckFailed { picked_at: PickedAt, connect: bool },
    /// An active check gave no evidence either way.
    CheckInconclusive(PickedAt),
    /// Unlocks a probation trial left locked after a reload to `off` mode.
    ///
    /// Without active checks running, no check will ever arrive to unlock it.
    Unlock,
}

/// Lazy timestamp for one transition, read at most once and only when a branch needs it.
#[derive(Debug)]
pub(super) struct Clock {
    pub(super) base: Instant,
    pub(super) now: Option<u64>,
}

impl Clock {
    /// A clock that always reads `ms`, clamped like a real reading.
    #[cfg(test)]
    pub(super) fn fixed(ms: u64) -> Clock {
        Clock {
            base: Instant::now(),
            now: Some(ms.min(AT_MAX)),
        }
    }

    /// Milliseconds from `base` to now, read on the first call and clamped to [`AT_MAX`].
    pub(super) fn now(&mut self) -> u64 {
        let base = self.base;
        *self.now.get_or_insert_with(|| since(base, Instant::now()))
    }
}

/// Milliseconds from `base` to `now`: zero if `now` is earlier, [`AT_MAX`] at most.
pub(super) fn since(base: Instant, now: Instant) -> u64 {
    let ms = now.saturating_duration_since(base).as_millis();
    u64::try_from(ms).unwrap_or(u64::MAX).min(AT_MAX)
}

/// Ejection cooldown duration in milliseconds for `level` (5, 10, 20, 40, then 60 s).
pub(super) fn cooldown_ms(level: u8) -> u64 {
    match level {
        0 | 1 => 5_000,
        2 => 10_000,
        3 => 20_000,
        4 => 40_000,
        _ => 60_000,
    }
}

/// Pure health state transition returning the next word, or `None` when unchanged.
///
/// Must remain side-effect free because `try_update` may re-run it under contention. Reads the
/// clock only on branches that need the current time. `last_progress` is the upstream's last
/// progress timestamp in milliseconds (`None` for *never*) and is consulted only by `Failed`.
pub(super) fn step(
    status: Status,
    event: Event,
    clock: &mut Clock,
    last_progress: Option<u64>,
) -> Option<Status> {
    let old = status.decode();
    let new = match (old.state, event) {
        (State::Ejected, Event::Promote { unlock }) => {
            (clock.now().saturating_sub(old.at) >= cooldown_ms(old.level)).then_some(Fields {
                state: State::Probation,
                unlocked: unlock,
                trial: false,
                ..old
            })
        }
        (State::Probation, Event::TakeTrial) => {
            (old.unlocked && !old.trial).then_some(Fields { trial: true, ..old })
        }
        // No clock and no round: the token and the round stay those of the promotion.
        (State::Probation, Event::Unlock) => (!old.unlocked).then_some(Fields {
            unlocked: true,
            ..old
        }),
        (State::Probation, Event::ReleaseTrial(round)) => (old.trial && status.round() == round)
            .then_some(Fields {
                trial: false,
                ..old
            }),
        // `connect` is left alone: progress says the engine generates, not that it accepts
        // connections. Nothing to clear writes nothing, so steady progress is write-free.
        (State::Healthy, Event::Progress(_)) => {
            (old.silent > 0 || old.check > 0).then_some(Fields {
                silent: 0,
                check: 0,
                ..old
            })
        }
        // A slot older than a connect-caused ejection cannot speak for new connections.
        (State::Ejected | State::Probation, Event::Progress(picked_at)) => {
            (!old.connect_ejected || picked_at >= PickedAt::at(old.at)).then_some(Fields {
                state: State::Healthy,
                ..old
            })
        }
        (State::Healthy, Event::ConnectFailed(_)) if old.connect + 1 < CONNECT_EJECTS_AT => {
            Some(Fields {
                connect: old.connect + 1,
                ..old
            })
        }
        (State::Healthy, Event::ConnectFailed(_)) => Some(eject(old, clock.now(), true)),
        // `*never*` counts as unbounded silence and needs no clock read.
        (State::Healthy, Event::Failed(_))
            if last_progress
                .is_none_or(|last_ms| clock.now().saturating_sub(last_ms) >= SILENCE_MS) =>
        {
            Some(if old.silent + 1 < SILENT_EJECTS_AT {
                Fields {
                    silent: old.silent + 1,
                    ..old
                }
            } else {
                eject(old, clock.now(), false)
            })
        }
        (State::Probation, Event::ConnectFailed(Some(round))) => {
            (old.trial && status.round() == round).then(|| eject(old, clock.now(), true))
        }
        // Keep any prior `connect_ejected` latch so a non-connect trial failure cannot clear it.
        (State::Probation, Event::Failed(Some(round))) => (old.trial && status.round() == round)
            .then(|| eject(old, clock.now(), old.connect_ejected)),
        (State::Healthy, Event::ConnectOk) => {
            (old.connect > 0).then_some(Fields { connect: 0, ..old })
        }
        // An `http` pass is not proof of generation, so it clears `check` alone.
        (State::Healthy, Event::CheckPassed(_)) => {
            (old.check > 0).then_some(Fields { check: 0, ..old })
        }
        // A check started before the ejection that opened this round decides nothing.
        (State::Probation, Event::CheckPassed(picked_at) | Event::CheckInconclusive(picked_at))
            if picked_at >= PickedAt::at(old.at) =>
        {
            (!old.unlocked).then_some(Fields {
                unlocked: true,
                ..old
            })
        }
        // Counted whatever its `picked_at`: on a Healthy upstream there is no round to decide.
        (State::Healthy, Event::CheckFailed { .. }) if old.check + 1 < CHECK_EJECTS_AT => {
            Some(Fields {
                check: old.check + 1,
                ..old
            })
        }
        (State::Healthy, Event::CheckFailed { connect, .. }) => {
            Some(eject(old, clock.now(), connect))
        }
        (State::Probation, Event::CheckFailed { picked_at, connect })
            if picked_at >= PickedAt::at(old.at) =>
        {
            Some(eject(old, clock.now(), old.connect_ejected || connect))
        }
        _ => None,
    }?;
    let new = Status::encode(new);
    (new != status).then_some(new)
}

/// Computes the Ejected fields at `now` with the given `connect_ejected` latch.
///
/// Each ejection timestamp advances strictly past the previous one (giving every probation a
/// distinct round), and a stale clock still escalates the cooldown level.
fn eject(old: Fields, now: u64, connect_ejected: bool) -> Fields {
    let level = if old.level == 0 || now.saturating_sub(old.at) >= COOLDOWN_RESET_MS {
        1
    } else {
        (old.level + 1).min(5)
    };
    let at = if old.level == 0 {
        now
    } else {
        now.max(old.at.saturating_add(1)).min(AT_MAX)
    };
    Fields {
        state: State::Ejected,
        unlocked: false,
        trial: false,
        level,
        connect: 0,
        silent: 0,
        check: 0,
        connect_ejected,
        at,
    }
}
