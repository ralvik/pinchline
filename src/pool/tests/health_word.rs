//! The health word and its pure transition function, with no pool, no atomics and no runtime: every
//! time comes from `Clock::fixed`, and `last_progress` is an argument.
//!
//! The layout, the cooldown table and the transition table are written out here by hand, not taken
//! from the code under test, so code that departs from them fails here.

use std::time::Duration;

use proptest::prelude::*;
use tokio::time::Instant;

use super::{pool, status, upstream};
use crate::pool::health::{
    AT_MAX, Clock, Event, Fields, PickedAt, Round, State, Status, since, step,
};

mod transitions;

/// Cooldown of levels 1 to 5, in milliseconds.
const COOLDOWNS: [u64; 5] = [5_000, 10_000, 20_000, 40_000, 60_000];

/// Without an ejection for this long, the next one starts again at level 1.
const TEN_MINUTES: u64 = 600_000;

/// A promotion as an `off` pool applies it: the trial is free at once.
const PROMOTE: Event = Event::Promote { unlock: true };

/// `step` with no progress ever recorded (`last_progress` is *never*, which counts as silence).
fn at(word: Status, event: Event, ms: u64) -> Option<Status> {
    at_with(word, event, ms, None)
}

/// `step` with `last_progress` in milliseconds from the base instant.
fn at_with(word: Status, event: Event, ms: u64, last_progress: Option<u64>) -> Option<Status> {
    step(word, event, &mut Clock::fixed(ms), last_progress)
}

/// The progress of a `Slot` taken while `word` was the word: at or after its ejection.
fn progress_after(word: Status) -> Event {
    Event::Progress(word.picked_at())
}

/// The progress of a `Slot` taken before any ejection.
const PRE_EJECTION: Event = Event::Progress(PickedAt::NEVER);

fn ejected(level: u8, at: u64) -> Status {
    status(State::Ejected, level, at)
}

/// Every field zero but the ones given.
fn fields(state: State, level: u8, at: u64) -> Fields {
    Fields {
        state,
        unlocked: false,
        trial: false,
        level,
        connect: 0,
        silent: 0,
        check: 0,
        connect_ejected: false,
        at,
    }
}

/// [`fields`] after an ejection that a connect failure caused.
fn latched(state: State, level: u8, at: u64) -> Fields {
    Fields {
        connect_ejected: true,
        ..fields(state, level, at)
    }
}

#[test]
fn status_round_trips_every_field_at_its_extremes() {
    assert_eq!(AT_MAX, (1 << 50) - 1, "`at` has 50 bits");
    assert_the_layout_of_every_field();
    assert_the_encoder_normalizes();

    // The round of an ejection is its time plus one, never zero.
    assert_eq!(ejected(1, 0).round().0.get(), 1);
    assert_eq!(ejected(5, AT_MAX).round().0.get(), AT_MAX + 1);

    // State 3 is never written; reading it is a bug, not a value.
    let decoded = std::panic::catch_unwind(|| Status(3).decode());
    let _panic = decoded.expect_err("decoding state 3 must panic");
}

fn assert_the_layout_of_every_field() {
    // Bit positions: state 0–1, unlocked 2, trial 3, level 4–6, connect 7–8, silent 9–10, check
    // 11–12, connect_ejected 13, at 14–63.
    let healthy_max = Fields {
        connect: 2,
        silent: 2,
        check: 2,
        ..fields(State::Healthy, 5, AT_MAX)
    };
    let word = Status::encode(healthy_max);
    assert_eq!(
        word.0,
        (5 << 4) | (2 << 7) | (2 << 9) | (2 << 11) | (AT_MAX << 14)
    );
    assert_eq!(word.decode(), healthy_max);
    assert!(word.is_healthy());

    let probation_max = Fields {
        unlocked: true,
        trial: true,
        connect_ejected: true,
        ..fields(State::Probation, 5, AT_MAX)
    };
    let word = Status::encode(probation_max);
    assert_eq!(
        word.0,
        2 | (1 << 2) | (1 << 3) | (5 << 4) | (1 << 13) | (AT_MAX << 14)
    );
    assert_eq!(word.decode(), probation_max);
    assert!(!word.is_healthy());

    let ejected_min = fields(State::Ejected, 1, 0);
    let word = Status::encode(ejected_min);
    assert_eq!(word.0, 1 | (1 << 4));
    assert_eq!(word.decode(), ejected_min);
    assert!(!word.is_healthy());

    // One field at a time, so no field can bleed into its neighbour.
    let single = [
        (
            Fields {
                unlocked: true,
                ..fields(State::Probation, 1, 0)
            },
            2 | (1 << 2) | (1 << 4),
        ),
        (
            Fields {
                trial: true,
                ..fields(State::Probation, 1, 0)
            },
            2 | (1 << 3) | (1 << 4),
        ),
        (
            Fields {
                connect: 1,
                ..fields(State::Healthy, 0, 0)
            },
            1 << 7,
        ),
        (
            Fields {
                silent: 1,
                ..fields(State::Healthy, 0, 0)
            },
            1 << 9,
        ),
        (
            Fields {
                check: 1,
                ..fields(State::Healthy, 0, 0)
            },
            1 << 11,
        ),
        (
            Fields {
                connect_ejected: true,
                ..fields(State::Ejected, 1, 0)
            },
            1 | (1 << 4) | (1 << 13),
        ),
        (fields(State::Healthy, 1, 1), (1 << 4) | (1 << 14)),
    ];
    for (decoded, bits) in single {
        assert_eq!(Status::encode(decoded).0, bits, "{decoded:?}");
        assert_eq!(Status(bits).decode(), decoded, "{bits:#x}");
    }

    // A new word is 0: Healthy, never ejected.
    assert_eq!(Status(0).decode(), fields(State::Healthy, 0, 0));
    assert!(Status(0).is_healthy());
}

fn assert_the_encoder_normalizes() {
    // The encoder normalizes: outside Probation no trial flags, outside Healthy no counters,
    // and Ejected or Probation imply level >= 1.
    let messy = Fields {
        unlocked: true,
        trial: true,
        connect: 2,
        silent: 2,
        check: 2,
        connect_ejected: true,
        ..fields(State::Ejected, 0, 7)
    };
    // Ejected keeps the latch: it is what Probation and the next ejection inherit.
    assert_eq!(
        Status::encode(messy).decode(),
        latched(State::Ejected, 1, 7)
    );
    assert_eq!(
        Status::encode(Fields {
            state: State::Healthy,
            ..messy
        })
        .decode(),
        Fields {
            connect: 2,
            silent: 2,
            check: 2,
            ..fields(State::Healthy, 0, 7)
        },
        "Healthy never holds the latch: entering Healthy clears it"
    );
    assert_eq!(
        Status::encode(Fields {
            state: State::Probation,
            ..messy
        })
        .decode(),
        Fields {
            unlocked: true,
            trial: true,
            ..latched(State::Probation, 1, 7)
        }
    );
}

// A value wider than its field saturates at the field's maximum instead of spilling its high
// bits into the neighbour, which would forge another field.
#[test]
fn the_encoder_saturates_values_wider_than_their_field() {
    let wide_counter = Status::encode(Fields {
        connect: 4,
        ..fields(State::Healthy, 0, 0)
    });
    assert_eq!(
        wide_counter.decode(),
        Fields {
            connect: 3,
            ..fields(State::Healthy, 0, 0)
        },
        "connect saturates at 3 and leaves silent alone"
    );

    let wide_level = Status::encode(fields(State::Healthy, 8, 0));
    assert_eq!(
        wide_level.decode(),
        fields(State::Healthy, 7, 0),
        "the level saturates at 7 and leaves connect alone"
    );

    // Just past the ceiling: the lowest bit above the field is the one a missing clamp drops.
    let late = Status::encode(fields(State::Ejected, 1, AT_MAX + 1));
    assert_eq!(
        late.decode(),
        fields(State::Ejected, 1, AT_MAX),
        "the time saturates at its ceiling"
    );
}

// The time of a reading saturates at the 50-bit ceiling, and a clock built on an instant of a scan
// reads that instant, not the moment it is first asked.
#[test]
fn a_reading_saturates_at_the_ceiling_and_a_scan_reads_its_own_instant() {
    let base = Instant::now();
    let past_the_ceiling = base
        .checked_add(Duration::from_millis(AT_MAX) + Duration::from_millis(5))
        .expect("the clock reaches the ceiling of the health word");
    assert_eq!(
        since(base, past_the_ceiling),
        AT_MAX,
        "a reading saturates at the ceiling"
    );

    let pool = pool(1, 4, 0, "2s");
    let only = upstream(&pool, 0);
    let in_an_hour = only.base + Duration::from_secs(3_600);
    assert_eq!(
        only.clock_at(in_an_hour).now(),
        3_600_000,
        "the clock of a scan reads the scan's instant"
    );
}

/// The transition table of the health word, written out as a model.
///
/// `last_progress` is in milliseconds from the base instant, `None` for *never*.
#[expect(
    clippy::too_many_lines,
    reason = "one arm per row of the transition table"
)]
fn model(
    old: Fields,
    current: Round,
    event: Event,
    now: u64,
    last_progress: Option<u64>,
) -> Option<Fields> {
    let t = now.min(AT_MAX);
    // `connect_caused` is the latch an ejection sets or, from Probation, inherits.
    let eject = |f: Fields, connect_caused: bool| {
        let level = if f.level == 0 || t.saturating_sub(f.at) >= TEN_MINUTES {
            1
        } else {
            (f.level + 1).min(5)
        };
        let at = if f.level == 0 {
            t
        } else {
            t.max(f.at + 1).min(AT_MAX)
        };
        Fields {
            connect_ejected: connect_caused,
            ..fields(State::Ejected, level, at)
        }
    };
    match (old.state, event) {
        (State::Ejected, Event::Promote { unlock })
            if t.saturating_sub(old.at) >= COOLDOWNS[usize::from(old.level) - 1] =>
        {
            Some(Fields {
                state: State::Probation,
                unlocked: unlock,
                trial: false,
                ..old
            })
        }
        (State::Probation, Event::TakeTrial) if old.unlocked && !old.trial => {
            Some(Fields { trial: true, ..old })
        }
        // Pure and clockless: it only sets the flag a check would have set.
        (State::Probation, Event::Unlock) => (!old.unlocked).then_some(Fields {
            unlocked: true,
            ..old
        }),
        (State::Probation, Event::ReleaseTrial(round)) if round == current && old.trial => {
            Some(Fields {
                trial: false,
                ..old
            })
        }
        // Only the clock and the counters of silence: `connect` is never touched, and a word
        // with neither counter set is left as it is.
        (State::Healthy, Event::Progress(_)) => {
            (old.silent > 0 || old.check > 0).then_some(Fields {
                silent: 0,
                check: 0,
                ..old
            })
        }
        (State::Ejected | State::Probation, Event::Progress(picked_at)) => {
            let pre_ejection = picked_at < PickedAt::at(old.at);
            if old.connect_ejected && pre_ejection {
                None
            } else {
                Some(fields(State::Healthy, old.level, old.at))
            }
        }
        (State::Healthy, Event::ConnectFailed(_)) if old.connect < 2 => Some(Fields {
            connect: old.connect + 1,
            ..old
        }),
        (State::Healthy, Event::ConnectFailed(_)) => Some(eject(old, true)),
        (State::Healthy, Event::Failed(_)) => {
            let silent = last_progress.is_none_or(|last| t.saturating_sub(last) >= 3_000);
            silent.then(|| {
                if old.silent < 2 {
                    Fields {
                        silent: old.silent + 1,
                        ..old
                    }
                } else {
                    eject(old, false)
                }
            })
        }
        (State::Probation, Event::ConnectFailed(Some(round))) if round == current && old.trial => {
            Some(eject(old, true))
        }
        (State::Probation, Event::Failed(Some(round))) if round == current && old.trial => {
            Some(eject(old, old.connect_ejected))
        }
        (State::Healthy, Event::ConnectOk) if old.connect > 0 => Some(Fields { connect: 0, ..old }),
        // An `http` pass clears only `check`; in a probation it unlocks the trial, unless the check
        // began before the ejection that opened the round.
        (State::Healthy, Event::CheckPassed(_)) => {
            (old.check > 0).then_some(Fields { check: 0, ..old })
        }
        (State::Probation, Event::CheckPassed(picked_at) | Event::CheckInconclusive(picked_at))
            if picked_at >= PickedAt::at(old.at) =>
        {
            (!old.unlocked).then_some(Fields {
                unlocked: true,
                ..old
            })
        }
        // Counts toward `check` on a Healthy upstream whatever its `picked_at`; the failure
        // that completes the series sets the latch if it is a connect failure.
        (State::Healthy, Event::CheckFailed { .. }) if old.check < 2 => Some(Fields {
            check: old.check + 1,
            ..old
        }),
        (State::Healthy, Event::CheckFailed { connect, .. }) => Some(eject(old, connect)),
        // One failure of the round's own check is the failed proof; the latch is never cleared.
        (State::Probation, Event::CheckFailed { picked_at, connect })
            if picked_at >= PickedAt::at(old.at) =>
        {
            Some(eject(old, old.connect_ejected || connect))
        }
        _ => None,
    }
}

/// A reachable, normalized word: `at` is bounded far below its ceiling (2⁵⁰ ms is more than 35 000
/// years) and is 0 while the upstream was never ejected.
fn any_status() -> impl Strategy<Value = Status> {
    (
        0_usize..3,
        any::<bool>(),
        any::<bool>(),
        0_u8..=5,
        (0_u8..=2, 0_u8..=2, 0_u8..=2),
        any::<bool>(),
        0_u64..=(1 << 45),
    )
        .prop_map(
            |(state, unlocked, trial, level, (connect, silent, check), connect_ejected, at)| {
                let state = [State::Healthy, State::Ejected, State::Probation][state];
                let level = if state == State::Healthy {
                    level
                } else {
                    level.max(1)
                };
                Status::encode(Fields {
                    state,
                    unlocked,
                    trial,
                    level,
                    connect,
                    silent,
                    check,
                    connect_ejected,
                    at: if level == 0 { 0 } else { at },
                })
            },
        )
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(4096))]

    // `step` is the transition table, is pure, and only ever writes a normalized word.
    #[test]
    fn step_keeps_the_word_invariants(
        old in any_status(),
        kind in 0_u8..13,
        current_round in any::<bool>(),
        unlock in any::<bool>(),
        picked_kind in 0_u8..4,
        other_at in 0_u64..=(1 << 45),
        // Up to past the 50-bit ceiling, so the clamp of the clock is in the domain too.
        now in prop_oneof![0_u64..=(1 << 46), Just(AT_MAX), Just(u64::MAX)],
        // Around the 3 s threshold of silence, on both sides, and *never*.
        last_kind in 0_u8..6,
        last_random in 0_u64..=(1 << 46),
    ) {
        let current = old.round();
        let round = if current_round { current } else { ejected(1, other_at).round() };
        let picked_at = match picked_kind {
            0 => PickedAt::NEVER,
            1 => old.picked_at(),
            2 => PickedAt::at(other_at),
            _ => PickedAt::at(old.decode().at.saturating_sub(1)),
        };
        let event = match kind {
            0 => Event::Promote { unlock },
            1 => Event::TakeTrial,
            2 => Event::ReleaseTrial(round),
            3 => Event::Progress(picked_at),
            4 => Event::ConnectFailed(current_round.then_some(round)),
            5 => Event::ConnectOk,
            6 => Event::Failed(Some(round)),
            7 => Event::Failed(None),
            8 => Event::CheckPassed(picked_at),
            9 => Event::CheckFailed { picked_at, connect: false },
            10 => Event::CheckFailed { picked_at, connect: true },
            11 => Event::CheckInconclusive(picked_at),
            _ => Event::Unlock,
        };
        let clamped = now.min(AT_MAX);
        let last_progress = match last_kind {
            0 => None,
            1 => Some(clamped.saturating_sub(3_000)),
            2 => Some(clamped.saturating_sub(2_999)),
            3 => Some(clamped.saturating_sub(3_001)),
            4 => Some(clamped),
            _ => Some(last_random),
        };

        let new = at_with(old, event, now, last_progress);

        prop_assert_eq!(
            new.map(Status::decode),
            model(old.decode(), current, event, now, last_progress)
        );
        prop_assert_eq!(
            new,
            at_with(old, event, now, last_progress),
            "the same inputs give the same word"
        );
        if let Some(new) = new {
            prop_assert_ne!(new, old, "`Some` means the word changed");
            prop_assert_eq!(Status::encode(new.decode()), new, "the word is normalized");
            let (before, after) = (old.decode(), new.decode());
            if after.state == State::Healthy {
                prop_assert!(!after.connect_ejected, "entering Healthy clears the latch");
            }
            if after.state == State::Ejected && before.state != State::Ejected {
                prop_assert!(after.at <= AT_MAX);
                if before.level > 0 {
                    prop_assert!(after.at > before.at, "every ejection is marked after the last");
                    prop_assert_ne!(new.round(), old.round(), "a new ejection opens a new round");
                }
            }
            if before.state == State::Probation && after.state == State::Ejected {
                prop_assert!(
                    after.connect_ejected || !before.connect_ejected,
                    "a re-ejection from Probation never clears the latch"
                );
            }
        }
    }
}
