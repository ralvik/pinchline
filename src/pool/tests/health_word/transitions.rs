//! The transition table of the health word: cooldown, rounds, the trial token, the connect latch,
//! the failure counters and the clock, one event at a time through `step`.

use tokio::time::Instant;

use super::super::{healthy, probation};
use super::{
    COOLDOWNS, PRE_EJECTION, PROMOTE, TEN_MINUTES, at, at_with, ejected, fields, latched,
    progress_after,
};
use crate::pool::health::{AT_MAX, Clock, Event, Fields, PickedAt, Round, State, Status, step};
use crate::pool::{Reason, ejection_reason};

#[test]
fn promotion_waits_for_the_full_cooldown_to_the_millisecond() {
    for (level, cooldown) in (1..=5).zip(COOLDOWNS) {
        let word = ejected(level, 1_000);

        assert_eq!(
            at(word, PROMOTE, 1_000 + cooldown - 1),
            None,
            "level {level}: one millisecond early"
        );
        let promoted = at(word, PROMOTE, 1_000 + cooldown)
            .unwrap_or_else(|| panic!("level {level}: promoted at exactly {cooldown} ms"));
        assert_eq!(
            promoted.decode(),
            Fields {
                unlocked: true,
                ..fields(State::Probation, level, 1_000)
            },
            "level {level}: promotion keeps the level and the time, and unlocks the trial"
        );
    }
}

#[test]
fn cooldown_steps_are_5_10_20_40_60_seconds() {
    let mut word =
        at(healthy(0, 2, 0), Event::ConnectFailed(None), 0).expect("the third failure ejects");
    let mut now = 0;
    for (ejection, cooldown) in [5_000, 10_000, 20_000, 40_000, 60_000, 60_000]
        .into_iter()
        .enumerate()
    {
        assert_eq!(
            at(word, PROMOTE, now + cooldown - 1),
            None,
            "ejection {ejection}: still ejected 1 ms before {cooldown} ms"
        );
        let promoted = at(word, PROMOTE, now + cooldown)
            .unwrap_or_else(|| panic!("ejection {ejection}: promoted after {cooldown} ms"));
        let trial = at(promoted, Event::TakeTrial, now + cooldown).expect("the trial is free");
        now += cooldown;
        word = at(trial, Event::Failed(Some(trial.round())), now).expect("a failed trial ejects");
        let expected = u8::try_from(ejection + 2).expect("small").min(5);
        // The first ejection was a connect one: every re-ejection inherits its latch.
        assert_eq!(word.decode(), latched(State::Ejected, expected, now));
    }
}

#[test]
fn cooldown_returns_to_five_seconds_after_exactly_ten_minutes() {
    let word = healthy(3, 2, 1_000);

    let fresh = at(word, Event::ConnectFailed(None), 1_000 + TEN_MINUTES)
        .expect("the third failure ejects");
    assert_eq!(
        fresh.decode(),
        latched(State::Ejected, 1, 1_000 + TEN_MINUTES)
    );
    let recent = at(word, Event::ConnectFailed(None), 1_000 + TEN_MINUTES - 1)
        .expect("the third failure ejects");
    assert_eq!(
        recent.decode(),
        latched(State::Ejected, 4, 1_000 + TEN_MINUTES - 1)
    );

    // The same rule for a failed trial, which is an ejection like any other.
    let trial = probation(3, 1_000, true);
    let fresh = at(
        trial,
        Event::Failed(Some(trial.round())),
        1_000 + TEN_MINUTES,
    )
    .expect("a failed trial ejects");
    assert_eq!(fresh.decode().level, 1);
    let recent = at(
        trial,
        Event::Failed(Some(trial.round())),
        1_000 + TEN_MINUTES - 1,
    )
    .expect("a failed trial ejects");
    assert_eq!(recent.decode().level, 4);
}

#[test]
fn a_stale_clock_never_promotes_a_newer_ejection() {
    // A clock read before a re-ejection at 20 s: past the 5 s cooldown of the ejection at 10 s,
    // but before the newer one.
    let newer = ejected(2, 20_000);

    for stale in [0, 15_000, 19_999, 20_000, 29_999] {
        assert_eq!(
            at(newer, PROMOTE, stale),
            None,
            "a clock at {stale} ms must not promote an ejection at 20 s with a 10 s cooldown"
        );
    }
    assert!(at(newer, PROMOTE, 30_000).is_some());
}

#[test]
fn same_millisecond_ejections_open_distinct_rounds() {
    let first = at(healthy(0, 2, 0), Event::ConnectFailed(None), 7_000).expect("ejects");
    let back = at(first, progress_after(first), 7_000).expect("progress restores Healthy");
    let back = at(back, Event::ConnectFailed(None), 7_000).expect("counts");
    let back = at(back, Event::ConnectFailed(None), 7_000).expect("counts");

    let second = at(back, Event::ConnectFailed(None), 7_000).expect("ejects again");

    assert_eq!(second.decode(), latched(State::Ejected, 2, 7_001));
    assert_ne!(first.round(), second.round());

    // A verdict carrying the first round finds a trial of the second and changes nothing.
    let promoted = at(second, PROMOTE, 17_001).expect("promoted after 10 s");
    let trial = at(promoted, Event::TakeTrial, 17_001).expect("the trial is free");
    assert_eq!(at(trial, Event::Failed(Some(first.round())), 17_001), None);
    assert_eq!(at(trial, Event::ReleaseTrial(first.round()), 17_001), None);
}

#[test]
fn first_ejection_at_time_zero_is_an_ejection() {
    let word = at(healthy(0, 2, 0), Event::ConnectFailed(None), 0)
        .expect("the third failure at time zero ejects");

    assert_eq!(word.decode(), latched(State::Ejected, 1, 0));
    assert_eq!(word.round().0.get(), 1);
    assert_eq!(at(word, PROMOTE, 4_999), None);
    let promoted = at(word, PROMOTE, 5_000).expect("promoted after 5 s");

    // An ejection at time zero is a real one: the next ejection doubles the cooldown.
    let trial = at(promoted, Event::TakeTrial, 5_000).expect("the trial is free");
    let again = at(trial, Event::Failed(Some(trial.round())), 5_000).expect("ejects");
    assert_eq!(again.decode(), latched(State::Ejected, 2, 5_000));
}

#[test]
fn trial_token_exists_only_in_probation() {
    for word in [healthy(0, 0, 0), healthy(2, 1, 500), ejected(1, 500)] {
        assert_eq!(
            at(word, Event::TakeTrial, 10_000_000),
            None,
            "{:?} has no trial",
            word.decode()
        );
    }
    for state in [State::Healthy, State::Ejected] {
        let flagged = Status::encode(Fields {
            unlocked: true,
            trial: true,
            ..fields(state, 1, 500)
        });
        assert!(!flagged.decode().trial && !flagged.decode().unlocked);
    }

    let free = probation(1, 500, false);
    let taken = at(free, Event::TakeTrial, 500).expect("the trial is free");
    assert!(taken.decode().trial);
    assert_eq!(
        at(taken, Event::TakeTrial, 500),
        None,
        "one token per round"
    );
}

#[test]
fn progress_clears_the_trial_token() {
    let trial = probation(2, 500, true);

    let restored = at(trial, PRE_EJECTION, 9_000)
        .expect("without the latch any slot's progress restores Healthy");

    assert_eq!(restored.decode(), fields(State::Healthy, 2, 500));
    assert_eq!(
        at(restored, Event::ReleaseTrial(trial.round()), 9_000),
        None
    );
    assert_eq!(at(restored, Event::TakeTrial, 9_000), None);

    let ejected_restored = at(ejected(3, 500), PRE_EJECTION, 600).expect("restores");
    assert_eq!(ejected_restored.decode(), fields(State::Healthy, 3, 500));
}

/// A probation of round 2 with its trial taken, and the round of the trial before it.
fn second_round() -> (Round, Status) {
    let first = probation(1, 1_000, true);
    let ejected = at(first, Event::Failed(Some(first.round())), 6_000).expect("ejects");
    let promoted = at(ejected, PROMOTE, 16_000).expect("promoted after 10 s");
    let trial = at(promoted, Event::TakeTrial, 16_000).expect("the trial is free");
    assert_ne!(first.round(), trial.round());
    (first.round(), trial)
}

#[test]
fn a_verdict_from_an_earlier_round_changes_nothing() {
    let (earlier, trial) = second_round();

    assert_eq!(at(trial, Event::Failed(Some(earlier)), 20_000), None);
    assert_eq!(at(trial, Event::ConnectFailed(Some(earlier)), 20_000), None);

    let failed = at(trial, Event::Failed(Some(trial.round())), 20_000).expect("current verdict");
    assert_eq!(failed.decode().state, State::Ejected);
    let failed = at(trial, Event::ConnectFailed(Some(trial.round())), 20_000)
        .expect("a remote connect failure of the trial is its verdict");
    assert_eq!(failed.decode().state, State::Ejected);
}

#[test]
fn a_release_from_an_earlier_round_keeps_the_current_trial() {
    let (earlier, trial) = second_round();

    assert_eq!(at(trial, Event::ReleaseTrial(earlier), 20_000), None);

    let released = at(trial, Event::ReleaseTrial(trial.round()), 20_000).expect("releases");
    assert_eq!(
        released.decode(),
        Fields {
            trial: false,
            ..trial.decode()
        }
    );
    assert_eq!(
        at(released, Event::ReleaseTrial(trial.round()), 20_000),
        None
    );
}

#[test]
fn locked_probation_offers_no_trial() {
    let locked = Status::encode(fields(State::Probation, 1, 500));
    assert!(!locked.decode().unlocked);

    assert_eq!(at(locked, Event::TakeTrial, 10_000), None);
    assert!(at(probation(1, 500, false), Event::TakeTrial, 10_000).is_some());
}

#[test]
fn connect_failures_count_only_while_healthy() {
    let one = at(healthy(0, 0, 0), Event::ConnectFailed(None), 100).expect("counts");
    assert_eq!(one, healthy(0, 1, 0));
    let two = at(one, Event::ConnectFailed(None), 100).expect("counts");
    assert_eq!(two, healthy(0, 2, 0));
    let three = at(two, Event::ConnectFailed(None), 100).expect("the third ejects");
    assert_eq!(three.decode(), latched(State::Ejected, 1, 100));

    for event in [
        Event::ConnectFailed(None),
        Event::ConnectFailed(Some(three.round())),
    ] {
        assert_eq!(at(three, event, 200), None, "Ejected: {event:?}");
        assert_eq!(
            at(probation(1, 100, false), event, 200),
            None,
            "Probation without a trial: {event:?}"
        );
    }
}

#[test]
fn a_non_trial_failure_in_probation_changes_nothing() {
    let taken = probation(1, 100, true);
    let free = probation(1, 100, false);

    assert_eq!(at(taken, Event::ConnectFailed(None), 9_000), None);
    assert_eq!(at(taken, Event::Failed(None), 9_000), None);
    assert_eq!(
        at(free, Event::ConnectFailed(Some(free.round())), 9_000),
        None
    );
    assert_eq!(at(free, Event::Failed(Some(free.round())), 9_000), None);
}

// The failure of a trial of an earlier round, arriving on an upstream that is Healthy again, counts
// like any other failure, as silent.
#[test]
fn a_stale_trial_failure_on_a_healthy_word_counts_as_silent() {
    let stale = probation(1, 100, true).round();

    let counted = at(healthy(1, 0, 100), Event::Failed(Some(stale)), 9_000)
        .expect("a failure of a Healthy upstream with no progress for 3 s counts");

    assert_eq!(
        counted.decode(),
        Fields {
            silent: 1,
            ..fields(State::Healthy, 1, 100)
        }
    );
}

#[test]
fn connect_success_resets_the_series() {
    assert_eq!(
        at(healthy(1, 2, 500), Event::ConnectOk, 900),
        Some(healthy(1, 0, 500))
    );
    assert_eq!(
        at(healthy(0, 0, 0), Event::ConnectOk, 900),
        None,
        "nothing to reset"
    );
    assert_eq!(at(ejected(1, 500), Event::ConnectOk, 900), None);
    assert_eq!(at(probation(1, 500, true), Event::ConnectOk, 900), None);

    // After the reset, two more failures do not eject.
    let word = at(healthy(1, 2, 500), Event::ConnectOk, 900).expect("resets");
    let word = at(word, Event::ConnectFailed(None), 900).expect("counts");
    let word = at(word, Event::ConnectFailed(None), 900).expect("counts");
    assert_eq!(word, healthy(1, 2, 500));
}

#[test]
fn time_saturates_without_overflow() {
    assert_eq!(Clock::fixed(u64::MAX).now(), AT_MAX);
    assert_eq!(Clock::fixed(AT_MAX + 1).now(), AT_MAX);
    assert_eq!(Clock::fixed(AT_MAX).now(), AT_MAX);

    let first = at(healthy(0, 2, 0), Event::ConnectFailed(None), u64::MAX).expect("ejects");
    assert_eq!(first.decode(), latched(State::Ejected, 1, AT_MAX));
    assert_eq!(first.round().0.get(), AT_MAX + 1);
    assert_eq!(at(first, PROMOTE, u64::MAX), None, "no time has passed");

    let back = at(first, progress_after(first), u64::MAX).expect("restores");
    let back = at(back, Event::ConnectFailed(None), u64::MAX).expect("counts");
    let back = at(back, Event::ConnectFailed(None), u64::MAX).expect("counts");
    let again = at(back, Event::ConnectFailed(None), u64::MAX).expect("ejects");
    assert_eq!(again.decode(), latched(State::Ejected, 2, AT_MAX));

    let trial = probation(5, AT_MAX, true);
    let failed = at(trial, Event::Failed(Some(trial.round())), u64::MAX).expect("ejects");
    assert_eq!(failed.decode(), fields(State::Ejected, 5, AT_MAX));
}

#[test]
fn a_stale_clock_on_reejection_still_doubles_the_cooldown() {
    // A clock read before the ejection at 20 s that the word now records.
    let trial = probation(2, 20_000, true);
    let failed = at(trial, Event::Failed(Some(trial.round())), 10_000).expect("ejects");
    assert_eq!(
        failed.decode(),
        fields(State::Ejected, 3, 20_001),
        "level + 1, never back to 1; marked after the previous ejection"
    );

    let capped = at(healthy(5, 2, 20_000), Event::ConnectFailed(None), 0).expect("ejects");
    assert_eq!(capped.decode(), latched(State::Ejected, 5, 20_001));

    let doubled = at(healthy(1, 2, 20_000), Event::ConnectFailed(None), 0).expect("ejects");
    assert_eq!(doubled.decode(), latched(State::Ejected, 2, 20_001));
}

// A `Slot` captures `picked_at` from the word it saw, not from a clock, so events of one
// millisecond stay strictly ordered.
#[test]
fn picked_at_orders_never_before_every_ejection_time() {
    assert!(
        PickedAt::NEVER < PickedAt::at(0),
        "*never* comes before 0 ms"
    );
    assert!(PickedAt::at(0) < PickedAt::at(1));
    assert_eq!(
        PickedAt::at(u64::MAX),
        PickedAt::at(AT_MAX),
        "a time saturates at the ceiling of `at`, with no overflow"
    );
    assert!(PickedAt::at(AT_MAX - 1) < PickedAt::at(AT_MAX));

    assert_eq!(
        Status(0).picked_at(),
        PickedAt::NEVER,
        "a word of level 0 was never ejected"
    );
    assert_eq!(healthy(0, 2, 0).picked_at(), PickedAt::NEVER);
    assert_eq!(ejected(1, 0).picked_at(), PickedAt::at(0));
    assert_eq!(ejected(3, 500).picked_at(), PickedAt::at(500));
    assert_eq!(probation(2, 700, true).picked_at(), PickedAt::at(700));
    assert_eq!(
        healthy(1, 0, 500).picked_at(),
        PickedAt::at(500),
        "a recovered upstream still names the ejection it came from"
    );
    assert!(
        PickedAt::NEVER < ejected(1, 0).picked_at(),
        "a slot taken before the first ejection is earlier than one taken after it, even at 0 ms"
    );
}

// From Healthy to Ejected, every trigger sets or leaves the latch by its own failure.
#[test]
fn a_connect_reejection_sets_the_latch_after_another_cause() {
    // Three silent failures eject for `no_progress`, which leaves the latch clear.
    let one = at(healthy(0, 0, 0), Event::Failed(None), 1_000).expect("silence counts");
    let two = at(one, Event::Failed(None), 1_000).expect("silence counts");
    let ejected = at(two, Event::Failed(None), 1_000).expect("the third ejects");
    assert_eq!(ejected.decode(), fields(State::Ejected, 1, 1_000));
    assert!(!ejected.decode().connect_ejected);

    // The promotion keeps what the ejection set.
    let promoted = at(ejected, PROMOTE, 6_000).expect("promoted after 5 s");
    assert!(!promoted.decode().connect_ejected);
    let trial = at(promoted, Event::TakeTrial, 6_000).expect("the trial is free");

    // A trial that cannot connect re-ejects with the latch set.
    let relatched = at(trial, Event::ConnectFailed(Some(trial.round())), 6_000)
        .expect("a remote connect failure of the trial is its verdict");
    assert_eq!(relatched.decode(), latched(State::Ejected, 2, 6_000));

    // The latch survives the promotion and any later re-ejection, whatever its cause.
    let promoted = at(relatched, PROMOTE, 16_000).expect("promoted after 10 s");
    assert!(promoted.decode().connect_ejected, "Ejected → Probation");
    let trial = at(promoted, Event::TakeTrial, 16_000).expect("the trial is free");
    let again = at(trial, Event::Failed(Some(trial.round())), 16_000).expect("ejects");
    assert_eq!(
        again.decode(),
        latched(State::Ejected, 3, 16_000),
        "a failed trial for another reason keeps the latch"
    );

    // Only a Healthy upstream drops it.
    let promoted = at(again, PROMOTE, 36_000).expect("promoted after 20 s");
    let healthy_again = at(promoted, progress_after(promoted), 36_000).expect("restores");
    assert_eq!(healthy_again.decode(), fields(State::Healthy, 3, 16_000));

    // The other way round: a trial that fails for another reason does not invent the latch.
    let promoted = at(ejected, PROMOTE, 6_000).expect("promoted");
    let trial = at(promoted, Event::TakeTrial, 6_000).expect("the trial is free");
    let plain = at(trial, Event::Failed(Some(trial.round())), 6_000).expect("ejects");
    assert!(!plain.decode().connect_ejected);

    // A connect ejection straight from Healthy sets it.
    let connect = at(healthy(0, 2, 0), Event::ConnectFailed(None), 0).expect("ejects");
    assert!(connect.decode().connect_ejected);

    // A check that ejected for another reason leaves it clear (a canary that timed out after
    // connecting), and a later check that cannot connect sets it.
    let timed_out = Event::CheckFailed {
        picked_at: PickedAt::NEVER,
        connect: false,
    };
    let one = at(healthy(0, 0, 0), timed_out, 1_000).expect("a failed check counts");
    let two = at(one, timed_out, 1_000).expect("a failed check counts");
    let by_check = at(two, timed_out, 1_000).expect("the third failed check ejects");
    assert_eq!(by_check.decode(), fields(State::Ejected, 1, 1_000));
    let promoted = at(by_check, PROMOTE, 6_000).expect("promoted after 5 s");
    let unreachable = Event::CheckFailed {
        picked_at: promoted.picked_at(),
        connect: true,
    };
    let relatched = at(promoted, unreachable, 6_000)
        .expect("a check that cannot connect fails the proof of the round");
    assert_eq!(relatched.decode(), latched(State::Ejected, 2, 6_000));

    // Straight from Healthy, the failure that completes the series decides.
    let one = at(healthy(0, 0, 0), timed_out, 1_000).expect("counts");
    let two = at(one, unreachable_never(), 1_000).expect("counts");
    let by_connect = at(two, unreachable_never(), 1_000).expect("the third ejects");
    assert_eq!(by_connect.decode(), latched(State::Ejected, 1, 1_000));
    let one = at(healthy(0, 0, 0), unreachable_never(), 1_000).expect("counts");
    let two = at(one, unreachable_never(), 1_000).expect("counts");
    let by_timeout = at(two, timed_out, 1_000).expect("the third ejects");
    assert_eq!(
        by_timeout.decode(),
        fields(State::Ejected, 1, 1_000),
        "the triggering failure is the third one, and it connected"
    );
}

/// A check taken before any ejection that could not connect.
fn unreachable_never() -> Event {
    Event::CheckFailed {
        picked_at: PickedAt::NEVER,
        connect: true,
    }
}

// While `connect_ejected` is set, only a slot taken at or after the ejection restores.
#[test]
fn the_latch_blocks_only_progress_picked_before_the_ejection() {
    let ejected = at(healthy(0, 2, 0), Event::ConnectFailed(None), 9_000).expect("ejects");
    let promoted = at(ejected, PROMOTE, 14_000).expect("promoted");
    let trial = at(promoted, Event::TakeTrial, 14_000).expect("the trial is free");

    for (what, word) in [
        ("Ejected", ejected),
        ("Probation", promoted),
        ("Probation with the trial", trial),
    ] {
        assert_eq!(
            at(word, PRE_EJECTION, 15_000),
            None,
            "{what}: never ejected"
        );
        assert_eq!(
            at(word, Event::Progress(PickedAt::at(8_999)), 15_000),
            None,
            "{what}: picked 1 ms before the ejection"
        );
        let restored = at(word, Event::Progress(PickedAt::at(9_000)), 15_000)
            .unwrap_or_else(|| panic!("{what}: picked at the ejection restores"));
        assert_eq!(
            restored.decode(),
            fields(State::Healthy, 1, 9_000),
            "{what}"
        );
        assert!(
            at(word, Event::Progress(PickedAt::at(9_001)), 15_000).is_some(),
            "{what}: picked after the ejection restores"
        );
    }

    // Without the latch the same words restore on any slot's progress, `PickedAt::NEVER` included.
    let plain_ejected = Status::encode(Fields {
        connect_ejected: false,
        ..ejected.decode()
    });
    assert!(at(plain_ejected, PRE_EJECTION, 15_000).is_some());
}

#[test]
fn promotion_keeps_the_trial_locked_in_http_and_generate() {
    for level in 1..=5_u8 {
        let word = ejected(level, 1_000);
        let cooldown = COOLDOWNS[usize::from(level) - 1];

        let promoted = at(word, Event::Promote { unlock: false }, 1_000 + cooldown)
            .unwrap_or_else(|| panic!("level {level}: promoted after {cooldown} ms"));

        assert_eq!(
            promoted.decode(),
            fields(State::Probation, level, 1_000),
            "level {level}: Probation with the trial still locked"
        );
        assert_eq!(
            at(promoted, Event::TakeTrial, 1_000 + cooldown),
            None,
            "level {level}: a locked trial cannot be taken"
        );
        assert!(!promoted.has_free_trial(), "level {level}: not eligible");
        assert_eq!(
            at(word, Event::Promote { unlock: false }, 1_000 + cooldown - 1),
            None,
            "level {level}: the cooldown still counts"
        );
    }
}

#[test]
fn promotion_unlocks_the_trial_at_once_in_off() {
    let word = ejected(2, 1_000);

    let promoted = at(word, Event::Promote { unlock: true }, 11_000).expect("promoted");

    assert_eq!(
        promoted.decode(),
        Fields {
            unlocked: true,
            ..fields(State::Probation, 2, 1_000)
        }
    );
    assert!(promoted.has_free_trial());
    assert!(at(promoted, Event::TakeTrial, 11_000).is_some());
}

// `Progress` on a Healthy word clears the counters of silence and of checks, never `connect`, and
// writes nothing when there is nothing to clear.
#[test]
fn progress_on_healthy_clears_silent_and_check_without_touching_connect() {
    let counted = Status::encode(Fields {
        connect: 2,
        silent: 2,
        check: 1,
        ..fields(State::Healthy, 3, 500)
    });

    let cleared = at(counted, PRE_EJECTION, 9_000).expect("silence and checks are cleared");

    assert_eq!(
        cleared.decode(),
        Fields {
            connect: 2,
            ..fields(State::Healthy, 3, 500)
        },
        "`connect` stays, as do the level and the time"
    );
    for (silent, check) in [(1, 0), (0, 1), (2, 2)] {
        let word = Status::encode(Fields {
            silent,
            check,
            ..fields(State::Healthy, 0, 0)
        });
        let cleared = at(word, PRE_EJECTION, 0).expect("one counter is enough to write");
        assert_eq!(
            cleared.decode(),
            fields(State::Healthy, 0, 0),
            "{silent}/{check}"
        );
    }

    for word in [
        Status(0),
        healthy(0, 1, 0),
        healthy(0, 2, 0),
        healthy(2, 2, 500),
    ] {
        assert_eq!(
            at(word, PRE_EJECTION, 9_000),
            None,
            "{:?}: nothing to clear, so the steady state writes nothing",
            word.decode()
        );
        assert_eq!(at(word, progress_after(word), 9_000), None);
    }

    let mut clock = Clock {
        base: Instant::now(),
        now: None,
    };
    let cleared = step(counted, PRE_EJECTION, &mut clock, None).expect("cleared");
    assert_eq!(cleared.decode().silent, 0);
    assert_eq!(clock.now, None, "progress reads no clock");
}

// A failure counts as silent only when the upstream made no progress for at least 3 s, and the
// bound is inclusive.
#[test]
fn a_failure_counts_only_after_three_seconds_without_progress() {
    let word = healthy(0, 0, 0);

    assert_eq!(
        at_with(word, Event::Failed(None), 12_999, Some(10_000)),
        None,
        "2 999 ms of silence is progress too recent"
    );
    let counted = at_with(word, Event::Failed(None), 13_000, Some(10_000))
        .expect("exactly 3 000 ms of silence counts");
    assert_eq!(counted.decode().silent, 1);
    assert!(at_with(word, Event::Failed(None), 13_001, Some(10_000)).is_some());
    assert!(
        at_with(word, Event::Failed(None), 0, None).is_some(),
        "*never* is silence of unbounded length"
    );
    assert_eq!(
        at_with(word, Event::Failed(None), 5_000, Some(9_000)),
        None,
        "a clock before the last progress is no silence, and does not underflow"
    );

    // The third counted failure ejects, with no latch; an uncounted one in between changes
    // nothing, neither resetting nor advancing the series.
    let two = Status::encode(Fields {
        silent: 2,
        ..fields(State::Healthy, 0, 0)
    });
    assert_eq!(
        at_with(two, Event::Failed(None), 11_000, Some(10_000)),
        None
    );
    let ejected = at_with(two, Event::Failed(None), 13_000, Some(10_000))
        .expect("the third silent failure ejects");
    assert_eq!(ejected.decode(), fields(State::Ejected, 1, 13_000));
}

// The clock is read at most once per transition, and only by the branches that need the time.
#[test]
fn a_failure_reads_the_clock_only_when_it_needs_the_time() {
    let fresh = || Clock {
        base: Instant::now(),
        now: None,
    };
    let silent = |count: u8| {
        Status::encode(Fields {
            silent: count,
            ..fields(State::Healthy, 0, 0)
        })
    };

    for count in [0, 1] {
        let mut clock = fresh();
        let counted = step(silent(count), Event::Failed(None), &mut clock, None)
            .expect("*never* counts without asking the time");
        assert_eq!(counted.decode().silent, count + 1);
        assert_eq!(clock.now, None, "silent {count}: *never* needs no clock");
    }

    let mut clock = fresh();
    let ejected = step(silent(2), Event::Failed(None), &mut clock, None);
    assert!(ejected.is_some_and(|word| word.decode().state == State::Ejected));
    assert!(clock.now.is_some(), "an ejection is marked with the time");

    let mut clock = fresh();
    let _ = step(silent(0), Event::Failed(None), &mut clock, Some(10));
    assert!(
        clock.now.is_some(),
        "a known last progress is compared with the time"
    );
}

// The reason of an ejection comes from the state before it and the event, so a verdict of an old
// trial arriving on a recovered upstream takes the reason of its trigger.
#[test]
fn ejection_reason_follows_the_state_before_the_event() {
    let round = probation(1, 100, true).round();

    for event in [
        Event::ConnectFailed(None),
        Event::ConnectFailed(Some(round)),
    ] {
        assert_eq!(
            ejection_reason(State::Healthy, event),
            Reason::Connect,
            "{event:?}"
        );
        assert_eq!(
            ejection_reason(State::Probation, event),
            Reason::Trial,
            "{event:?}"
        );
    }
    // A failed check is recorded as `check` out of both states.
    for connect in [false, true] {
        let event = Event::CheckFailed {
            picked_at: PickedAt::NEVER,
            connect,
        };
        for before in [State::Healthy, State::Probation] {
            assert_eq!(ejection_reason(before, event), Reason::Check, "{before:?}");
        }
    }
    for event in [Event::Failed(None), Event::Failed(Some(round))] {
        assert_eq!(
            ejection_reason(State::Healthy, event),
            Reason::NoProgress,
            "{event:?}"
        );
        assert_eq!(
            ejection_reason(State::Probation, event),
            Reason::Trial,
            "{event:?}"
        );
    }
}

// `Event::Unlock` frees the trial of a probation that a promotion left locked, and changes nothing
// else, in any state, at any time: it is the event a tick of an `off` pool applies after a reload
// to `off`, with no clock and no payload.
#[test]
fn unlock_frees_only_a_locked_probation_trial() {
    let mut locked_probations = 0;
    for state in [State::Healthy, State::Ejected, State::Probation] {
        for level in [0, 1, 3, 5] {
            for (unlocked, trial) in [(false, false), (true, false), (false, true), (true, true)] {
                for connect_ejected in [false, true] {
                    let word = Status::encode(Fields {
                        unlocked,
                        trial,
                        connect: 1,
                        silent: 2,
                        check: 1,
                        connect_ejected,
                        ..fields(state, level, 7_000)
                    });
                    let old = word.decode();
                    let locked_probation = old.state == State::Probation && !old.unlocked;
                    // Neither the time nor the silence it is given may matter.
                    for (now, last_progress) in [
                        (0, None),
                        (7_000, Some(7_000)),
                        (u64::MAX, Some(0)),
                        (AT_MAX, None),
                    ] {
                        let new = at_with(word, Event::Unlock, now, last_progress);
                        if locked_probation {
                            assert_eq!(
                                new.map(Status::decode),
                                Some(Fields {
                                    unlocked: true,
                                    ..old
                                }),
                                "{old:?} at {now}: only `unlocked` changes"
                            );
                        } else {
                            assert_eq!(new, None, "{old:?} at {now}: nothing to unlock");
                        }
                    }
                    if locked_probation {
                        locked_probations += 1;
                        let unlocked_word = at(word, Event::Unlock, 0).expect("unlocks");
                        assert_eq!(
                            at(unlocked_word, Event::Unlock, 0),
                            None,
                            "{old:?}: a second unlock changes nothing"
                        );
                    }
                }
            }
        }
    }
    assert!(locked_probations > 0, "the table reached the case it tests");

    // The trial token and the round are the ones the promotion left: only the flag moves.
    let promoted = at(ejected(2, 500), Event::Promote { unlock: false }, 10_500)
        .expect("promoted after 10 s, locked");
    assert!(!promoted.decode().unlocked);
    let unlocked = at(promoted, Event::Unlock, 10_500).expect("unlocks");
    assert_eq!(unlocked.round(), promoted.round());
    assert!(unlocked.has_free_trial(), "eligible, with its token free");
    assert!(at(unlocked, Event::TakeTrial, 10_500).is_some());
}
