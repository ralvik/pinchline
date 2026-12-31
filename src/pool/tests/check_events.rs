//! The check events of the transition table, on the pure `step` and with no clock apart from
//! `Clock::fixed`: what each of them does to a word of each state.
//!
//! The same table is checked against a model over every state in `health_word.rs`; here are the
//! rows a reader looks for by name.

use super::{healthy, probation, status};
use crate::pool::health::{Clock, Event, PickedAt, State, Status, step};

fn at(word: Status, event: Event) -> Option<Status> {
    step(word, event, &mut Clock::fixed(7_000), None)
}

fn failed(picked_at: PickedAt, connect: bool) -> Event {
    Event::CheckFailed { picked_at, connect }
}

#[test]
fn failed_checks_count_toward_check_and_the_third_ejects() {
    let one = at(healthy(0, 0, 0), failed(PickedAt::NEVER, false)).expect("counts");
    assert_eq!(one.decode().check, 1);
    assert_eq!(one.decode().silent, 0, "a check is not a silent failure");
    let two = at(one, failed(PickedAt::NEVER, false)).expect("counts");
    assert_eq!(two.decode().check, 2);

    let ejected = at(two, failed(PickedAt::NEVER, false)).expect("the third ejects");

    assert_eq!(ejected.decode().state, State::Ejected);
    assert_eq!(ejected.decode().at, 7_000);
    assert_eq!(
        ejected.decode().check,
        0,
        "counters live only while Healthy"
    );
}

#[test]
fn a_check_event_changes_nothing_in_the_wrong_state() {
    let ejected = status(State::Ejected, 1, 100);
    for event in [
        Event::CheckPassed(ejected.picked_at()),
        Event::CheckInconclusive(ejected.picked_at()),
        failed(ejected.picked_at(), true),
    ] {
        assert_eq!(at(ejected, event), None, "Ejected: {event:?}");
    }
    assert_eq!(
        at(healthy(0, 0, 0), Event::CheckInconclusive(PickedAt::NEVER)),
        None,
        "Healthy: an inconclusive check says nothing"
    );
    assert_eq!(
        at(healthy(0, 0, 0), Event::CheckPassed(PickedAt::NEVER)),
        None,
        "Healthy with nothing to clear: no write"
    );
}

#[test]
fn an_http_pass_in_probation_unlocks_without_restoring() {
    let locked = status(State::Probation, 1, 100);
    let locked = Status::encode(crate::pool::health::Fields {
        unlocked: false,
        ..locked.decode()
    });

    let unlocked = at(locked, Event::CheckPassed(locked.picked_at())).expect("unlocks");

    assert_eq!(unlocked.decode().state, State::Probation);
    assert!(unlocked.decode().unlocked);
    assert_eq!(
        at(unlocked, Event::CheckPassed(unlocked.picked_at())),
        None,
        "already unlocked: no write, no wake"
    );
    let inconclusive = at(locked, Event::CheckInconclusive(locked.picked_at())).expect("unlocks");
    assert_eq!(inconclusive, unlocked);
}

#[test]
fn one_failed_check_of_the_round_is_the_failed_proof() {
    let word = probation(2, 500, false);

    let ejected = at(word, failed(word.picked_at(), false)).expect("one failure is enough");

    assert_eq!(ejected.decode().state, State::Ejected);
    assert_eq!(
        ejected.decode().level,
        3,
        "an ejection like any other: the cooldown doubles"
    );
    assert_eq!(
        at(word, failed(PickedAt::at(499), false)),
        None,
        "a check taken 1 ms before the ejection does not decide the round"
    );
    assert!(at(word, failed(PickedAt::at(500), false)).is_some());
}
