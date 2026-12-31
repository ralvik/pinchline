//! The log lines of the health word and of the mode: one per change of state and per crossing of
//! fail-static, each with its level, message and fields.

use super::{Capture, ENTERED, LEFT, QUICK, apply, apply_at, eject, mode, pool, upstream, within};
use crate::pool::Event;

#[test]
fn the_mode_is_logged_once_per_crossing() {
    within(QUICK, || {
        let (capture, _guard) = Capture::start();
        let pool = pool(2, 4, 0, "2s");
        let (first, second) = (upstream(&pool, 0), upstream(&pool, 1));

        eject(first);
        assert_eq!(
            mode(&pool),
            (1, 0),
            "one Healthy left: no crossing of the mode"
        );
        eject(second);
        assert_eq!(mode(&pool), (0, 1));
        assert!(pool.state.fail_static());
        apply_at(first, Event::Promote { unlock: true }, u64::MAX);
        let trial = apply(first, Event::TakeTrial).expect("the trial is free");
        apply(first, Event::ReleaseTrial(trial.round()));
        apply(first, Event::Progress(first.status().picked_at()));
        assert_eq!(mode(&pool), (1, 2));
        assert!(!pool.state.fail_static());
        apply(second, Event::Progress(second.status().picked_at()));
        assert_eq!(
            mode(&pool),
            (2, 2),
            "a second Healthy is no crossing of the mode"
        );

        let lines = capture.mode_lines();
        assert_eq!(lines.len(), 2, "one line in, one line out: {lines:?}");
        let expected = [
            (ENTERED, 1, "connect", second.config().identity().as_str()),
            (LEFT, 2, "progress", first.config().identity().as_str()),
        ];
        for (line, (name, seq, reason, upstream)) in lines.iter().zip(expected) {
            let fields = &line["fields"];
            assert_eq!(fields["event.name"], name, "{line}");
            assert_eq!(fields["pool.fail_static.seq"], seq, "{line}");
            assert_eq!(fields["pool.fail_static.reason"], reason, "{line}");
            assert_eq!(fields["pool.name"], "main", "{line}");
            assert_eq!(fields["upstream.id"], upstream, "{line}");
        }
    });
}

/// Ejects the only upstream of a new pool on connect failures, fails its first trial, then
/// restores it: every transition of the health word, and the pool in and out of fail-static.
fn eject_fail_the_trial_and_restore() {
    let pool = pool(1, 4, 0, "2s");
    let only = upstream(&pool, 0);
    eject(only);
    apply_at(only, Event::Promote { unlock: true }, u64::MAX);
    let trial = apply(only, Event::TakeTrial).expect("the trial is free");
    apply(only, Event::Failed(Some(trial.round()))).expect("the failed trial ejects");
    apply_at(only, Event::Promote { unlock: true }, u64::MAX);
    apply(only, Event::Progress(only.status().picked_at())).expect("progress restores Healthy");
}

// One line per change of state and per crossing of the mode, each naming the pool, the upstream and
// why; a counter that moves and a trial taken write none.
#[test]
fn every_transition_writes_one_line_with_its_reason() {
    within(QUICK, || {
        let (capture, _guard) = Capture::start();

        eject_fail_the_trial_and_restore();

        let lines: Vec<_> = capture
            .lines()
            .into_iter()
            .map(|line| line["fields"].clone())
            .collect();
        let expected = [
            ("upstream.ejected", Some(("connect", 5_000))),
            (ENTERED, None),
            ("upstream.probation.started", None),
            ("upstream.ejected", Some(("trial", 10_000))),
            ("upstream.probation.started", None),
            ("upstream.restored", None),
            (LEFT, None),
        ];
        let names: Vec<_> = lines.iter().map(|line| &line["event.name"]).collect();
        assert_eq!(
            names,
            expected.map(|(name, _)| name),
            "one line per transition, in order"
        );
        for (line, (name, ejection)) in lines.iter().zip(expected) {
            assert_eq!(line["pool.name"], "main", "{line}");
            assert_eq!(line["upstream.id"], "127.0.0.1:8001", "{line}");
            if let Some((reason, cooldown)) = ejection {
                assert_eq!(line["upstream.ejection.reason"], reason, "{line}");
                assert_eq!(line["upstream.ejection.cooldown_ms"], cooldown, "{line}");
            }
            match name {
                ENTERED => assert_eq!(line["pool.fail_static.reason"], "connect", "{line}"),
                LEFT => assert_eq!(line["pool.fail_static.reason"], "progress", "{line}"),
                _ => {}
            }
        }
    });
}

/// Every reachable change of state of the only upstream of a new pool: ejected on connects,
/// restored straight from Ejected, ejected again, a trial lost on a connect, then restored from
/// Probation.
fn every_reachable_transition() {
    let pool = pool(1, 4, 0, "2s");
    let only = upstream(&pool, 0);
    eject(only);
    apply(only, Event::Progress(only.status().picked_at()))
        .expect("progress restores an Ejected upstream");
    eject(only);
    apply_at(only, Event::Promote { unlock: true }, u64::MAX);
    let trial = apply(only, Event::TakeTrial).expect("the trial is free");
    apply(only, Event::ConnectFailed(Some(trial.round()))).expect("the lost trial ejects");
    apply_at(only, Event::Promote { unlock: true }, u64::MAX);
    apply(only, Event::Progress(only.status().picked_at())).expect("progress restores Healthy");
}

// Each line keeps its level, its message and exactly its fields, in every reachable case: a restore
// from Ejected as well as from Probation, and a trial lost on a connect.
#[test]
fn every_transition_line_has_its_level_message_and_fields() {
    within(QUICK, || {
        let (capture, _guard) = Capture::start();

        every_reachable_transition();

        let ejected = |reason: &str, cooldown: u64| {
            (
                "WARN",
                serde_json::json!({
                    "message": "upstream {upstream.id} of pool {pool.name} ejected \
                                ({upstream.ejection.reason})",
                    "event.name": "upstream.ejected",
                    "pool.name": "main",
                    "upstream.id": "127.0.0.1:8001",
                    "upstream.ejection.reason": reason,
                    "upstream.ejection.cooldown_ms": cooldown,
                }),
            )
        };
        let entered = |seq: u64| {
            (
                "WARN",
                serde_json::json!({
                    "message": "pool {pool.name} has no Healthy upstream and serves on every \
                                upstream",
                    "event.name": ENTERED,
                    "pool.name": "main",
                    "upstream.id": "127.0.0.1:8001",
                    "pool.fail_static.reason": "connect",
                    "pool.fail_static.seq": seq,
                }),
            )
        };
        let restored = (
            "INFO",
            serde_json::json!({
                "message": "upstream {upstream.id} of pool {pool.name} is Healthy again",
                "event.name": "upstream.restored",
                "pool.name": "main",
                "upstream.id": "127.0.0.1:8001",
            }),
        );
        let left = |seq: u64| {
            (
                "INFO",
                serde_json::json!({
                    "message": "pool {pool.name} has a Healthy upstream again",
                    "event.name": LEFT,
                    "pool.name": "main",
                    "upstream.id": "127.0.0.1:8001",
                    "pool.fail_static.reason": "progress",
                    "pool.fail_static.seq": seq,
                }),
            )
        };
        let probation = (
            "INFO",
            serde_json::json!({
                "message": "upstream {upstream.id} of pool {pool.name} in probation",
                "event.name": "upstream.probation.started",
                "pool.name": "main",
                "upstream.id": "127.0.0.1:8001",
            }),
        );
        let expected = vec![
            ejected("connect", 5_000),
            entered(1),
            restored.clone(),
            left(2),
            ejected("connect", 10_000),
            entered(3),
            probation.clone(),
            ejected("trial", 20_000),
            probation,
            restored,
            left(4),
        ];

        let lines: Vec<_> = capture
            .lines()
            .into_iter()
            .map(|line| {
                let level = line["level"].as_str().unwrap_or_default().to_owned();
                (level, line["fields"].clone())
            })
            .collect();
        let expected: Vec<_> = expected
            .into_iter()
            .map(|(level, fields)| (level.to_owned(), fields))
            .collect();
        assert_eq!(
            lines, expected,
            "one line per transition, exactly as written"
        );
    });
}
