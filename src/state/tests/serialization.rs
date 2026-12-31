//! `Reloader::apply` as the one entry point of a reload.
//!
//! Two handles share one registry and never interleave, the lines are written after the snapshot
//! is published, and every result is counted and logged in one place.

use std::io;
use std::sync::{Arc, Barrier, Mutex};

use super::{
    A, B, C, Held, TestResult, Z, config, current, instance, parse, pool, pool_state, reload,
    started, text_full, warning_text,
};
use crate::metrics::{Metrics, ReloadResult};
use crate::state::{Error, Reloader, Shared};
use crate::test_support::{Capture, bounded, subscribe};

/// How many reloads each thread of the race applies.
const ROUNDS: usize = 200;

// The lock spans from the load of `prev` to the store, so two handles of one server never
// interleave and `store` is enough. A handle that kept a registry of its own would not find the
// instances the other one left, and two loops that interleaved would reconcile one snapshot
// against the registry of another: the counts, which the last reload recomputes only for the
// pools it touches, would then disagree with the members.
#[test]
fn applies_from_two_handles_are_serialized() -> TestResult {
    bounded(|| async {
        // One registry: the move one handle makes is the one the other handle moves back.
        let reloader = started(&[("p", &[A, B]), ("q", &[C])]);
        let (first, second) = (reloader.clone(), reloader.clone());
        let before = current(&reloader);
        let old = instance(&before, B);
        reload(&first, &[("p", &[A]), ("q", &[C, B])])?;
        let held = Held::on(pool(&before, "p"), 1).await;
        assert!(Arc::ptr_eq(&held.upstream(B), &old));
        reload(&second, &[("p", &[A, B]), ("q", &[C])])?;
        assert!(
            Arc::ptr_eq(&instance(&current(&reloader), B), &old),
            "the second handle found the instance the first one left behind"
        );
        drop(held);

        // Two threads of reloads that add, remove and swap upstreams of one pool.
        let racing = started(&[("p", &[A, B, C]), ("q", &[Z])]);
        let barrier = Arc::new(Barrier::new(2));
        let threads: Vec<_> = [
            [
                config(&[("p", &[A, B, C]), ("q", &[Z])]),
                config(&[("p", &[A]), ("q", &[Z])]),
            ],
            [
                config(&[("p", &[A, B]), ("q", &[Z])]),
                config(&[("p", &[A, C]), ("q", &[Z])]),
            ],
        ]
        .into_iter()
        .map(|configs| {
            let (handle, barrier) = (racing.clone(), Arc::clone(&barrier));
            std::thread::spawn(move || {
                barrier.wait();
                for round in 0..ROUNDS {
                    handle
                        .apply(Ok(configs[round % 2].clone()))
                        .expect("a reload that moves nothing and changes no address is accepted");
                }
            })
        })
        .collect();
        for thread in threads {
            thread.join().expect("a reload thread does not panic");
        }

        // Whatever order they ended in, the pool's count equals its members: the gauge flips at the
        // last of them, not before and not after.
        let after = current(&racing);
        let members: Vec<u16> = pool(&after, "p")
            .upstreams()
            .iter()
            .map(|upstream| upstream.config().port())
            .collect();
        let state = pool_state(&after, "p");
        let mut held = Held::on(pool(&after, "p"), 4).await;
        for (index, port) in members.iter().enumerate() {
            held.eject(*port).await;
            assert_eq!(
                state.fail_static(),
                index + 1 == members.len(),
                "after ejecting {port} of {members:?}"
            );
        }
        Ok(())
    })
}

/// A writer that records, at each write, how many upstreams the published snapshot gives `p`.
struct Probe {
    seen: Arc<Mutex<Vec<usize>>>,
    shared: Arc<Shared>,
}

impl io::Write for Probe {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let snapshot = self.shared.snapshot.load_full();
        let members = pool(&snapshot, "p").upstreams().len();
        self.seen
            .lock()
            .expect("the probe lock is never held across a panic")
            .push(members);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

// `ArcSwap::store`, then the lines: a log never describes a snapshot that is not published.
// Every line the reload writes, the mode change included, is written when the
// snapshot already is the new one.
#[test]
fn reload_mode_lines_are_logged_after_the_snapshot_is_published() -> TestResult {
    bounded(|| async {
        let reloader = started(&[("p", &[A, B]), ("q", &[Z])]);
        let before = current(&reloader);
        let mut held = Held::on(pool(&before, "p"), 4).await;
        held.eject(B).await;
        let seen: Arc<Mutex<Vec<usize>>> = Arc::default();
        let shared = Arc::clone(reloader.shared());
        let writer = {
            let seen = Arc::clone(&seen);
            move || Probe {
                seen: Arc::clone(&seen),
                shared: Arc::clone(&shared),
            }
        };
        let subscriber = tracing_subscriber::fmt()
            .json()
            .with_writer(writer)
            .finish();
        let guard = subscribe(subscriber);

        // A leaves `p`, whose only member left, B, is Ejected: the reload enters fail-static.
        reload(&reloader, &[("p", &[B]), ("q", &[Z])])?;
        drop(guard);

        let seen = seen
            .lock()
            .expect("the probe lock is never held across a panic")
            .clone();
        assert!(
            seen.len() >= 2,
            "the reload writes the mode line and its own line: {seen:?}"
        );
        assert!(
            seen.iter().all(|members| *members == 1),
            "a line was written while the old snapshot (2 upstreams in `p`) was still published: \
             {seen:?}"
        );
        Ok(())
    })
}

// Each apply counts its result once, a refusal included, whatever the refusal is.
#[test]
fn apply_counts_the_result_of_each_reload() -> TestResult {
    let reloader = started(&[("p", &[A])]);
    let count = |result| reloader.shared().metrics.config_reloads(result);
    assert_eq!(
        (count(ReloadResult::Success), count(ReloadResult::Rejected)),
        (0, 0)
    );

    reload(&reloader, &[("p", &[A, B])])?;
    assert_eq!(
        (count(ReloadResult::Success), count(ReloadResult::Rejected)),
        (1, 0)
    );

    let unreadable = crate::config::Config::parse("not a configuration", &|_name: &str| None);
    assert!(matches!(reloader.apply(unreadable), Err(Error::Config(_))));
    let moved = text_full("127.0.0.1:18002", "", &[("p", &[A])], "");
    assert!(matches!(
        reloader.apply(Ok(parse(&moved))),
        Err(Error::NotReloadable { .. })
    ));
    assert_eq!(
        (count(ReloadResult::Success), count(ReloadResult::Rejected)),
        (1, 2)
    );
    Ok(())
}

// The outcome and the load warnings are written in one place, after the store: the
// warnings and then `config.reload.completed` for an applied file; `config.reload.rejected`, which
// names the key and never the value, for a refused one.
#[test]
fn reload_logs_the_outcome_and_the_load_warnings() -> TestResult {
    let (capture, _guard) = Capture::start();
    let reloader = Reloader::new(&parse(&warning_text()), Metrics::new());

    reloader.apply(Ok(parse(&warning_text())))?;
    let applied = capture.event_names();
    assert_eq!(
        applied,
        ["config.load.warning", "config.reload.completed"],
        "the warning of the file, then the result"
    );

    let moved = warning_text().replace("127.0.0.1:0", "127.0.0.1:18777");
    assert!(reloader.apply(Ok(parse(&moved))).is_err());
    let lines = capture.lines();
    let rejected = lines
        .iter()
        .find(|line| line["fields"]["event.name"] == "config.reload.rejected")
        .expect("the refusal is logged");
    assert_eq!(rejected["level"], "WARN", "{rejected}");
    let text = rejected.to_string();
    assert!(text.contains("listen_addr"), "it names the key: {text}");
    assert!(!text.contains("18777"), "and never the value: {text}");
    assert_eq!(
        capture
            .event_names()
            .iter()
            .filter(|name| *name == "config.reload.completed")
            .count(),
        1,
        "a refused file is not a completed reload"
    );
    Ok(())
}
