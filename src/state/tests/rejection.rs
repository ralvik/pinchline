//! Reloads that are refused.
//!
//! A refusal leaves every snapshot, flag, count and registry entry as it was, and the keys that
//! cannot change are compared as they are configured.

use std::sync::Arc;

use super::{
    A, B, C, D, E, Held, TestResult, config, current, instance, mode_seqs, parse, pool, pool_state,
    reload, started, text_full,
};
use crate::config::Config;
use crate::metrics::Metrics;
use crate::state::{Error, Reloader};
use crate::test_support::{Capture, bounded};

/// A configuration error as `Reloader::apply` gets it from a file that does not load.
fn unloadable() -> Result<Config, crate::config::Error> {
    Config::parse("this is not a configuration", &|_name: &str| None)
}

// Whatever makes a reload fail, the old snapshot stays, every upstream stays counted in its pool,
// and the registry still finds the live instances. The rejected files below would
// each uncount an upstream (A leaves `p`) if any of their steps took effect.
#[test]
fn rejected_reload_mutates_nothing() -> TestResult {
    bounded(|| async {
        let (capture, _guard) = Capture::start();
        let reloader = started(&[("p", &[A, B]), ("q", &[C, D])]);
        let before = current(&reloader);
        let state = pool_state(&before, "p");
        let original_a = instance(&before, A);
        let original_b = instance(&before, B);
        let mut held = Held::on(pool(&before, "p"), 8).await;
        // C and D are busy: moving either into `p` is refused.
        let busy = Held::on(pool(&before, "q"), 1).await;

        let busy_move = reload(&reloader, &[("p", &[B, C]), ("q", &[D])]);
        let moved_addr = reloader.apply(Ok(parse(&text_full(
            "127.0.0.1:0",
            "admin_addr = \"127.0.0.1:19090\"",
            &[("p", &[B]), ("q", &[C, D])],
            "",
        ))));
        let unreadable = reloader.apply(unloadable());

        assert!(
            matches!(busy_move, Err(Error::UpstreamBusy { .. })),
            "{busy_move:?}"
        );
        assert!(
            matches!(moved_addr, Err(Error::NotReloadable { .. })),
            "{moved_addr:?}"
        );
        assert!(
            matches!(unreadable, Err(Error::Config(_))),
            "{unreadable:?}"
        );
        assert!(
            Arc::ptr_eq(&before, &current(&reloader)),
            "the snapshot is the one that was serving"
        );
        assert_eq!(
            capture.event_names(),
            ["config.reload.rejected"; 3],
            "three refusals, each logged once, and nothing else"
        );
        assert!(
            mode_seqs(&capture, "p").is_empty(),
            "no mode line from a reload that did not happen"
        );

        // A is still counted in `p`: with B ejected the pool is not in fail-static, and it is when
        // A goes too. A refused reload that had uncounted A would flip it at B.
        held.eject(B).await;
        assert!(!state.fail_static(), "A is a member and Healthy");
        held.eject(A).await;
        assert!(state.fail_static());
        held.restore(A);
        held.restore(B);
        drop(busy);

        // The registry is untouched too: the next reload finds the same live instances.
        reload(&reloader, &[("p", &[A, B]), ("q", &[C, D])])?;
        let after = current(&reloader);
        assert!(Arc::ptr_eq(&instance(&after, A), &original_a));
        assert!(Arc::ptr_eq(&instance(&after, B), &original_b));
        Ok(())
    })
}

/// One reload of the table.
///
/// It has the configuration the reloader starts with, the one it is given, and the key the refusal
/// must name, `None` when the reload is accepted.
struct Row {
    label: &'static str,
    listen: [&'static str; 2],
    top: [&'static str; 2],
    tables: [&'static str; 2],
    refused: Option<&'static str>,
}

// A changed `listen_addr`, `admin_addr` (added, removed or changed), `limits.max_connections` or
// `limits.global_body_budget_bytes` rejects the whole reload, even with reloadable changes in the
// same file. The addresses are compared as configured, so port 0 on both sides is no change.
#[test]
fn non_reloadable_change_is_rejected() {
    const ADMIN_A: &str = "admin_addr = \"127.0.0.1:19090\"";
    const ADMIN_B: &str = "admin_addr = \"127.0.0.1:19091\"";
    const LISTEN: &str = "127.0.0.1:0";
    let rows = [
        Row {
            label: "listen_addr changed",
            listen: ["127.0.0.1:18000", "127.0.0.1:18001"],
            top: ["", ""],
            tables: ["", ""],
            refused: Some("listen_addr"),
        },
        Row {
            label: "admin_addr added",
            listen: [LISTEN; 2],
            top: ["", ADMIN_A],
            tables: ["", ""],
            refused: Some("admin_addr"),
        },
        Row {
            label: "admin_addr removed",
            listen: [LISTEN; 2],
            top: [ADMIN_A, ""],
            tables: ["", ""],
            refused: Some("admin_addr"),
        },
        Row {
            label: "admin_addr changed",
            listen: [LISTEN; 2],
            top: [ADMIN_A, ADMIN_B],
            tables: ["", ""],
            refused: Some("admin_addr"),
        },
        Row {
            label: "limits.max_connections changed",
            listen: [LISTEN; 2],
            top: ["", ""],
            tables: [
                "[limits]\nmax_connections = 8\n",
                "[limits]\nmax_connections = 9\n",
            ],
            refused: Some("limits.max_connections"),
        },
        Row {
            label: "limits.global_body_budget_bytes changed",
            listen: [LISTEN; 2],
            top: ["", ""],
            tables: [
                "[limits]\nglobal_body_budget_bytes = 300000000\n",
                "[limits]\nglobal_body_budget_bytes = 400000000\n",
            ],
            refused: Some("limits.global_body_budget_bytes"),
        },
        Row {
            label: "port 0 on both sides is no change",
            listen: [LISTEN; 2],
            top: ["admin_addr = \"127.0.0.1:0\""; 2],
            tables: ["", ""],
            refused: None,
        },
        Row {
            label: "a reloadable limit changes",
            listen: [LISTEN; 2],
            top: ["", ""],
            tables: ["", "[limits]\nmax_body_bytes = 1000000\n"],
            refused: None,
        },
    ];

    for row in rows {
        let from = text_full(row.listen[0], row.top[0], &[("p", &[A])], row.tables[0]);
        // The rider is a reloadable change that must not take effect when the file is refused.
        let to = text_full(
            row.listen[1],
            row.top[1],
            &[("p", &[A]), ("x", &[E])],
            row.tables[1],
        );
        let reloader = Reloader::new(&parse(&from), Metrics::new());
        let before = current(&reloader);

        let result = reloader.apply(Ok(parse(&to)));

        let after = current(&reloader);
        match (row.refused, result) {
            (Some(expected), Err(Error::NotReloadable { key })) => {
                assert_eq!(format!("{key}"), expected, "{}", row.label);
                assert!(
                    Arc::ptr_eq(&before, &after),
                    "{}: the whole reload is refused",
                    row.label
                );
            }
            (None, Ok(())) => {
                assert_eq!(
                    pool(&after, "x").upstreams().len(),
                    1,
                    "{}: applied",
                    row.label
                );
            }
            (expected, other) => panic!("{}: expected {expected:?}, got {other:?}", row.label),
        }
    }
}

// The refusal of a configuration that did not load is the configuration's own error, and the
// reload that follows it is a normal one.
#[test]
fn an_unloadable_file_is_refused_with_its_own_error() -> TestResult {
    let reloader = started(&[("p", &[A])]);
    let before = current(&reloader);

    let result = reloader.apply(unloadable());

    assert!(matches!(result, Err(Error::Config(_))), "{result:?}");
    assert!(Arc::ptr_eq(&before, &current(&reloader)));
    reloader.apply(Ok(config(&[("p", &[A, B])])))?;
    assert_eq!(pool(&current(&reloader), "p").upstreams().len(), 2);
    Ok(())
}
