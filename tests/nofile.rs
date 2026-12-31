//! Open-file limit handling.
//!
//! `RLIMIT_NOFILE` belongs to the process, and the tests of this file run on threads of one
//! process, so every test that changes it holds a `NofileGuard`: it owns `LIMIT_LOCK` and puts
//! the original soft and hard limits back, even on panic. Without it a test would
//! leak its limit into the others and the outcome would depend on test order and on the shell's
//! `ulimit -n`.
//!
//! Two facts shape the assertions. `rlimit::increase_nofile_limit` clamps the request to the kernel
//! ceiling (`kern.maxfilesperproc` on macOS), so a request above a soft limit that is already over
//! that ceiling lowers the limit: "never lowered" holds only for `target <= soft_before`. What must
//! hold everywhere is that `granted` is the soft limit in force.

#![cfg(unix)]

use std::sync::{Mutex, MutexGuard, PoisonError};

use pinchline::server::{nofile_target, raise_nofile};
use rlimit::Resource;

#[path = "common/skip.rs"]
mod skip;
use skip::skip_or_fail;

/// Result type of a test body: any error fails the test with its message.
type TestResult = Result<(), Box<dyn std::error::Error>>;

static LIMIT_LOCK: Mutex<()> = Mutex::new(());

/// Restores the soft and hard `RLIMIT_NOFILE` read at construction when dropped.
struct RestoreLimit {
    soft: u64,
    hard: u64,
}

impl RestoreLimit {
    fn capture() -> Self {
        let (soft, hard) = Resource::NOFILE.get().expect("RLIMIT_NOFILE is readable");
        Self { soft, hard }
    }
}

impl Drop for RestoreLimit {
    fn drop(&mut self) {
        // Raising the soft limit back never exceeds the hard one, which is restored with it.
        if let Err(error) = Resource::NOFILE.set(self.soft, self.hard) {
            eprintln!("could not restore RLIMIT_NOFILE: {error}");
        }
    }
}

/// Exclusive use of the process's open-file limits, restored on drop.
struct NofileGuard {
    // Fields drop in declaration order: the limits go back before the lock is released, so the
    // next test never captures or changes limits that are still this one's.
    original: RestoreLimit,
    _lock: MutexGuard<'static, ()>,
}

impl NofileGuard {
    /// Takes `LIMIT_LOCK`, blocking while another test holds it, then captures the limits.
    fn acquire() -> Self {
        let lock = LIMIT_LOCK.lock().unwrap_or_else(PoisonError::into_inner);
        Self {
            original: RestoreLimit::capture(),
            _lock: lock,
        }
    }
}

// What `raise_nofile` reports as granted is the soft limit the kernel now enforces. The request is
// above the current soft limit, so whether the limit goes up or is clamped down to the kernel
// ceiling is platform business and is not asserted. When the soft limit already equals the hard one
// the request is clamped to the hard limit, so the final comparison is skipped and only the
// agreement of `short` with `granted` is checked.
#[test]
fn increase_nofile_limit_returns_the_soft_limit_actually_in_force() {
    let limits = NofileGuard::acquire();

    let target = limits.original.soft.saturating_add(16);
    let nofile = raise_nofile(target).expect("a modest increase is accepted");
    let (soft_after, hard_after) = Resource::NOFILE.get().expect("RLIMIT_NOFILE is readable");

    assert_eq!(
        nofile.short,
        nofile.granted < target,
        "short is granted < target"
    );
    if nofile.granted < hard_after {
        // Below the hard limit the answer is the soft limit itself. At the hard limit the
        // value may be the hard limit's own, which `RLIM_INFINITY` makes meaningless to compare.
        assert_eq!(soft_after, nofile.granted);
    }
}

// A target the process already has is not a reason to touch the limit: it stays as it was
// and nothing is reported short.
#[test]
fn target_within_the_current_soft_limit_leaves_the_limit_unchanged() {
    let limits = NofileGuard::acquire();
    let original = &limits.original;

    for target in [original.soft, original.soft / 2, 64] {
        let nofile = raise_nofile(target).expect("a target already satisfied is accepted");
        let after = Resource::NOFILE.get().expect("RLIMIT_NOFILE is readable");

        assert_eq!(
            after,
            (original.soft, original.hard),
            "target {target} must not change the limits"
        );
        assert!(!nofile.short, "target {target} is within the soft limit");
        assert!(
            nofile.granted >= target,
            "granted {} covers target {target}",
            nofile.granted
        );
    }
}

// An impossible request degrades into a report, never into a panic: the proxy goes on with
// what it has. On Linux with an unlimited hard limit the kernel may instead accept the
// request or refuse it with an error, so both `Ok` and `Err` are valid outcomes.
#[test]
fn nofile_shortfall_is_reported_not_fatal() {
    let _limits = NofileGuard::acquire();
    let target = u64::MAX;

    match raise_nofile(target) {
        Ok(nofile) => {
            assert_eq!(
                nofile.short,
                nofile.granted < target,
                "short and granted must agree (granted {})",
                nofile.granted
            );
        }
        Err(_refused) => {}
    }
}

// The raise is exercised from a soft limit the test lowers itself, so it proves something also
// where the process starts with soft == hard (a request above the soft limit is then clamped
// to nothing and could not tell a working raise from a no-op). 272 is above the lowered soft limit
// of 256 by a modest amount that any hard limit of the platforms in use allows; a hard limit
// below it skips with a message, and fails in CI.
#[test]
fn raise_from_a_lowered_soft_limit_reaches_the_target() -> TestResult {
    const LOWERED: u64 = 256;
    const TARGET: u64 = 272;
    let limits = NofileGuard::acquire();
    let original = &limits.original;
    if original.hard < TARGET {
        return skip_or_fail(&format!(
            "the hard open-file limit is {}, below the {TARGET} this test asks for",
            original.hard
        ));
    }

    Resource::NOFILE.set(LOWERED, original.hard)?;
    let (soft_lowered, _) = Resource::NOFILE.get()?;
    assert_eq!(
        soft_lowered, LOWERED,
        "the test could not lower the soft limit"
    );

    let nofile = raise_nofile(TARGET)?;
    let (soft_after, _) = Resource::NOFILE.get()?;

    assert_eq!(nofile.granted, TARGET, "granted is what was asked for");
    assert_eq!(soft_after, TARGET, "the kernel enforces it");
    assert!(!nofile.short, "nothing is short of the target");
    Ok(())
}

// Two descriptors per connection (client and upstream) plus a fixed margin of 256 (64 for the admin
// listener's cap and 192 for the listeners, the runtime, lookups and health checks), with no
// overflow.
#[test]
fn nofile_target_is_twice_max_connections_plus_256() {
    let margin = nofile_target(0);
    assert_eq!(margin, 256, "the target is 2 x max_connections + 256");

    for max in [1_u32, 2, 10_000, u32::MAX - 1, u32::MAX] {
        assert_eq!(nofile_target(max), 2 * u64::from(max) + margin, "max {max}");
    }

    let samples = [0_u32, 1, 2, 3, 100, 10_000, u32::MAX];
    assert!(
        samples
            .windows(2)
            .all(|w| nofile_target(w[0]) < nofile_target(w[1])),
        "a larger cap never asks for fewer descriptors"
    );
    assert!(
        nofile_target(u32::MAX) > u64::from(u32::MAX),
        "u32::MAX connections does not wrap around"
    );
}
