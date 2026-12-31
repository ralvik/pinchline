//! Environment skips that cannot pass silently in CI.
//!
//! Kept apart from the rest of `common` so a suite that needs nothing else (`nofile.rs`) can
//! include this one file with `#[path = "common/skip.rs"]` instead of the mock and the client.

use std::env;
use std::error::Error;
use std::io::Write as _;

/// Ends a test whose environment lacks something it needs.
///
/// With `CI` set and non-empty (GitHub Actions sets `CI=true`) this is an error, so the test
/// fails: a green run must mean the property was proved. Elsewhere it prints
/// `SKIPPED: <test>: <reason>` to stderr and returns `Ok(())`. The test name is the name of
/// the current thread, which libtest sets to the test path.
///
/// Call it only for a condition of the environment, never for a result of the code under test.
pub fn skip_or_fail(reason: &str) -> Result<(), Box<dyn Error>> {
    let current = std::thread::current();
    let test = current.name().unwrap_or("<unknown test>");
    let in_ci = env::var_os("CI").is_some_and(|value| !value.is_empty());
    if in_ci {
        return Err(format!("{test}: needs something this environment lacks: {reason}").into());
    }
    // Not `eprintln!`: libtest captures that macro and drops the output of a passing test, which
    // would hide the very line this function exists to show.
    let _ = writeln!(std::io::stderr(), "SKIPPED: {test}: {reason}");
    Ok(())
}
