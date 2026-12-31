//! Soak measurements: memory and descriptors of the proxy with thousands of SSE streams open.
//!
//! The proxy is the release binary in a process of its own, so its resident set and its
//! descriptors are its alone. The engines and the clients are this test binary started again with a
//! role in the environment, so no process but the proxy needs two descriptors per stream. Every
//! wait has a limit, and every process started here ends with the test, or with the test process
//! if that one is killed.
//!
//! The numbers printed are the result; the assertions only hold the loose bounds that any run must
//! meet. Run it with `scripts/soak.sh`, which checks the open-file limit and `ss` (package
//! iproute2) first. `STREAMS` is the largest stream count (default 10000), `SOAK_RATE` the chunks
//! per second of a healthy stream (default 30) and `SOAK_HOLD_SECS` how long each plateau is
//! sampled (default 15).
#![cfg(target_os = "linux")]

/// The allocator of the engines and clients, chosen so that the load they make is cheap.
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

#[path = "../common/mod.rs"]
mod common;
mod measure;
mod process;
mod report;
mod roles;
mod scenario;

use std::sync::{Mutex, PoisonError};

use common::TestResult;
use roles::Kind;

/// One measurement at a time: kernel memory and processor time belong to the whole host.
static SERIAL: Mutex<()> = Mutex::new(());

fn serially(kind: Kind) -> TestResult {
    let _one = SERIAL.lock().unwrap_or_else(PoisonError::into_inner);
    scenario::measure(kind)
}

#[test]
#[ignore = "soak measurement: needs a release build and many descriptors, run scripts/soak.sh"]
fn soak_healthy_streams_memory_and_descriptors() -> TestResult {
    serially(Kind::Healthy)
}

#[test]
#[ignore = "soak measurement: needs a release build and much kernel memory, run scripts/soak.sh"]
fn soak_stalled_streams_memory() -> TestResult {
    serially(Kind::Stalled)
}

// Does nothing unless one of the tests above started this process with a role.
#[test]
#[ignore = "the engine or client process of the soak tests, not a test of its own"]
fn soak_child() -> TestResult {
    roles::run_child()
}
