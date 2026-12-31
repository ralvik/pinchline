//! Unit tests of the pool: the health word and its pure transition function, admission and the
//! bounded queue, the light-request cap, selection and the mode, the progress and failure reports
//! of a `Slot`, suspicion, the termination of waiting requests, the record and the tick of the
//! active check, the log lines, and races on real threads.
//!
//! The types under test are private to the crate (the health word, `step`, the mode under its
//! mutex), so these tests live in the module and reach them directly. Helpers shared by the
//! submodules live here; each submodule covers one layer.

use std::error::Error as StdError;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::mpsc::RecvTimeoutError;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use super::health::Fields;
use super::{Clock, Event, Pool, PoolState, Slot, State, Status, Upstream};
use crate::test_support::{Capture, TestResult, WakeCount, one_pool_config, poll_once, quoted};

mod admission;
mod check_events;
mod check_record;
mod check_tick;
mod concurrency;
mod ejection_epoch;
mod health_word;
mod light_cap;
mod logging;
mod reload;
mod reports;
mod selection;
mod shared_queue;
mod suspect;

/// A pool named `main` with one upstream per URL in `urls`, parsed the way a config file is.
///
/// `settings` are the pool's other keys, one per line (`max_in_flight` is required).
fn pool_from(urls: &[&str], settings: &str) -> Result<Pool, Box<dyn StdError>> {
    let config = one_pool_config("\"m\"", &quoted(urls), settings, "")?;
    let (name, pool) = config
        .pools
        .get_key_value("main")
        .ok_or("the pool `main` is missing")?;
    Ok(Pool::new(name, pool))
}

/// A pool named `main` of `upstreams` loopback upstreams (ports 8001, 8002, ...) that nothing
/// connects to, with the given admission settings.
///
/// Panics if the configuration is refused: the arguments are a bug of the test then.
fn pool(upstreams: u16, max_in_flight: u32, max_queue_depth: u32, queue_timeout: &str) -> Pool {
    let urls: Vec<String> = (0..upstreams)
        .map(|i| format!("http://127.0.0.1:{}", 8001 + i))
        .collect();
    let urls: Vec<&str> = urls.iter().map(String::as_str).collect();
    pool_from(
        &urls,
        &format!(
            "max_in_flight = {max_in_flight}\nmax_queue_depth = {max_queue_depth}\n\
             queue_timeout = \"{queue_timeout}\"\n"
        ),
    )
    .expect("a valid test pool configuration")
}

/// A pool named `main` like [`pool`] (the model `m`, no queue), whose global `[health_check]`
/// table has the key lines `health`, for example `mode = "http"`.
///
/// The other tests of the module run in `off`; the ones that exercise the checks name their mode.
fn pool_checked(upstreams: u16, max_in_flight: u32, health: &str) -> Pool {
    let urls: Vec<String> = (0..upstreams)
        .map(|i| format!("http://127.0.0.1:{}", 8001 + i))
        .collect();
    let urls: Vec<&str> = urls.iter().map(String::as_str).collect();
    let config = one_pool_config(
        "\"m\"",
        &quoted(&urls),
        &format!("max_in_flight = {max_in_flight}\n"),
        &format!("[health_check]\n{health}\n"),
    )
    .expect("a valid test pool configuration");
    let (name, pool) = config
        .pools
        .get_key_value("main")
        .expect("the pool `main` is configured");
    Pool::new(name, pool)
}

/// The pools `main` of `urls`, built the way a reload builds them.
///
/// There is one per `[health_check]` body in `healths`: the state and the upstreams first, then
/// each pool on them with `Pool::from_parts`.
///
/// Every returned pool shares the same `PoolState` and the same `Arc<Upstream>`s, so two of them
/// stand for the snapshots before and after a reload that changed only the health-check mode.
fn pools_on_parts(urls: &[&str], healths: &[&str]) -> Vec<Pool> {
    let configs: Vec<_> = healths
        .iter()
        .map(|health| {
            one_pool_config(
                "\"m\"",
                &quoted(urls),
                "max_in_flight = 4\n",
                &format!("[health_check]\n{health}\n"),
            )
            .expect("a valid test pool configuration")
        })
        .collect();
    let (name, first) = configs
        .first()
        .and_then(|config| config.pools.get_key_value("main"))
        .expect("at least one health-check body and a pool `main`");
    let state = PoolState::fresh(name, first.upstreams.len());
    let upstreams: Vec<_> = first
        .upstreams
        .iter()
        .map(|configured| Upstream::fresh(configured, &state))
        .collect();
    configs
        .iter()
        .map(|config| {
            let pool = config
                .pools
                .get("main")
                .expect("the pool `main` is configured");
            Pool::from_parts(pool, Arc::clone(&state), upstreams.clone())
        })
        .collect()
}

/// The upstream at `index`, in configuration order.
fn upstream(pool: &Pool, index: usize) -> &Arc<Upstream> {
    &pool.upstreams[index]
}

/// A slot of `pool` on the upstream at `index`, whatever the load: a retry pick leaves the other
/// upstream out, so the placement does not depend on the rotation.
///
/// Only for a pool of two upstreams.
fn take_on(pool: &Pool, index: usize) -> Slot {
    pool.try_pick_excluding(upstream(pool, 1 - index))
        .expect("the one candidate has a free slot")
}

/// Whether `slot` is on `upstream`.
fn on(slot: &Slot, upstream: &Arc<Upstream>) -> bool {
    Arc::ptr_eq(slot.upstream(), upstream)
}

/// A slot that must be free at once.
async fn admitted(pool: &Pool) -> Slot {
    pool.admit_slot()
        .await
        .expect("a free slot is admitted on the fast path")
}

fn ms(ms: u64) -> Duration {
    Duration::from_millis(ms)
}

/// The decoded health word of `upstream`.
fn word(upstream: &Upstream) -> Fields {
    upstream.status().decode()
}

/// `(healthy, seq)` of the pool's mode, read under its mutex.
fn mode(pool: &Pool) -> (usize, u64) {
    let mode = pool
        .state
        .mode
        .lock()
        .expect("the mode lock is never poisoned in these tests");
    (mode.healthy, mode.seq)
}

/// Applies `event` to `upstream` through its real compare-and-swap, on its own clock.
fn apply(upstream: &Upstream, event: Event) -> Option<Status> {
    upstream.apply(event, &mut upstream.clock())
}

/// Applies `event` to `upstream` through its real compare-and-swap, at a fixed time.
fn apply_at(upstream: &Upstream, event: Event, ms: u64) -> Option<Status> {
    upstream.apply(event, &mut Clock::fixed(ms))
}

/// Ejects a Healthy upstream with three remote connect failures on its own clock.
fn eject(upstream: &Upstream) {
    for _ in 0..3 {
        apply(upstream, Event::ConnectFailed(None));
    }
    assert_eq!(
        word(upstream).state,
        State::Ejected,
        "three connect failures eject"
    );
}

/// Ejects a Healthy upstream with three silent failures (`no_progress`), which leave the latch
/// clear, on its own clock. The upstream must have made no progress.
fn eject_silent(upstream: &Upstream) {
    for _ in 0..3 {
        apply(upstream, Event::Failed(None));
    }
    assert_eq!(
        word(upstream).state,
        State::Ejected,
        "three silent failures eject"
    );
    assert!(!word(upstream).connect_ejected, "no latch");
}

/// Promotes an Ejected upstream the way a pool with an active check does: past the cooldown, the
/// trial still locked until a check unlocks it.
fn into_locked_probation(upstream: &Upstream) {
    upstream.promote_for_test(u64::MAX, false);
    let fields = word(upstream);
    assert_eq!(fields.state, State::Probation, "promoted past the cooldown");
    assert!(
        !fields.unlocked && !fields.trial,
        "in `http` and `generate` the trial stays locked after a promotion"
    );
}

/// Ejects a Healthy upstream, then promotes it at a time far past any cooldown, as a pool in `off`
/// does: the test pools run that mode, where the trial unlocks at once.
fn into_probation(upstream: &Upstream) {
    eject(upstream);
    apply_at(upstream, Event::Promote { unlock: true }, u64::MAX);
    let fields = word(upstream);
    assert_eq!(fields.state, State::Probation, "promoted past the cooldown");
    assert!(
        fields.unlocked && !fields.trial,
        "the trial of an `off` pool unlocks at once"
    );
}

/// A word built field by field; the encoder normalizes it.
fn status(state: State, level: u8, at: u64) -> Status {
    Status::encode(Fields {
        state,
        unlocked: state == State::Probation,
        trial: false,
        level,
        connect: 0,
        silent: 0,
        check: 0,
        connect_ejected: false,
        at,
    })
}

/// A Healthy word with `connect` consecutive failures.
fn healthy(level: u8, connect: u8, at: u64) -> Status {
    Status::encode(Fields {
        connect,
        ..status(State::Healthy, level, at).decode()
    })
}

/// A Probation word whose trial is unlocked, taken or not.
fn probation(level: u8, at: u64, trial: bool) -> Status {
    Status::encode(Fields {
        trial,
        ..status(State::Probation, level, at).decode()
    })
}

/// Polls `future` once with `waker`.
///
/// Polling by hand is what lets a test hold a waiter registered and then drop it with or without
/// another poll, which `.await` cannot express.
fn poll_with<F: Future + ?Sized>(future: Pin<&mut F>, waker: &Waker) -> Poll<F::Output> {
    future.poll(&mut Context::from_waker(waker))
}

/// Runs `body` on a thread of its own, returns what it returns, and fails the test if it does
/// not finish within `limit` of real time.
///
/// The threads of a race can wait on each other forever if a wake-up is lost, and a pick that
/// never finds room can loop without end; a hang must be a failure, not a stuck suite. A panic in
/// `body` is re-raised unchanged; a stuck thread is leaked, which is acceptable because the test
/// process exits right after.
fn within<T: Send + 'static>(limit: Duration, body: impl FnOnce() -> T + Send + 'static) -> T {
    let (done, finished) = std::sync::mpsc::sync_channel(1);
    let worker = std::thread::spawn(move || {
        // The receiver is gone only after the timeout below already failed the test.
        let _ = done.send(body());
    });
    match finished.recv_timeout(limit) {
        Ok(output) => output,
        Err(RecvTimeoutError::Timeout) => {
            panic!("the test did not finish in {limit:?}: a waiter or a thread is stuck")
        }
        Err(RecvTimeoutError::Disconnected) => match worker.join() {
            Err(panic) => std::panic::resume_unwind(panic),
            Ok(()) => panic!("the test thread ended without reporting completion"),
        },
    }
}

/// Real-time ceiling of a test on one thread with no race, which takes milliseconds.
const QUICK: Duration = Duration::from_secs(10);

/// A current-thread runtime with a real clock, one per worker thread of a race.
fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("a test runtime builds")
}

/// A small deterministic generator, so a failing race can be replayed from its seed.
struct Xorshift(u64);

impl Xorshift {
    fn new(seed: u64) -> Self {
        Self(0x9e37_79b9_7f4a_7c15 ^ seed.wrapping_add(1).wrapping_mul(0xff51_afd7_ed55_8ccd))
    }

    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    /// A value in `0..n`; `n` must not be zero.
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

impl Capture {
    /// Lines of the fail-static mode, entering and leaving, in the order written.
    fn mode_lines(&self) -> Vec<serde_json::Value> {
        self.lines()
            .into_iter()
            .filter(|line| {
                line["fields"]["event.name"] == ENTERED || line["fields"]["event.name"] == LEFT
            })
            .collect()
    }
}

/// `event.name` of the line written when a pool enters fail-static.
const ENTERED: &str = "pool.fail_static.entered";

/// `event.name` of the line written when a pool leaves fail-static.
const LEFT: &str = "pool.fail_static.left";
