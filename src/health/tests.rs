//! The check task from a pool in probation, which a test of `tests/` could reach only by waiting
//! out the 5 s cooldown: the upstream is ejected and promoted by hand with `promote_for_test`, and
//! the task checks it against a small engine on a real socket.
//!
//! The tests with a socket never pause time (auto-advance would fire timers while the test
//! waits on the kernel) and wait on events under `IO_TIMEOUT`; the ones that pause time open no
//! socket. A request is the proof of a probation only through its trial, which the tests see as
//! the `Slot` a waiting `admit` gets: the pool has a second, Healthy upstream whose slots are
//! all taken, so the probation upstream is the only place a waiter can go, and only once its
//! trial is unlocked.

use std::net::{Ipv4Addr, SocketAddr};
use std::pin::pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio::time::timeout;

use super::run;
use crate::pool::{Pool, Slot, State, Upstream};
use crate::state::Shared;
use crate::test_support::{
    PoolRef, TestResult, head_end, one_pool_config, poll_once, quoted, run_bounded, run_bounded_io,
};
use crate::upstream::ConnectError;

/// Outer bound that tells "never" from "late".
const IO_TIMEOUT: Duration = Duration::from_secs(5);

/// An engine that answers every request with `status` and closes, and keeps the heads it read.
struct Engine {
    addr: SocketAddr,
    heads: Arc<Mutex<Vec<String>>>,
    task: JoinHandle<()>,
}

impl Engine {
    async fn start(status: u16) -> Engine {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .expect("a loopback port can be bound");
        let addr = listener
            .local_addr()
            .expect("a bound listener has an address");
        let heads = Arc::new(Mutex::new(Vec::new()));
        let seen = Arc::clone(&heads);
        let task = tokio::spawn(async move {
            while let Ok((mut stream, _peer)) = listener.accept().await {
                let seen = Arc::clone(&seen);
                tokio::spawn(async move {
                    let mut request = Vec::new();
                    let mut buf = [0_u8; 1024];
                    while head_end(&request).is_none() {
                        match stream.read(&mut buf).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => request.extend_from_slice(&buf[..n]),
                        }
                    }
                    seen.lock()
                        .expect("the heads lock is never held across a panic")
                        .push(String::from_utf8_lossy(&request).into_owned());
                    let response = format!(
                        "HTTP/1.1 {status} X\r\ncontent-length: 2\r\nconnection: close\r\n\r\nok"
                    );
                    // The check may have given up already; that shows as a missing result.
                    let _ = stream.write_all(response.as_bytes()).await;
                    let _ = stream.shutdown().await;
                });
            }
        });
        Engine { addr, heads, task }
    }

    fn url(&self) -> String {
        format!("http://{}", self.addr)
    }

    /// The request lines read so far.
    fn request_lines(&self) -> Vec<String> {
        self.heads
            .lock()
            .expect("the heads lock is never held across a panic")
            .iter()
            .filter_map(|head| head.lines().next().map(str::to_owned))
            .collect()
    }
}

impl Drop for Engine {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// A pool `main` of the upstreams at `urls`, with `max_in_flight = 3`, a room in the queue and the
/// global `[health_check]` lines `health`.
fn shared_of(urls: &[&str], health: &str) -> Arc<Shared> {
    let config = one_pool_config(
        "\"m\"",
        &quoted(urls),
        "max_in_flight = 3\nmax_queue_depth = 4\nqueue_timeout = \"30s\"\n",
        &format!("[health_check]\n{health}\n"),
    )
    .expect("a valid test configuration");
    Arc::new(Shared::new(&config))
}

fn pool_of(shared: &Shared) -> PoolRef {
    PoolRef::of(shared, 0)
}

/// Starts `run` on its own task; the sender stops it, the handle says when it returned.
fn start(shared: &Arc<Shared>) -> (oneshot::Sender<()>, JoinHandle<()>) {
    let (stop, stopped) = oneshot::channel::<()>();
    let shared = Arc::clone(shared);
    let task = tokio::spawn(async move {
        run(&shared, async {
            stopped.await.unwrap_or_default();
        })
        .await;
    });
    (stop, task)
}

/// Takes three slots on `target` and has each fail to connect: the upstream is ejected, as by
/// three requests that found it dead.
fn eject_by_connect(pool: &Pool, other: &Upstream, target: &Upstream) {
    let slots: Vec<Slot> = (0..3)
        .map(|_| {
            pool.try_pick_excluding(other)
                .expect("the target has a free slot")
        })
        .collect();
    for mut slot in slots {
        assert!(
            std::ptr::eq(Arc::as_ptr(slot.upstream()), target),
            "the slot is on the target"
        );
        slot.record_connect(Err(&ConnectError::Connect));
    }
    assert_eq!(target.state(), State::Ejected, "three failures eject");
}

/// A pool of `healthy_engine` and `probation_engine`, `http` checks every 200 ms, with the
/// second upstream in probation with its trial locked and every slot of the first taken.
///
/// Returns what keeps the first upstream full, so that it lives as long as the test.
async fn pool_with_one_in_probation(
    healthy_engine: &Engine,
    probation_engine: &Engine,
) -> (Arc<Shared>, Vec<Slot>) {
    let (a, b) = (healthy_engine.url(), probation_engine.url());
    let shared = shared_of(
        &[&a, &b],
        "mode = \"http\"\ninterval = \"200ms\"\ntimeout = \"200ms\"",
    );
    let pool = pool_of(&shared);
    let (first, second) = (&pool.upstreams()[0], &pool.upstreams()[1]);
    eject_by_connect(&pool, first, second);
    second.promote_for_test(u64::MAX, false);
    assert_eq!(second.state(), State::Probation);

    let mut full = Vec::new();
    for _ in 0..3 {
        full.push(
            pool.admit_slot()
                .await
                .expect("the Healthy upstream has room"),
        );
    }
    assert!(
        full.iter().all(|slot| Arc::ptr_eq(slot.upstream(), first)),
        "a probation with a locked trial is not a candidate"
    );
    (shared, full)
}

/// What an `http` check of the probation upstream does, seen by a request waiting for a place:
/// whether it gets the trial of the second upstream, and what the second upstream is then.
async fn waiter_after_check(status: u16) -> TestResult<(State, Vec<String>)> {
    let healthy_engine = Engine::start(200).await;
    let probation_engine = Engine::start(status).await;
    let (shared, _full) = pool_with_one_in_probation(&healthy_engine, &probation_engine).await;
    let pool = pool_of(&shared);
    let second = Arc::clone(&pool.upstreams()[1]);

    let mut waiter = pin!(pool.admit_slot());
    assert!(
        poll_once(waiter.as_mut()).is_pending(),
        "with the trial locked there is nowhere to go: the request waits"
    );
    let (stop, task) = start(&shared);

    let slot = timeout(IO_TIMEOUT, waiter)
        .await
        .map_err(|_elapsed| "the check never unlocked the trial")??;

    assert!(
        Arc::ptr_eq(slot.upstream(), &second),
        "the only place for the waiter is the trial of the probation upstream"
    );
    let state = second.state();
    drop(slot);
    stop.send(()).map_err(|()| "run ended on its own")?;
    timeout(IO_TIMEOUT, task).await??;
    Ok((state, probation_engine.request_lines()))
}

// A `4xx` or a `501` to the `http` check is inconclusive: no evidence either way, so in probation
// it unlocks the trial and wakes the queue, and a wrong `http_path` cannot keep the upstream out
// for good. It does not restore the upstream.
#[test]
fn an_inconclusive_http_answer_unlocks_the_trial() {
    run_bounded_io(|| async {
        for status in [404, 501] {
            let (state, lines) = waiter_after_check(status)
                .await
                .unwrap_or_else(|error| panic!("{status}: {error}"));
            assert_eq!(state, State::Probation, "{status}: no proof, only a trial");
            assert!(
                lines.iter().any(|line| line == "GET /health HTTP/1.1"),
                "{status}: the check asked `GET /health`: {lines:?}"
            );
        }
    });
}

// The pass of an `http` check says the process answers, which is not generation: in probation it
// unlocks the trial and the upstream stays in probation until a request proves it.
#[test]
fn an_http_pass_unlocks_the_trial_without_restoring() {
    run_bounded_io(|| async {
        let (state, lines) = waiter_after_check(200)
            .await
            .unwrap_or_else(|error| panic!("200: {error}"));

        assert_eq!(
            state,
            State::Probation,
            "a `200` from /health is never accepted as proof"
        );
        assert!(
            lines.iter().any(|line| line == "GET /health HTTP/1.1"),
            "{lines:?}"
        );
    });
}

/// Lets the tasks of a paused runtime run until they have nothing left to do now.
async fn settle() {
    for _ in 0..16 {
        tokio::task::yield_now().await;
    }
}

// The first tick comes one whole interval after the start. The cooldown (5 s) is shorter than the
// interval (10 s) and in `off` only a tick promotes, so the upstream stays Ejected until exactly
// then; no socket is involved.
#[test]
fn the_first_tick_comes_after_one_interval() {
    run_bounded(|| async {
        let shared = shared_of(
            &["http://127.0.0.1:8001", "http://127.0.0.1:8002"],
            "mode = \"off\"\ninterval = \"10s\"\ntimeout = \"5s\"",
        );
        let pool = pool_of(&shared);
        let (first, second) = (&pool.upstreams()[0], &pool.upstreams()[1]);
        eject_by_connect(&pool, first, second);
        let (stop, task) = start(&shared);
        settle().await;

        tokio::time::advance(Duration::from_millis(9_900)).await;
        settle().await;
        assert_eq!(
            second.state(),
            State::Ejected,
            "no tick before the interval, though the cooldown is over"
        );

        tokio::time::advance(Duration::from_millis(200)).await;
        settle().await;
        assert_eq!(second.state(), State::Probation, "the tick promoted it");
        assert_eq!(second.in_flight(), 0, "an `off` pool checks nothing");

        stop.send(()).expect("run is still waiting");
        task.await.expect("run returns");
    });
}

// The task stops on the shutdown signal while it waits between two ticks, at once and not at the
// next tick.
#[test]
fn run_returns_when_the_shutdown_resolves_between_ticks() {
    run_bounded(|| async {
        let shared = shared_of(
            &["http://127.0.0.1:8001"],
            "mode = \"off\"\ninterval = \"10s\"\ntimeout = \"5s\"",
        );
        let (stop, task) = start(&shared);
        settle().await;
        tokio::time::advance(Duration::from_secs(1)).await;
        settle().await;
        assert!(!task.is_finished(), "it runs until told to stop");

        stop.send(()).expect("run is still waiting");
        settle().await;

        assert!(task.is_finished(), "returned before the first tick");
        task.await.expect("run returns");
    });
}
