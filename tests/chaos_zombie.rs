//! Chaos tests for an upstream zombie, an engine that accepts TCP and answers `GET /health` but
//! never generates.
//!
//! Real sockets, one current-thread runtime, time never paused. The 3 s of silence behind suspicion
//! and the cooldown of an ejection are fixed constants of the proxy, so these tests run for several
//! real seconds and sit in a binary of their own. Every duration asserted is measured between two
//! instants that bound the event on the safe side: `t0` is taken before the request that starts the
//! clock, so a lower bound ("not before 3 s") can never fail for a late reading, and the upper
//! bounds carry [`SLACK`] for the scheduler. The waits are polls of state under [`LONG`], which
//! only tells "never" from "late".

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use common::{
    CloseKind, ConfigBuilder, Mock, ProxyHandle, RawClient, Request, Step, TestResult,
    eventually_within, exchange, in_flight_drained, read_then, start_proxy,
};
use pinchline::metrics::Outcome;
use pinchline::reply::SseError;
use pinchline::state::{CheckResult, EjectionReason, UpstreamState, UpstreamView};
use tokio::sync::Notify;
use tokio::time::{Instant, MissedTickBehavior, interval};

/// Bound of every wait and of every read of the client here: a regression fails after this,
/// never hangs.
const LONG: Duration = Duration::from_secs(15);

/// Margin over an expected duration for the scheduler of a loaded machine; a regression that
/// matters is seconds away, not hundreds of milliseconds.
const SLACK: Duration = Duration::from_secs(1);

/// Silence after which an upstream with open streams is suspect.
const SILENCE: Duration = Duration::from_secs(3);

/// `timeouts.inter_token_idle` of the scenarios that need streams to expire after the silence
/// that makes the upstream suspect, and not before it.
const IDLE: Duration = Duration::from_secs(4);

/// First cooldown of an upstream never ejected before.
const COOLDOWN: Duration = Duration::from_secs(5);

/// Tick and bound of a check in the scenarios that need the canary; `timeout <= interval`.
const INTERVAL: Duration = Duration::from_millis(300);
const TIMEOUT: Duration = Duration::from_millis(200);

const STREAM_BODY: &[u8] = br#"{"model":"m","stream":true}"#;
const UNARY_BODY: &[u8] = br#"{"model":"m"}"#;
const FIRST_EVENT: &[u8] = b"data: 1\n\n";

fn chat(body: &[u8]) -> Vec<u8> {
    RawClient::request("POST", "/v1/chat/completions", &[("host", "p")], Some(body))
}

/// Whether `request` is a streaming chat request.
fn is_stream(request: &Request) -> bool {
    request.path() == "/v1/chat/completions" && request.body_contains(r#""stream":true"#)
}

/// The zombie: `GET` of anything answers `200`, a stream gets its head and one event and then
/// silence, and every other `POST`, the canary included, is read and never answered.
///
/// `canary_passes` turns the canary (`POST /v1/completions`) into an engine that answers.
fn zombie_with(canary_passes: Arc<AtomicBool>) -> Mock {
    Mock::start_by_request(move |_, request| {
        if request.method() == "GET" {
            Step::response(200, &[], b"{}")
        } else if is_stream(request) {
            vec![Step::SseHead, Step::Chunk(FIRST_EVENT.to_vec()), Step::Hold]
        } else if request.path() == "/v1/completions" && canary_passes.load(Ordering::Acquire) {
            Step::response(200, &[("content-type", "application/json")], b"{}")
        } else {
            vec![Step::Hold]
        }
    })
}

fn zombie() -> Mock {
    zombie_with(Arc::new(AtomicBool::new(false)))
}

/// A working engine that answers every request at once.
fn healthy() -> Mock {
    Mock::start(|_| read_then(Step::response(200, &[], b"{}")))
}

/// Opens a stream on `proxy` and reads its head and first event.
async fn open_stream(proxy: &ProxyHandle) -> TestResult<RawClient> {
    let mut client = RawClient::connect(proxy.addr()).await?;
    client.set_timeout(LONG);
    client.send(&chat(STREAM_BODY)).await?;
    let head = client.read_head().await?;
    assert_eq!(head.status, 200);
    assert_eq!(client.read_chunk().await?, Some(FIRST_EVENT.to_vec()));
    Ok(client)
}

fn assert_ejected_only_for(view: &UpstreamView, reason: EjectionReason) {
    for other in [
        EjectionReason::Connect,
        EjectionReason::NoProgress,
        EjectionReason::Check,
        EjectionReason::Trial,
    ] {
        assert_eq!(
            view.ejections(other),
            u64::from(other == reason),
            "ejections for {other:?}"
        );
    }
}

fn assert_never_ejected(view: &UpstreamView) {
    for reason in [
        EjectionReason::Connect,
        EjectionReason::NoProgress,
        EjectionReason::Check,
        EjectionReason::Trial,
    ] {
        assert_eq!(view.ejections(reason), 0, "ejections for {reason:?}");
    }
}

fn assert_no_check_ran(view: &UpstreamView) {
    for result in [
        CheckResult::Ok,
        CheckResult::Fail,
        CheckResult::Inconclusive,
    ] {
        assert_eq!(view.health_checks(result), 0, "checks counted {result:?}");
    }
}

// Three streams that stop after their first event make the zombie suspect after 3 s of silence and
// ejected, reason `no_progress`, when the third of them runs into `inter_token_idle`. The check
// interval is longer than the idle timeout, so no canary races the passive trigger: nothing is
// checked before the ejection, and the zombie sees three connections only.
#[tokio::test]
async fn chaos_zombie_with_three_streams_is_suspect_then_ejected() -> TestResult {
    let engine = zombie();
    let proxy = start_proxy(
        &ConfigBuilder::new()
            .pool("main", &["m"], &[engine.addr()])
            .inter_token_idle(IDLE)
            .health_mode("generate")
            .health_interval(Duration::from_secs(10))
            .health_timeout(Duration::from_secs(5))
            .build(),
    )
    .await;
    let only = proxy.upstream_view(engine.addr())?;

    let t0 = Instant::now();
    let mut streams = Vec::new();
    for _ in 0..3 {
        streams.push(open_stream(&proxy).await?);
    }
    assert_eq!(only.in_flight(), 3);
    assert_eq!(only.state(), UpstreamState::Healthy);
    assert!(!only.suspect(), "fresh streams are not suspect");

    eventually_within(LONG, "the silent streams make the zombie suspect", || {
        only.suspect()
    })
    .await?;
    let suspect_after = t0.elapsed();
    eprintln!("suspect after {suspect_after:?} (expected: 3 s)");
    assert!(
        suspect_after >= SILENCE && suspect_after < SILENCE + SLACK,
        "suspect after {suspect_after:?}, expected about {SILENCE:?}"
    );
    assert_eq!(
        only.state(),
        UpstreamState::Healthy,
        "suspect is only a rank, not an ejection"
    );

    eventually_within(LONG, "the third idle expiry ejects the zombie", || {
        only.state() == UpstreamState::Ejected
    })
    .await?;
    let ejected_after = t0.elapsed();
    eprintln!("ejected after {ejected_after:?} (expected: inter_token_idle, {IDLE:?})");
    assert!(
        ejected_after >= IDLE && ejected_after < IDLE + SLACK,
        "ejected after {ejected_after:?}, expected about {IDLE:?}"
    );
    assert_ejected_only_for(&only, EjectionReason::NoProgress);
    assert_eq!(
        proxy.pools().fail_static("main"),
        Some(true),
        "the zombie was the only upstream of the pool"
    );

    // The ejection is the effect of the three expiries, which end each stream as always: one
    // error frame, no `[DONE]`.
    for (index, client) in streams.iter_mut().enumerate() {
        let mut tail = Vec::new();
        while let Some(chunk) = client.read_chunk().await? {
            tail.push(chunk);
        }
        assert_eq!(
            tail,
            [SseError::UpstreamTimeout.frame().to_vec()],
            "stream {index}"
        );
    }
    eventually_within(LONG, "the three expiries are counted", || {
        proxy.pools().requests(Outcome::IdleTimeout) == 3
    })
    .await?;
    in_flight_drained(&proxy).await?;
    assert_eq!(
        engine.connections().len(),
        3,
        "only the three streams ever reached the zombie"
    );
    assert_no_check_ran(&only);
    Ok(())
}

// An idle zombie: with no traffic nothing but the canary can notice it, and it does after three
// failed checks, reason `check`, never `no_progress`. The pool has a second, working engine: once
// the zombie is out, all the traffic goes there and the zombie sees no request beyond its three
// canaries.
#[tokio::test]
async fn chaos_idle_zombie_is_ejected_by_the_canary() -> TestResult {
    let (engine, working) = (zombie(), healthy());
    let t0 = Instant::now();
    let proxy = start_proxy(
        &ConfigBuilder::new()
            .pool("main", &["m"], &[engine.addr(), working.addr()])
            .health_mode("generate")
            .health_interval(INTERVAL)
            .health_timeout(TIMEOUT)
            .build(),
    )
    .await;
    let dead = proxy.upstream_view(engine.addr())?;
    let alive = proxy.upstream_view(working.addr())?;

    eventually_within(LONG, "the canary ejects the zombie", || {
        dead.state() == UpstreamState::Ejected
    })
    .await?;
    // Ticks at 1, 2 and 3 intervals, and the third canary runs out of time `TIMEOUT` later.
    let expected = 3 * INTERVAL + TIMEOUT;
    let ejected_after = t0.elapsed();
    eprintln!("ejected by the canary after {ejected_after:?} (expected: {expected:?})");
    assert!(
        ejected_after >= expected && ejected_after < expected + SLACK,
        "ejected after {ejected_after:?}, expected about {expected:?}"
    );
    assert_ejected_only_for(&dead, EjectionReason::Check);
    assert_eq!(dead.health_checks(CheckResult::Fail), 3);
    assert_eq!(dead.health_checks(CheckResult::Ok), 0);
    assert_eq!(alive.state(), UpstreamState::Healthy);
    assert_eq!(proxy.pools().fail_static("main"), Some(false));
    for record in engine.connections() {
        assert!(
            record.request_head.starts_with(b"POST /v1/completions "),
            "the zombie was asked for a generation only, never for `/health`"
        );
    }
    assert_eq!(engine.connections().len(), 3);

    for attempt in 1..=6 {
        let (head, _) = exchange(&proxy, &chat(UNARY_BODY)).await?;
        assert_eq!(head.status, 200, "request {attempt}");
    }
    assert_eq!(
        engine.connections().len(),
        3,
        "an ejected zombie gets no traffic while another upstream is Healthy"
    );
    in_flight_drained(&proxy).await
}

// An ejected zombie returns after a canary pass and not before: a `200` from `GET /health` does not
// bring it back, the cooldown is waited out in full, and the first canary of the probation that
// follows, now answered, readmits it.
//
// The mock turns to answering its canary while the upstream is Ejected, about 1 s after the start
// and so well inside the 5 s of the first cooldown: a canary of the probation that failed would
// double the cooldown to 10 s.
#[tokio::test]
async fn chaos_zombie_returns_only_after_a_canary_pass() -> TestResult {
    let canary_passes = Arc::new(AtomicBool::new(false));
    let engine = zombie_with(Arc::clone(&canary_passes));
    let proxy = start_proxy(
        &ConfigBuilder::new()
            .default_pool("main")
            .prefixes(&["/"])
            .pool("main", &["m"], &[engine.addr()])
            .health_mode("generate")
            .health_interval(INTERVAL)
            .health_timeout(TIMEOUT)
            .build(),
    )
    .await;
    let only = proxy.upstream_view(engine.addr())?;

    eventually_within(LONG, "the canary ejects the zombie", || {
        only.state() == UpstreamState::Ejected
    })
    .await?;
    assert_ejected_only_for(&only, EjectionReason::Check);
    // The third canary reached the zombie before the ejection: the cooldown cannot end earlier
    // than `COOLDOWN` after this instant.
    let third_canary = engine
        .connections()
        .get(2)
        .ok_or("three canaries reached the zombie")?
        .accepted_at;

    // A `200` on `GET /health`, through the data plane as a light request, which is what a load
    // balancer or an operator sees of a hung engine.
    let health = RawClient::request("GET", "/health", &[("host", "p")], None);
    let (head, body) = exchange(&proxy, &health).await?;
    assert_eq!((head.status, body.as_slice()), (200, b"{}".as_slice()));
    assert!(
        engine
            .connections()
            .iter()
            .any(|record| record.request_head.starts_with(b"GET /health ")),
        "the `200` came from the zombie"
    );
    assert_eq!(
        only.state(),
        UpstreamState::Ejected,
        "a `200` from `/health` does not restore the zombie"
    );
    assert_eq!(only.health_checks(CheckResult::Ok), 0);

    canary_passes.store(true, Ordering::Release);
    eventually_within(LONG, "a canary pass readmits the zombie", || {
        only.state() == UpstreamState::Healthy
    })
    .await?;
    let returned_after = third_canary.elapsed();
    let latest = COOLDOWN + INTERVAL + TIMEOUT + SLACK;
    eprintln!(
        "back {returned_after:?} after its third canary (expected: the cooldown of {COOLDOWN:?}, \
         then the next tick)"
    );
    assert!(
        returned_after >= COOLDOWN && returned_after < latest,
        "back after {returned_after:?}, expected between {COOLDOWN:?} and {latest:?}"
    );
    assert_eq!(only.health_checks(CheckResult::Ok), 1, "one canary pass");
    assert_eq!(only.health_checks(CheckResult::Fail), 3);
    assert_ejected_only_for(&only, EjectionReason::Check);
    assert_eq!(proxy.pools().fail_static("main"), Some(false));
    let probes = engine
        .connections()
        .iter()
        .filter(|record| record.request_head.starts_with(b"GET /health "))
        .count();
    assert_eq!(
        probes, 1,
        "only the light request of this test asked `/health`"
    );
    in_flight_drained(&proxy).await
}

// An engine that answers every request with an instant `503` is not made healthy by answering: the
// `503` is no progress, three of them in a row eject it, and from then on it is not chosen, though
// it has the fewest requests in flight of the pool. The ejection is passive, so the checks are off.
#[tokio::test]
async fn chaos_upstream_answering_only_503_is_ejected_and_never_preferred() -> TestResult {
    let loading = Mock::start(|_| {
        read_then(Step::response(
            503,
            &[("content-type", "application/json")],
            br#"{"error":"model is loading"}"#,
        ))
    });
    let working = Mock::start_by_request(|_, request| {
        if is_stream(request) {
            vec![Step::SseHead, Step::Chunk(FIRST_EVENT.to_vec()), Step::Hold]
        } else {
            Step::response(200, &[], b"{}")
        }
    });
    let proxy = start_proxy(
        &ConfigBuilder::new()
            .pool("main", &["m"], &[loading.addr(), working.addr()])
            .health_mode("off")
            .build(),
    )
    .await;
    let sick = proxy.upstream_view(loading.addr())?;
    let well = proxy.upstream_view(working.addr())?;

    // The rotation sends some requests to each; the `503`s are relayed, not retried.
    let (mut unavailable, mut served) = (0, 0);
    for attempt in 1..=30 {
        if unavailable == 3 {
            break;
        }
        let (head, _) = exchange(&proxy, &chat(UNARY_BODY)).await?;
        match head.status {
            503 => unavailable += 1,
            200 => served += 1,
            other => return Err(format!("request {attempt}: unexpected status {other}").into()),
        }
    }
    assert_eq!(unavailable, 3, "the loading engine answered three requests");
    eventually_within(LONG, "the third `503` ejects the engine", || {
        sick.state() == UpstreamState::Ejected
    })
    .await?;
    assert_ejected_only_for(&sick, EjectionReason::NoProgress);
    assert_eq!(sick.connect_errors(), 0);
    assert_eq!(well.state(), UpstreamState::Healthy);
    assert_eq!(proxy.pools().fail_static("main"), Some(false));
    assert_eq!(loading.connections().len(), 3);

    // The working engine now carries two open streams, so the ejected one has the fewest
    // requests in flight: it would be the pick of least-in-flight if it were eligible.
    let mut streams = Vec::new();
    for _ in 0..2 {
        streams.push(open_stream(&proxy).await?);
    }
    assert_eq!((sick.in_flight(), well.in_flight()), (0, 2));
    for attempt in 1..=10 {
        let (head, _) = exchange(&proxy, &chat(UNARY_BODY)).await?;
        assert_eq!(
            head.status, 200,
            "request {attempt} went to the working engine"
        );
    }
    assert_eq!(
        loading.connections().len(),
        3,
        "the ejected engine is never preferred"
    );
    assert_eq!(working.connections().len(), served + 2 + 10);
    assert_eq!(sick.state(), UpstreamState::Ejected);
    assert_ejected_only_for(&sick, EjectionReason::NoProgress);
    Ok(())
}

/// Time between two events of the slow stream, under the 3 s of silence that make a failure count.
const BEAT: Duration = Duration::from_secs(1);

/// Events the slow stream emits; the `503`s come right after the fifth, at about 4 s, so that
/// each of them is more than 3 s after the first event and a few milliseconds after the latest.
const EVENTS: usize = 6;
const UNAVAILABLE_AFTER: usize = 5;
const UNAVAILABLE: usize = 3;

// A slow engine that is still generating is not ejected, though it answers three requests in a row
// with `503`. A stream produces an event every second, and the three `503`s follow one another
// right after the fifth event, with no progress between them to reset their count. Each one comes
// more than 3 s after the first event and a few milliseconds after the latest: no silence of 3 s
// precedes it, so it is not counted. Without the stream the same three `503`s eject (see
// `chaos_upstream_answering_only_503_is_ejected_and_never_preferred`); and if only the first
// event counted as progress, these would too.
#[tokio::test]
async fn chaos_slow_but_generating_upstream_is_never_ejected() -> TestResult {
    let beat = Arc::new(Notify::new());
    let script_beat = Arc::clone(&beat);
    let engine = Mock::start_by_request(move |_, request| {
        if is_stream(request) {
            let mut steps = vec![Step::SseHead];
            for index in 1..=EVENTS {
                steps.push(Step::WaitFor(Arc::clone(&script_beat)));
                steps.push(Step::Chunk(format!("data: {index}\n\n").into_bytes()));
            }
            steps.push(Step::Hold);
            steps
        } else {
            Step::response(503, &[], br#"{"error":"overloaded"}"#)
        }
    });
    // Passive only: a check would add traffic of its own to the clocks under test.
    let proxy = start_proxy(
        &ConfigBuilder::new()
            .pool("main", &["m"], &[engine.addr()])
            .health_mode("off")
            .build(),
    )
    .await;
    let only = proxy.upstream_view(engine.addr())?;

    let mut client = RawClient::connect(proxy.addr()).await?;
    client.set_timeout(LONG);
    client.send(&chat(STREAM_BODY)).await?;
    let mut beats = interval(BEAT);
    beats.set_missed_tick_behavior(MissedTickBehavior::Delay);

    let mut first_event_read = None;
    for index in 1..=EVENTS {
        beats.tick().await;
        beat.notify_one();
        if index == 1 {
            assert_eq!(client.read_head().await?.status, 200);
        }
        let event = client.read_chunk().await?;
        assert_eq!(event, Some(format!("data: {index}\n\n").into_bytes()));
        let first = *first_event_read.get_or_insert_with(Instant::now);
        if index != UNAVAILABLE_AFTER {
            continue;
        }

        for number in 1..=UNAVAILABLE {
            let since_first = first.elapsed();
            let (head, _) = exchange(&proxy, &chat(UNARY_BODY)).await?;
            assert_eq!(head.status, 503, "request {number}");
            eprintln!("503 number {number} came {since_first:?} after the first event");
            assert!(
                since_first >= SILENCE,
                "503 number {number} came {since_first:?} after the first event, inside the \
                 3 s window of the first event: it proves nothing about the later events"
            );
            assert_eq!(
                only.state(),
                UpstreamState::Healthy,
                "after 503 number {number}"
            );
            assert!(!only.suspect(), "a generating upstream is not suspect");
        }
        assert_eq!(
            engine.connections().len(),
            1 + UNAVAILABLE,
            "the stream and the three `503`s"
        );
    }

    assert_never_ejected(&only);
    assert_eq!(proxy.pools().fail_static("main"), Some(false));
    assert!(
        engine.connections()[0].closed.is_none(),
        "the stream is still open"
    );
    Ok(())
}

/// A request that only fills the slots of the pool: the mocks of the next test hold it.
const FILLER_BODY: &[u8] = br#"{"model":"m","filler":true}"#;

/// Fillers sent in all: least-in-flight splits them in halves, four on each upstream.
const FILLERS: u32 = 8;

/// Opens `FILLERS` held requests on `proxy`, one at a time so that each one lands before the next
/// is picked, and returns their clients.
async fn open_fillers(
    proxy: &ProxyHandle,
    upstreams: [&UpstreamView; 2],
) -> TestResult<Vec<RawClient>> {
    let mut clients = Vec::new();
    for sent in 1..=FILLERS {
        let mut client = RawClient::connect(proxy.addr()).await?;
        client.set_timeout(LONG);
        client.send(&chat(FILLER_BODY)).await?;
        clients.push(client);
        eventually_within(LONG, "the filler holds a slot", || {
            upstreams.iter().map(|view| view.in_flight()).sum::<u32>() == sent
        })
        .await?;
    }
    Ok(clients)
}

/// The zombie of the next test: it answers a filler once `gate` opens, and is otherwise the
/// zombie of the other tests, without a canary that ever passes.
fn zombie_with_fillers(gate: Arc<Notify>) -> Mock {
    Mock::start_by_request(move |_, request| {
        if request.body_contains(r#""filler""#) {
            let mut steps = vec![Step::WaitFor(Arc::clone(&gate))];
            steps.extend(Step::response(200, &[], b"{}"));
            steps
        } else if request.method() == "GET" {
            Step::response(200, &[], b"{}")
        } else if is_stream(request) {
            vec![Step::SseHead, Step::Chunk(FIRST_EVENT.to_vec()), Step::Hold]
        } else {
            vec![Step::Hold]
        }
    })
}

/// An engine that holds every request on `gate` until `released`, and answers it then.
fn engine_held_until(gate: Arc<Notify>, released: Arc<AtomicBool>) -> Mock {
    Mock::start_by_request(move |_, _| {
        let mut steps = Vec::new();
        if !released.load(Ordering::Acquire) {
            steps.push(Step::WaitFor(Arc::clone(&gate)));
        }
        steps.extend(Step::response(200, &[], b"{}"));
        steps
    })
}

/// Reads to its end the stream of a client whose upstream timed out: the error frame only.
async fn assert_ended_by_timeout_frame(streams: &mut [RawClient]) -> TestResult {
    for (index, client) in streams.iter_mut().enumerate() {
        let mut tail = Vec::new();
        while let Some(chunk) = client.read_chunk().await? {
            tail.push(chunk);
        }
        assert_eq!(
            tail,
            [SseError::UpstreamTimeout.frame().to_vec()],
            "stream {index}"
        );
    }
    Ok(())
}

/// Reads the answer of a request that waited on an upstream ejected at `ejected_at`: at once, a
/// `503` with `Retry-After` and the `upstream_ejected` error.
async fn assert_ended_by_ejection(client: &mut RawClient, ejected_at: Instant) -> TestResult {
    let head = client.read_head().await?;
    let ended_after = ejected_at.elapsed();
    eprintln!("the waiting request ended {ended_after:?} after the ejection (expected: at once)");
    assert!(
        ended_after < SLACK,
        "the waiting request ended {ended_after:?} after the ejection"
    );
    assert_eq!(head.status, 503);
    assert!(
        head.header("retry-after").is_some(),
        "the client is told when to retry"
    );
    let body = client.read_body_content_length(&head).await?;
    assert!(
        String::from_utf8_lossy(&body).contains(r#""code":"upstream_ejected""#),
        "body: {}",
        String::from_utf8_lossy(&body)
    );
    Ok(())
}

// The ejection of a zombie ends the requests waiting on it for a response head while another
// upstream is still Healthy, so the client retries at once instead of waiting for `ttft`. Here the
// zombie holds three silent streams and, behind them, a unary request waiting for its head. The
// streams' expiries on `inter_token_idle` are the three failures that eject it, with `no_progress`:
// the fourth request is not one of the failures but is ended by the ejection, with a `503` carrying
// `Retry-After` and an abortive close of its upstream connection. The pool is not fail-static
// because the second upstream is Healthy, which is what allows the waiting request to be ended:
// with the zombie alone (`chaos_zombie_with_three_streams_is_suspect_then_ejected`) nobody is
// ended.
//
// The healthy upstream holds four requests before the zombie gets any, so least-in-flight sends the
// four requests under test to the zombie; the zombie's own fillers are answered first. The fourth
// request is sent right after the streams, before the 3 s of silence make the zombie suspect and
// the pick avoids it.
#[tokio::test]
async fn chaos_zombie_ejection_ends_the_request_waiting_on_it() -> TestResult {
    let (zombie_gate, healthy_gate) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    let released = Arc::new(AtomicBool::new(false));
    let engine = zombie_with_fillers(Arc::clone(&zombie_gate));
    let working = engine_held_until(Arc::clone(&healthy_gate), Arc::clone(&released));
    let proxy = start_proxy(
        &ConfigBuilder::new()
            .pool("main", &["m"], &[engine.addr(), working.addr()])
            .inter_token_idle(IDLE)
            .health_mode("generate")
            .health_interval(Duration::from_secs(10))
            .health_timeout(Duration::from_secs(5))
            .build(),
    )
    .await;
    let (dead, alive) = (
        proxy.upstream_view(engine.addr())?,
        proxy.upstream_view(working.addr())?,
    );

    let mut fillers = open_fillers(&proxy, [&dead, &alive]).await?;
    assert_eq!((dead.in_flight(), alive.in_flight()), (4, 4));
    eventually_within(LONG, "the zombie answers its fillers", || {
        zombie_gate.notify_waiters();
        dead.in_flight() == 0
    })
    .await?;
    assert_eq!(
        alive.in_flight(),
        4,
        "the working engine still holds its own"
    );

    let mut streams = Vec::new();
    for _ in 0..3 {
        streams.push(open_stream(&proxy).await?);
    }
    let mut waiting = RawClient::connect(proxy.addr()).await?;
    waiting.set_timeout(LONG);
    waiting.send(&chat(UNARY_BODY)).await?;
    eventually_within(LONG, "the unary request reaches the zombie", || {
        dead.in_flight() == 4
    })
    .await?;
    assert_eq!(alive.in_flight(), 4);
    assert!(
        !dead.suspect(),
        "the unary request was picked before suspicion"
    );

    eventually_within(LONG, "the third idle expiry ejects the zombie", || {
        dead.state() == UpstreamState::Ejected
    })
    .await?;
    let ejected_at = Instant::now();
    assert_ejected_only_for(&dead, EjectionReason::NoProgress);
    assert_eq!(alive.state(), UpstreamState::Healthy);
    assert_eq!(proxy.pools().fail_static("main"), Some(false));

    assert_ended_by_ejection(&mut waiting, ejected_at).await?;
    eventually_within(
        LONG,
        "the request is counted as ended by the ejection",
        || proxy.pools().requests(Outcome::UpstreamEjected) == 1,
    )
    .await?;
    assert_ended_by_timeout_frame(&mut streams).await?;
    assert_eq!(proxy.pools().requests(Outcome::IdleTimeout), 3);
    let unary: Vec<usize> = engine
        .connections()
        .iter()
        .enumerate()
        .filter(|(_, record)| record.request_body == UNARY_BODY)
        .map(|(index, _)| index)
        .collect();
    assert_eq!(unary.len(), 1, "one connection carried the unary request");
    engine.wait_closed(unary[0], LONG).await?;
    assert_eq!(
        engine.close_kind(unary[0]).await,
        CloseKind::Reset,
        "the waiting request's upstream connection is reset"
    );

    // Everything the working engine held is answered, and it serves what comes next.
    released.store(true, Ordering::Release);
    eventually_within(LONG, "the working engine answers its held requests", || {
        healthy_gate.notify_waiters();
        alive.in_flight() == 0
    })
    .await?;
    let zombie_connections = engine.connections().len();
    let (head, _) = exchange(&proxy, &chat(UNARY_BODY)).await?;
    assert_eq!(head.status, 200);
    assert_eq!(
        engine.connections().len(),
        zombie_connections,
        "the ejected zombie got nothing more"
    );
    assert_eq!(
        working.connections().len(),
        5,
        "four fillers and this request"
    );
    for client in &mut fillers {
        assert_eq!(client.read_head().await?.status, 200);
    }
    in_flight_drained(&proxy).await
}
