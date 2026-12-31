//! Admission of routed requests: the per-upstream cap, the bounded queue, its deadline and the
//! shedding that follows.
//!
//! The mock holds the first requests behind gates, so "the cap is taken" and "a request waits in
//! the queue" are states the test observes through `pools()`, never through a timed pause.

use std::time::Duration;

use tokio::time::Instant;

use crate::common::{
    CloseKind, ConfigBuilder, IO_TIMEOUT, ProxyHandle, RawClient, TestResult, client_sending,
    counted_once, eventually, in_flight_drained, post_x, start_proxy,
};
use crate::{
    GATED_BODY, Gated, MAX_BODY, answered, assert_overloaded, held_forever, read_response,
};
use pinchline::metrics::Outcome;

/// One pool, the default one, in front of `gated`, with the given admission settings.
async fn admission_proxy(
    gated: &Gated,
    max_in_flight: u32,
    max_queue_depth: u32,
    queue_timeout: Duration,
    ttft: Duration,
) -> ProxyHandle {
    start_proxy(
        &ConfigBuilder::new()
            .default_pool("main")
            .pool("main", &[], &[gated.mock.addr()])
            .max_body_bytes(MAX_BODY)
            .max_in_flight(max_in_flight)
            .max_queue_depth(max_queue_depth)
            .queue_timeout(queue_timeout)
            .ttft(ttft)
            .build(),
    )
    .await
}

/// A streaming request, so the head deadline is `ttft`.
fn stream_request() -> Vec<u8> {
    post_x(br#"{"model":"m","stream":true}"#)
}

/// Sends `request` and waits until the mock holds it at its gate: the request holds a slot.
async fn holding(proxy: &ProxyHandle, gated: &Gated, request: &[u8]) -> TestResult<RawClient> {
    let before = gated.mock.connections().len();
    let client = client_sending(proxy, request).await?;
    gated.mock.wait_accepted(before + 1, IO_TIMEOUT).await?;
    Ok(client)
}

/// Sends `request` and waits until it sits in the queue.
async fn queued(proxy: &ProxyHandle, request: &[u8], depth: u64) -> TestResult<RawClient> {
    let client = client_sending(proxy, request).await?;
    let pools = proxy.pools();
    eventually("the request waits in the queue", || pools.queued() == depth).await?;
    Ok(client)
}

// A request that finds no free slot waits in the queue and, when none frees up within
// `queue_timeout`, gets `503 server_overloaded` + `Retry-After`, outcome `shed_queue_timeout`,
// without ever reaching the engine; its position is given back.
#[tokio::test]
async fn queue_timeout_sheds_503_with_retry_after() -> TestResult {
    const QUEUE_TIMEOUT: Duration = Duration::from_millis(200);
    let gated = Gated::start(1, held_forever);
    let proxy = admission_proxy(&gated, 1, 4, QUEUE_TIMEOUT, Duration::from_secs(60)).await;
    let mut holder = holding(&proxy, &gated, &post_x(b"{}")).await?;
    let budget = proxy.budget();
    eventually("the holder's body reached the engine", || {
        budget.used() == 0
    })
    .await?;

    let t0 = Instant::now();
    let mut waiter = queued(&proxy, &post_x(b"{}"), 1).await?;
    assert!(
        budget.used() > 0,
        "a queued request holds its body reservation while waiting"
    );
    let (head, body) = read_response(&mut waiter).await?;
    let elapsed = t0.elapsed();

    assert_overloaded(&head, &body, "queue timeout")?;
    assert!(
        elapsed >= QUEUE_TIMEOUT,
        "shed after {elapsed:?}, before the queue timeout of {QUEUE_TIMEOUT:?}"
    );
    counted_once(&proxy, Outcome::ShedQueueTimeout).await?;
    assert_eq!(proxy.pools().requests(Outcome::ShedQueueFull), 0);
    assert_eq!(proxy.pools().queued(), 0, "the position is given back");
    assert_eq!(
        budget.used(),
        0,
        "shedding a queued request releases its body reservation"
    );
    assert_eq!(
        gated.mock.connections().len(),
        1,
        "the shed request never reached the engine"
    );

    gated.release_all();
    let (head, body) = read_response(&mut holder).await?;
    assert_eq!(head.status, 200);
    assert_eq!(body, GATED_BODY);
    in_flight_drained(&proxy).await
}

// With the slot taken and the queue full, the next request is shed at once with
// `503` + `Retry-After`, outcome `shed_queue_full`, while the queued one keeps its place and is
// served when the slot frees up.
#[tokio::test]
async fn full_queue_sheds_503_at_once() -> TestResult {
    // Far beyond `IO_TIMEOUT`: a shed that waited for it would fail the read, not pass late.
    const QUEUE_TIMEOUT: Duration = Duration::from_secs(30);
    let gated = Gated::start(1, answered);
    let proxy = admission_proxy(&gated, 1, 1, QUEUE_TIMEOUT, Duration::from_secs(60)).await;
    let mut holder = holding(&proxy, &gated, &post_x(b"{}")).await?;
    let mut waiter = queued(&proxy, &post_x(b"{}"), 1).await?;

    let mut shed = client_sending(&proxy, &post_x(b"{}")).await?;
    let (head, body) = read_response(&mut shed).await?;

    assert_overloaded(&head, &body, "queue full")?;
    counted_once(&proxy, Outcome::ShedQueueFull).await?;
    assert_eq!(proxy.pools().requests(Outcome::ShedQueueTimeout), 0);
    assert_eq!(
        proxy.pools().queued(),
        1,
        "the queued request keeps its place"
    );
    assert_eq!(gated.mock.connections().len(), 1);

    gated.release_all();
    let (head, body) = read_response(&mut holder).await?;
    assert_eq!((head.status, body.as_slice()), (200, GATED_BODY));
    let (head, body) = read_response(&mut waiter).await?;
    assert_eq!(
        (head.status, body.as_slice()),
        (200, b"answered".as_slice()),
        "the queued request is served once the slot frees up"
    );
    assert_eq!(gated.mock.connections().len(), 2);
    in_flight_drained(&proxy).await
}

// Bytes after the body stop hyper from noticing that the client left, so a queued request whose
// client is gone is bounded by `queue_timeout`: it is shed as `shed_queue_timeout`, not counted as
// an abort, and never reaches the engine.
#[tokio::test]
async fn trailing_crlf_while_queued_is_bounded_by_queue_timeout() -> TestResult {
    let gated = Gated::start(1, held_forever);
    let proxy = admission_proxy(
        &gated,
        1,
        4,
        Duration::from_millis(300),
        Duration::from_secs(60),
    )
    .await;
    let _holder = holding(&proxy, &gated, &post_x(b"{}")).await?;

    let mut request = stream_request();
    request.extend_from_slice(b"\r\n");
    let waiter = queued(&proxy, &request, 1).await?;
    // Without the trailing CRLF this close would be an immediate `client_aborted`.
    drop(waiter);

    counted_once(&proxy, Outcome::ShedQueueTimeout).await?;
    assert_eq!(proxy.pools().requests(Outcome::ClientAborted), 0);
    let pools = proxy.pools();
    eventually("the position is given back", || pools.queued() == 0).await?;
    assert_eq!(
        gated.mock.connections().len(),
        1,
        "the departed request never reached the engine"
    );
    Ok(())
}

// When a slot frees up before `queue_timeout`, the departed client's request is dispatched, and
// `ttft` is then the bound that resets the upstream.
#[tokio::test]
async fn trailing_crlf_queued_then_dispatched_is_bounded_by_ttft() -> TestResult {
    let gated = Gated::start(1, held_forever);
    let proxy = admission_proxy(
        &gated,
        1,
        4,
        Duration::from_secs(30),
        Duration::from_millis(300),
    )
    .await;
    let mut holder = holding(&proxy, &gated, &post_x(b"{}")).await?;

    let mut request = stream_request();
    request.extend_from_slice(b"\r\n");
    let waiter = queued(&proxy, &request, 1).await?;
    drop(waiter);
    gated.release_all();
    let (head, _) = read_response(&mut holder).await?;
    assert_eq!(head.status, 200);

    // The departed request takes the freed slot and goes to the engine, which holds it.
    gated.mock.wait_accepted(2, IO_TIMEOUT).await?;
    counted_once(&proxy, Outcome::TtftTimeout).await?;
    assert_eq!(proxy.pools().requests(Outcome::ClientAborted), 0);
    assert_eq!(proxy.pools().requests(Outcome::ShedQueueTimeout), 0);
    gated.mock.wait_closed(1, IO_TIMEOUT).await?;
    assert_eq!(gated.mock.close_kind(1).await, CloseKind::Reset);
    in_flight_drained(&proxy).await
}

// With `cap + depth + k` concurrent requests, exactly `cap` reach the engine, exactly `depth` wait
// and exactly `k` are shed with `503`; once the engine answers, the queued ones are served and
// nothing else is shed.
#[tokio::test]
async fn admission_caps_are_exact_under_a_gate() -> TestResult {
    const CAP: usize = 3;
    const DEPTH: usize = 4;
    const SHED: usize = 2;
    const TOTAL: usize = CAP + DEPTH + SHED;
    let gated = Gated::start(CAP + DEPTH, answered);
    let proxy = admission_proxy(
        &gated,
        u32::try_from(CAP)?,
        u32::try_from(DEPTH)?,
        Duration::from_secs(30),
        Duration::from_secs(60),
    )
    .await;
    let pools = proxy.pools();

    let mut clients = Vec::with_capacity(TOTAL);
    for _ in 0..TOTAL {
        clients.push(client_sending(&proxy, &post_x(b"{}")).await?);
    }
    eventually("the cap is taken, the queue full, the rest shed", || {
        pools.queued() == u64::try_from(DEPTH).unwrap_or(u64::MAX)
            && proxy.pools().requests(Outcome::ShedQueueFull) == u64::try_from(SHED).unwrap_or(0)
            && gated.mock.connections().len() >= CAP
    })
    .await?;

    // Connections the engine accepted, never the open ones: a closed one still counts.
    assert_eq!(
        gated.mock.connections().len(),
        CAP,
        "exactly the cap reached the engine"
    );
    assert_eq!(pools.in_flight(), u64::try_from(CAP)?);

    gated.release_all();
    let mut statuses = Vec::with_capacity(TOTAL);
    for client in &mut clients {
        statuses.push(read_response(client).await?.0.status);
    }
    let served = statuses.iter().filter(|status| **status == 200).count();
    let shed = statuses.iter().filter(|status| **status == 503).count();
    assert_eq!((served, shed), (CAP + DEPTH, SHED), "statuses {statuses:?}");
    assert_eq!(gated.mock.connections().len(), CAP + DEPTH);
    assert_eq!(
        proxy.pools().requests(Outcome::ShedQueueFull),
        u64::try_from(SHED)?,
        "nothing else was shed"
    );
    in_flight_drained(&proxy).await
}

// The view counts the slots held on every upstream, each upstream's own figure apart from its light
// requests. Two upstreams with one slot each, both held.
#[tokio::test]
async fn the_view_counts_the_slots_of_every_upstream() -> TestResult {
    let first = Gated::start(1, answered);
    let second = Gated::start(1, answered);
    let proxy = start_proxy(
        &ConfigBuilder::new()
            .default_pool("main")
            .pool("main", &[], &[first.mock.addr(), second.mock.addr()])
            .max_body_bytes(MAX_BODY)
            .max_in_flight(1)
            .build(),
    )
    .await;
    let mut clients = Vec::with_capacity(2);
    for _ in 0..2 {
        clients.push(client_sending(&proxy, &post_x(b"{}")).await?);
    }
    first.mock.wait_accepted(1, IO_TIMEOUT).await?;
    second.mock.wait_accepted(1, IO_TIMEOUT).await?;
    let pools = proxy.pools();

    assert_eq!(pools.in_flight(), 2, "the slots of both upstreams add up");
    for gated in [&first, &second] {
        let id = gated.mock.addr().to_string();
        let view = proxy.upstream_view(gated.mock.addr())?;
        assert_eq!(view.in_flight(), 1, "{id}: its slot");
        assert_eq!(view.light(), 0, "{id}: no light request");
    }

    first.release_all();
    second.release_all();
    for client in &mut clients {
        let (head, body) = read_response(client).await?;
        assert_eq!((head.status, body.as_slice()), (200, GATED_BODY));
    }
    in_flight_drained(&proxy).await
}
