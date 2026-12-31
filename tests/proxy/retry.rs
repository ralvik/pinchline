//! The connect retry of routed and light requests.
//!
//! A pool of a dead upstream (a closed port) and a live mock. A request held on the live one
//! makes the next pick, routed or light, choose the dead one by its lower `in_flight`, so the
//! first attempt fails there without depending on the rotation. The dead upstream never reaches
//! the three consecutive failures that would eject it and turn a `502` into a `503`.

use std::net::SocketAddr;

use rlimit::Resource;

use crate::common::skip::skip_or_fail;
use crate::common::{
    ConfigBuilder, IO_TIMEOUT, Mock, ProxyHandle, RawClient, TestResult, client_sending,
    closed_port, counted_once, error_body, eventually, exchange, header_values, in_flight_drained,
    post_x, request_line_and_headers, start_proxy,
};
use crate::{GATED_BODY, Gated, MAX_BODY, answered, assert_overloaded, read_response};
use pinchline::metrics::Outcome;
use pinchline::reply;
use pinchline::state::UpstreamState;

fn light_get() -> Vec<u8> {
    RawClient::request("GET", "/v1/models", &[("host", "p")], None)
}

/// The default pool `main` of `upstreams`, in order, with `max_in_flight`.
async fn pool_proxy(upstreams: &[SocketAddr], max_in_flight: u32) -> ProxyHandle {
    start_proxy(
        &ConfigBuilder::new()
            .default_pool("main")
            .pool("main", &[], upstreams)
            .max_body_bytes(MAX_BODY)
            .max_in_flight(max_in_flight)
            .build(),
    )
    .await
}

/// Failed connect attempts on `upstream` so far.
fn connect_errors(proxy: &ProxyHandle, upstream: SocketAddr) -> TestResult<u64> {
    Ok(proxy.upstream_view(upstream)?.connect_errors())
}

/// Sends a routed request and waits until the live mock holds it at its gate.
///
/// The request may try `dead` first and land on `live` through the retry: either way it ends
/// holding a slot on `live`.
async fn held_on_live(proxy: &ProxyHandle, live: &Gated) -> TestResult<RawClient> {
    let client = client_sending(proxy, &post_x(b"{}")).await?;
    live.mock.wait_accepted(1, IO_TIMEOUT).await?;
    Ok(client)
}

/// Asserts that connection `idx` of `mock` carried `Host` set to the mock's own authority.
fn assert_own_host(mock: &Mock, idx: usize) -> TestResult {
    let record = &mock.connections()[idx];
    let (_, headers) = request_line_and_headers(&record.request_head)?;
    let own = mock.addr().to_string();
    assert_eq!(
        header_values(&headers, "host"),
        [own.as_str()],
        "the retried request names the upstream it went to, not the one that failed"
    );
    Ok(())
}

// A routed request whose connect fails is retried once on another upstream, which receives it with
// its own `Host`; the failure is counted on the dead upstream once.
#[tokio::test]
async fn failed_connect_is_retried_once_on_another_upstream() -> TestResult {
    let refused = closed_port()?;
    let dead = refused.addr();
    let live = Gated::start(1, answered);
    let proxy = pool_proxy(&[dead, live.mock.addr()], 2).await;
    let mut holder = held_on_live(&proxy, &live).await?;
    let baseline = connect_errors(&proxy, dead)?;

    let payload = br#"{"model":"m","messages":[{"role":"user","content":"retried payload"}]}"#;
    let (head, body) = exchange(&proxy, &post_x(payload)).await?;

    assert_eq!(head.status, 200);
    assert_eq!(body, b"answered");
    assert_eq!(
        connect_errors(&proxy, dead)?,
        baseline + 1,
        "one attempt on dead"
    );
    assert_eq!(live.mock.connections().len(), 2);
    assert_own_host(&live.mock, 1)?;
    assert_eq!(
        live.mock.connections()[1].request_body,
        payload,
        "the retried request forwards the body byte-identical"
    );
    assert_eq!(proxy.pools().requests(Outcome::UpstreamConnectFailed), 0);

    live.release_all();
    let (head, body) = read_response(&mut holder).await?;
    assert_eq!((head.status, body.as_slice()), (200, GATED_BODY));
    in_flight_drained(&proxy).await
}

// A light request whose connect fails is retried once on another upstream it may use, with that
// upstream's own `Host`.
#[tokio::test]
async fn failed_light_connect_is_retried_once_on_another_upstream() -> TestResult {
    let refused = closed_port()?;
    let dead = refused.addr();
    let live = Gated::start(1, answered);
    let proxy = pool_proxy(&[dead, live.mock.addr()], 2).await;
    let mut holder = held_on_live(&proxy, &live).await?;
    let baseline = connect_errors(&proxy, dead)?;

    let (head, body) = exchange(&proxy, &light_get()).await?;

    assert_eq!(head.status, 200);
    assert_eq!(body, b"answered");
    assert_eq!(
        connect_errors(&proxy, dead)?,
        baseline + 1,
        "one attempt on dead"
    );
    assert_eq!(live.mock.connections().len(), 2);
    assert_own_host(&live.mock, 1)?;
    assert!(
        live.mock.connections()[1].request_body.is_empty(),
        "a retried light GET carries no body"
    );
    assert_eq!(proxy.pools().requests(Outcome::UpstreamConnectFailed), 0);

    live.release_all();
    let (head, _) = read_response(&mut holder).await?;
    assert_eq!(head.status, 200);
    in_flight_drained(&proxy).await
}

// When the retry finds other upstreams but none with a free slot, the answer is the capacity shed
// `503` + `Retry-After` (`shed_queue_full`), not a `502`; the retry never queues.
#[tokio::test]
async fn retry_with_other_upstreams_full_sheds_503() -> TestResult {
    let refused = closed_port()?;
    let dead = refused.addr();
    let live = Gated::start(1, answered);
    let proxy = pool_proxy(&[dead, live.mock.addr()], 1).await;
    let mut holder = held_on_live(&proxy, &live).await?;
    let baseline = connect_errors(&proxy, dead)?;

    let (head, body) = exchange(&proxy, &post_x(b"{}")).await?;

    assert_overloaded(&head, &body, "retry with the others full")?;
    counted_once(&proxy, Outcome::ShedQueueFull).await?;
    assert_eq!(proxy.pools().requests(Outcome::UpstreamConnectFailed), 0);
    assert_eq!(connect_errors(&proxy, dead)?, baseline + 1);
    assert_eq!(
        live.mock.connections().len(),
        1,
        "the full upstream is not dialed"
    );
    assert_eq!(proxy.pools().queued(), 0, "the retry never queues");

    live.release_all();
    let (head, _) = read_response(&mut holder).await?;
    assert_eq!(head.status, 200);
    in_flight_drained(&proxy).await
}

// With no other upstream to retry on, a failed connect is `502 upstream_unavailable`, for a routed
// and for a light request, and the failed upstream is not tried a second time.
#[tokio::test]
async fn retry_without_other_upstream_answers_502() -> TestResult {
    let refused = closed_port()?;
    let dead = refused.addr();
    let proxy = pool_proxy(&[dead], 4).await;

    for (what, request, attempts) in [("routed", post_x(b"{}"), 1), ("light", light_get(), 2)] {
        let (head, body) = exchange(&proxy, &request).await?;
        assert_eq!(head.status, 502, "{what}");
        assert_eq!(
            body,
            error_body(reply::Error::UpstreamUnavailable),
            "{what}"
        );
        assert_eq!(
            connect_errors(&proxy, dead)?,
            attempts,
            "{what}: one attempt per request, none repeated on the same upstream"
        );
    }
    let pools = proxy.pools();
    eventually("both failures are counted", || {
        proxy.pools().requests(Outcome::UpstreamConnectFailed) == 2
    })
    .await?;
    let view = pools
        .upstream(&dead.to_string())
        .ok_or("dead is in the view")?;
    assert_eq!(
        view.state(),
        UpstreamState::Healthy,
        "two failures do not eject"
    );
    assert_eq!(proxy.pools().requests(Outcome::ShedQueueFull), 0);
    in_flight_drained(&proxy).await
}

// When the retry of a light request finds the other upstreams at the light cap, the answer is
// `503` + `Retry-After` with outcome `shed_light_cap`.
//
// `first` starts alive so that 64 light requests fill both caps exactly (an upstream at the cap
// is skipped). Then its listener goes away with its requests: it is Healthy, with no failure
// yet, and refuses the next connect, while `live` stays at the cap.
#[tokio::test]
async fn light_retry_with_others_at_light_cap_sheds_503() -> TestResult {
    const CAP: usize = 32;
    // 64 concurrent exchanges hold 256 sockets (client, proxy downstream/upstream, mock) plus
    // listeners and stdio, which exceeds macOS's default soft RLIMIT_NOFILE of 256.
    const NEEDED_NOFILE: u64 = 512;
    let (soft_nofile, _) = Resource::NOFILE.get()?;
    if soft_nofile < NEEDED_NOFILE {
        return skip_or_fail(&format!(
            "needs at least {NEEDED_NOFILE} open files for 64 concurrent light exchanges, soft limit is {soft_nofile}"
        ));
    }
    let first = Gated::start(CAP, answered);
    let live = Gated::start(CAP, answered);
    let first_addr = first.mock.addr();
    let proxy = pool_proxy(&[first_addr, live.mock.addr()], 4).await;
    let pools = proxy.pools();

    let mut clients = Vec::with_capacity(2 * CAP);
    for _ in 0..2 * CAP {
        clients.push(client_sending(&proxy, &light_get()).await?);
    }
    first.mock.wait_accepted(CAP, IO_TIMEOUT).await?;
    live.mock.wait_accepted(CAP, IO_TIMEOUT).await?;
    assert_eq!(pools.light(), u64::try_from(2 * CAP)?, "both caps are full");
    for addr in [first_addr, live.mock.addr()] {
        let view = proxy.upstream_view(addr)?;
        assert_eq!(view.light(), u32::try_from(CAP)?, "{addr}: at the cap");
        assert_eq!(view.in_flight(), 0, "{addr}: light requests hold no slot");
    }

    // Dropping the mock closes its listener and every connection it accepted.
    drop(first);
    let first_id = first_addr.to_string();
    eventually("the requests of `first` are released", || {
        pools
            .upstream(&first_id)
            .is_some_and(|view| view.light() == 0)
    })
    .await?;
    let baseline = connect_errors(&proxy, first_addr)?;

    let (head, body) = exchange(&proxy, &light_get()).await?;

    assert_overloaded(&head, &body, "light retry at the cap")?;
    counted_once(&proxy, Outcome::ShedLightCap).await?;
    assert_eq!(
        connect_errors(&proxy, first_addr)?,
        baseline + 1,
        "the first attempt went to `first`"
    );
    assert_eq!(
        live.mock.connections().len(),
        CAP,
        "`live` at its cap is not dialed"
    );
    assert_eq!(proxy.pools().requests(Outcome::UpstreamConnectFailed), 0);

    live.release_all();
    drop(clients);
    in_flight_drained(&proxy).await
}
