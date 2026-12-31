//! Integration tests of light requests.
//!
//! A light request is a `GET`, `HEAD` or `OPTIONS` without a body. It reserves no body budget,
//! takes no admission slot, goes to the upstream of `default_pool` with the lowest `in_flight`
//! (ties broken by rotation) and is capped at 32 concurrent requests per upstream.
//!
//! The mock holds each response until the test releases it, so "running" is a state the test
//! can observe on the mock side. One current-thread runtime, real sockets, time never paused;
//! nothing sleeps except the negative-absence wait proving `request_total` does not fire and the
//! two 10 s fixed-deadline tests against a stalled mock.

mod common;

use std::io;
use std::sync::Arc;
use std::time::Duration;

use common::{
    CloseHow, CloseKind, ConfigBuilder, Head, IO_TIMEOUT, Mock, ProxyHandle, RawClient, Step,
    TestResult, assert_chunk_cut, closed_port, counted_once, error_body, eventually, exchange,
    in_flight_drained, read_then, start_proxy,
};
use pinchline::metrics::Outcome;
use pinchline::reply;
use tokio::sync::Notify;
use tokio::time::{Instant, interval};

/// Concurrent light requests allowed on one upstream.
const CAP: usize = 32;
/// Connections of one test that the mock can hold: more than any test opens.
const GATES: usize = 4 * CAP;

/// Steps of an engine that reads the request, waits for `gate`, then answers `200` with no body.
///
/// Valid for `GET`, `HEAD` and `OPTIONS` alike.
fn held(gate: Arc<Notify>) -> Vec<Step> {
    let mut steps = read_then(vec![Step::WaitFor(gate)]);
    steps.extend(answer());
    steps
}

fn answer() -> Vec<Step> {
    vec![Step::head(200, &[("content-length", "0")])]
}

/// A mock whose connections `0..count` run the steps their own gate unlocks; later ones answer
/// at once.
struct GatedMock {
    mock: Mock,
    gates: Vec<Arc<Notify>>,
}

impl GatedMock {
    /// `held_script` builds the script of a held connection from its gate.
    fn holding(count: usize, held_script: fn(Arc<Notify>) -> Vec<Step>) -> Self {
        let gates: Vec<Arc<Notify>> = (0..GATES).map(|_| Arc::new(Notify::new())).collect();
        let script_gates = gates.clone();
        let mock = Mock::start(move |idx| match script_gates.get(idx) {
            Some(gate) if idx < count => held_script(Arc::clone(gate)),
            _ => read_then(answer()),
        });
        Self { mock, gates }
    }

    /// The first [`CAP`] connections are held, each before its `200` head.
    fn start() -> Self {
        Self::held(CAP)
    }

    /// A mock whose connections `0..count` wait for their gate before answering, whatever `CAP`
    /// is.
    fn held(count: usize) -> Self {
        Self::holding(count, held)
    }

    /// A mock whose connections `0..count` send the head and a part of the body, then keep the
    /// body open until their gate is released.
    ///
    /// This is the state the light cap must count: the upstream has answered, the exchange is not
    /// over (the cap covers "dispatch to the last byte").
    fn partial(count: usize) -> Self {
        Self::holding(count, partial_body)
    }

    fn release_all(&self, count: usize) {
        for gate in self.gates.iter().take(count) {
            gate.notify_one();
        }
    }
}

async fn proxy_for(mock: &Mock) -> ProxyHandle {
    start_proxy(
        &ConfigBuilder::new()
            .pool("main", &[], &[mock.addr()])
            .default_pool("main")
            .build(),
    )
    .await
}

/// Sends `requests` on one new connection each and waits until the mock holds all of them.
async fn start_held(
    proxy: &ProxyHandle,
    held: &GatedMock,
    requests: &[Vec<u8>],
) -> TestResult<Vec<RawClient>> {
    // `wait_accepted` counts every connection the mock ever accepted, so a later round must
    // wait for its own requests on top of the earlier ones.
    let before = held.mock.connections().len();
    let mut clients = Vec::new();
    for request in requests {
        let mut client = RawClient::connect(proxy.addr()).await?;
        client.send(request).await?;
        clients.push(client);
    }
    held.mock
        .wait_accepted(before + requests.len(), IO_TIMEOUT)
        .await?;
    Ok(clients)
}

fn light(method: &str) -> Vec<u8> {
    RawClient::request(method, "/v1/models", &[("host", "p")], None)
}

async fn read_response(client: &mut RawClient) -> io::Result<Head> {
    let head = client.read_head().await?;
    client.read_body_content_length(&head).await?;
    Ok(head)
}

/// The 33rd light request gets the shed refusal, and the proxy never connects for it.
async fn assert_shed(
    proxy: &ProxyHandle,
    request: &[u8],
    connections: usize,
    mock: &Mock,
) -> TestResult {
    let (head, body) = exchange(proxy, request).await?;
    assert_eq!(head.status, 503);
    let retry_after: u32 = head
        .header("retry-after")
        .ok_or("a shed request carries Retry-After")?
        .parse()?;
    assert!(
        (1..=3).contains(&retry_after),
        "Retry-After is 1, 2 or 3 seconds, got {retry_after}"
    );
    assert_eq!(body, error_body(reply::Error::ServerOverloaded));
    assert_eq!(
        mock.connections().len(),
        connections,
        "the shed request must not reach the engine"
    );
    Ok(())
}

// Light requests reserve no body budget.
#[tokio::test]
async fn light_request_reserves_no_budget() -> TestResult {
    let held = GatedMock::held(3);
    let proxy = proxy_for(&held.mock).await;
    let budget = proxy.budget();

    let mut clients = start_held(
        &proxy,
        &held,
        &[light("GET"), light("HEAD"), light("OPTIONS")],
    )
    .await?;

    assert_eq!(
        proxy.pools().light(),
        3,
        "precondition: the three requests are running, their responses held"
    );
    assert_eq!(proxy.pools().in_flight(), 0, "light requests take no slot");
    assert_eq!(budget.used(), 0, "light requests hold no body budget");
    held.release_all(3);
    for client in &mut clients {
        assert_eq!(read_response(client).await?.status, 200);
    }
    in_flight_drained(&proxy).await?;
    assert_eq!(budget.used(), 0);
    Ok(())
}

// Light requests go to the upstreams of `default_pool` only, and are spread over them: with no slot
// held anywhere, the rotation alternates between two idle upstreams.
#[tokio::test]
async fn light_requests_are_spread_over_the_upstreams_of_default_pool() -> TestResult {
    let answer_steps = |_| read_then(answer());
    let first = Mock::start(answer_steps);
    let second = Mock::start(answer_steps);
    let other = Mock::start(answer_steps);
    let config = ConfigBuilder::new()
        .pool("other", &["m"], &[other.addr()])
        .pool("main", &[], &[first.addr(), second.addr()])
        .default_pool("main")
        .build();
    let proxy = start_proxy(&config).await;

    for method in ["GET", "HEAD", "OPTIONS", "GET"] {
        let mut client = RawClient::connect(proxy.addr()).await?;
        client.send(&light(method)).await?;
        assert_eq!(client.read_head().await?.status, 200, "{method}");
    }

    assert_eq!(
        (first.connections().len(), second.connections().len()),
        (2, 2),
        "four picks among idle upstreams alternate over the two"
    );
    assert!(
        other.connections().is_empty(),
        "a light request never goes to another pool"
    );
    Ok(())
}

// A light request goes to the upstream with the lowest `in_flight`, so while a routed request holds
// a slot on one upstream, every light request goes to the other.
#[tokio::test]
async fn light_requests_avoid_the_upstream_holding_a_slot() -> TestResult {
    // On each mock, connection 0 waits for its gate; later connections answer at once.
    let left = GatedMock::held(1);
    let right = GatedMock::held(1);
    let config = ConfigBuilder::new()
        .pool("main", &[], &[left.mock.addr(), right.mock.addr()])
        .default_pool("main")
        .build();
    let proxy = start_proxy(&config).await;
    let routed = RawClient::request("POST", "/v1/x", &[("host", "p")], Some(b"{}"));
    let mut holder = RawClient::connect(proxy.addr()).await?;
    holder.send(&routed).await?;
    eventually("the routed request reached one upstream", || {
        left.mock.connections().len() + right.mock.connections().len() == 1
    })
    .await?;
    let (busy, idle) = if left.mock.connections().len() == 1 {
        (&left, &right)
    } else {
        (&right, &left)
    };
    assert_eq!(
        proxy.pools().in_flight(),
        1,
        "the routed request holds a slot"
    );

    // The first light request is held at connection 0 of the idle upstream, the others answer.
    let mut first_light = RawClient::connect(proxy.addr()).await?;
    first_light.send(&light("GET")).await?;
    idle.mock.wait_accepted(1, IO_TIMEOUT).await?;
    for method in ["GET", "HEAD", "OPTIONS"] {
        let mut client = RawClient::connect(proxy.addr()).await?;
        client.send(&light(method)).await?;
        assert_eq!(client.read_head().await?.status, 200, "{method}");
    }

    assert_eq!(busy.mock.connections().len(), 1, "only the routed request");
    assert_eq!(idle.mock.connections().len(), 4, "every light request");
    left.release_all(1);
    right.release_all(1);
    assert_eq!(read_response(&mut holder).await?.status, 200);
    assert_eq!(read_response(&mut first_light).await?.status, 200);
    in_flight_drained(&proxy).await
}

// Without `default_pool` a light request is `404 no_route`.
#[tokio::test]
async fn light_request_without_default_pool_is_no_route() -> TestResult {
    let engine = Mock::start(|_| vec![Step::ReadHead]);
    let config = ConfigBuilder::new()
        .pool("only", &["m"], &[engine.addr()])
        .build();
    let proxy = start_proxy(&config).await;

    for method in ["GET", "OPTIONS"] {
        let (head, body) = exchange(&proxy, &light(method)).await?;
        assert_eq!(head.status, 404, "{method}");
        assert_eq!(body, error_body(reply::Error::NoRoute), "{method}");
    }
    let mut client = RawClient::connect(proxy.addr()).await?;
    client.send(&light("HEAD")).await?;
    assert_eq!(client.read_head().await?.status, 404, "HEAD");
    assert!(engine.connections().is_empty());
    Ok(())
}

// At most 32 light requests run at once on one upstream; the 33rd gets `503 server_overloaded` with
// `Retry-After`, outcome `shed_light_cap`, and the others complete.
#[tokio::test]
async fn thirty_third_light_request_gets_503_with_retry_after() -> TestResult {
    let held = GatedMock::start();
    let proxy = proxy_for(&held.mock).await;
    let requests = vec![light("GET"); CAP];
    let mut clients = start_held(&proxy, &held, &requests).await?;

    assert_shed(&proxy, &light("GET"), CAP, &held.mock).await?;
    counted_once(&proxy, Outcome::ShedLightCap).await?;

    held.release_all(CAP);
    for client in &mut clients {
        assert_eq!(
            read_response(client).await?.status,
            200,
            "the held requests complete"
        );
    }
    assert_eq!(
        proxy.pools().requests(Outcome::ShedLightCap),
        1,
        "only the 33rd was shed"
    );
    Ok(())
}

// The 32 are counted whatever the method, `HEAD` and `OPTIONS` included, and a `GET` that announces
// `Content-Length: 0` is light too.
#[tokio::test]
async fn head_options_and_empty_get_count_toward_the_light_cap() -> TestResult {
    let held = GatedMock::start();
    let proxy = proxy_for(&held.mock).await;
    let empty_get = RawClient::request(
        "GET",
        "/v1/models",
        &[("host", "p"), ("content-length", "0")],
        None,
    );
    let mut requests = Vec::new();
    for n in 0..CAP {
        requests.push(match n % 4 {
            0 => light("GET"),
            1 => light("HEAD"),
            2 => light("OPTIONS"),
            _ => empty_get.clone(),
        });
    }
    let mut clients = start_held(&proxy, &held, &requests).await?;

    // Whichever method the 33rd uses, it is the one over the cap.
    for method in ["GET", "HEAD", "OPTIONS"] {
        assert_shed_status(&proxy, &light(method), method).await?;
    }
    assert_eq!(held.mock.connections().len(), CAP);
    eventually("all three shed light requests are recorded", || {
        proxy.pools().requests(Outcome::ShedLightCap) == 3
    })
    .await?;
    held.release_all(CAP);
    for client in &mut clients {
        // Every answer is `200` with `content-length: 0`, a `HEAD` one included.
        assert_eq!(client.read_head().await?.status, 200);
    }
    Ok(())
}

/// Status `503` of a request over the cap; the body of a `HEAD` answer is empty by definition.
async fn assert_shed_status(proxy: &ProxyHandle, request: &[u8], method: &str) -> TestResult {
    let mut client = RawClient::connect(proxy.addr()).await?;
    client.send(request).await?;
    let head = client.read_head().await?;
    assert_eq!(head.status, 503, "{method} over the cap");
    let retry_after: u32 = head
        .header("retry-after")
        .ok_or_else(|| format!("{method}: a shed request carries Retry-After"))?
        .parse()?;
    assert!(
        (1..=3).contains(&retry_after),
        "{method}: Retry-After is 1, 2 or 3 seconds, got {retry_after}"
    );
    Ok(())
}

// A `GET` that carries a body is not a light request. It takes the probed path, so it is routed by
// its model and is not counted against the light cap.
#[tokio::test]
async fn get_with_a_body_is_not_a_light_request() -> TestResult {
    let held = GatedMock::start();
    let other = Mock::start(|_| read_then(answer()));
    let config = ConfigBuilder::new()
        .pool("other", &["alpha"], &[other.addr()])
        .pool("main", &[], &[held.mock.addr()])
        .default_pool("main")
        .build();
    let proxy = start_proxy(&config).await;
    let mut clients = start_held(&proxy, &held, &vec![light("GET"); CAP]).await?;
    let body = br#"{"model":"alpha"}"#;
    let with_body = RawClient::request(
        "GET",
        "/v1/models",
        &[("host", "p"), ("content-type", "application/json")],
        Some(body),
    );

    // By its model: a light request could only have gone to the default pool.
    let mut routed = RawClient::connect(proxy.addr()).await?;
    routed.send(&with_body).await?;
    assert_eq!(read_response(&mut routed).await?.status, 200);
    assert_eq!(other.connections().len(), 1, "routed by the probe");
    assert_eq!(other.connections()[0].request_body, body);

    // Without a model it goes to the default pool, whose light cap is full: it is not shed.
    let plain = RawClient::request("GET", "/v1/models", &[("host", "p")], Some(b"hello"));
    let mut unrouted = RawClient::connect(proxy.addr()).await?;
    unrouted.send(&plain).await?;
    assert_eq!(
        read_response(&mut unrouted).await?.status,
        200,
        "not counted as light"
    );
    assert_eq!(held.mock.connections().len(), CAP + 1);
    assert_eq!(held.mock.connections()[CAP].request_body, b"hello");

    held.release_all(CAP);
    for client in &mut clients {
        assert_eq!(read_response(client).await?.status, 200);
    }
    Ok(())
}

// A request with body framing is not "without a body", even when the body is empty.
// `Transfer-Encoding: chunked` with an immediate last chunk is framing, so the request takes the
// probed path: it holds no light unit and is not shed by a full light cap. Without a JSON media
// type and with a default pool it goes there and gets the engine's answer.
#[tokio::test]
async fn a_get_with_an_empty_chunked_body_is_not_a_light_request() -> TestResult {
    let held = GatedMock::start();
    let proxy = proxy_for(&held.mock).await;
    let mut clients = start_held(&proxy, &held, &vec![light("GET"); CAP]).await?;

    let chunked =
        b"GET /v1/models HTTP/1.1\r\nhost: p\r\ntransfer-encoding: chunked\r\n\r\n0\r\n\r\n";
    let mut client = RawClient::connect(proxy.addr()).await?;
    client.send(chunked).await?;
    let response = client.read_head().await?;
    assert_eq!(
        response.status, 200,
        "the cap of light requests must not apply to a request with body framing"
    );
    assert_eq!(held.mock.connections().len(), CAP + 1);
    assert_eq!(
        proxy.pools().requests(Outcome::ShedLightCap),
        0,
        "nothing was shed"
    );

    held.release_all(CAP);
    for client in &mut clients {
        assert_eq!(read_response(client).await?.status, 200);
    }
    Ok(())
}

// A `GET` with a body is buffered like any probed request, so it is charged to the budget. The mock
// does not read, so the body outlives the buffering and stays charged. Ignored on macOS for the
// reason given in `tests/chaos.rs` for the body budget tests: the reset of the proxy's abortive
// close toward the zero window of the non-reading mock is sometimes ignored there.
#[cfg_attr(
    target_os = "macos",
    ignore = "macOS can drop the reset of an abortive close with bytes in flight (README, Platforms)"
)]
#[tokio::test]
async fn get_with_a_body_is_charged_to_the_budget() -> TestResult {
    const BODY: usize = 4 * 1024 * 1024;
    let mock = Mock::builder()
        .recv_buffer(4096)
        .start(|_| vec![Step::NeverRead, Step::Hold]);
    let config = ConfigBuilder::new()
        .pool("main", &[], &[mock.addr()])
        .default_pool("main")
        .max_body_bytes(8 * 1024 * 1024)
        .budget_bytes(16 * 1024 * 1024)
        .build();
    let proxy = start_proxy(&config).await;
    let budget = proxy.budget();
    let body = vec![b'x'; BODY];
    let mut client = RawClient::connect(proxy.addr()).await?;
    client
        .send(&RawClient::request(
            "GET",
            "/v1/x",
            &[("host", "p"), ("content-type", "text/plain")],
            Some(&body),
        ))
        .await?;
    mock.wait_accepted(1, IO_TIMEOUT).await?;

    eventually("the body is charged to the budget", || budget.used() > 0).await?;

    client.close_abrupt()?;
    mock.wait_closed(0, IO_TIMEOUT).await?;
    eventually("the budget is released", || budget.used() == 0).await
}

// The light count returns to zero after an abort, so 32 more fit afterwards.
#[tokio::test]
async fn light_count_returns_to_zero_after_abort() -> TestResult {
    let held = GatedMock::held(2 * CAP);
    let proxy = proxy_for(&held.mock).await;
    let first_round = start_held(&proxy, &held, &vec![light("GET"); CAP]).await?;
    assert_shed(&proxy, &light("GET"), CAP, &held.mock).await?;
    counted_once(&proxy, Outcome::ShedLightCap).await?;

    // Every client goes away while its request waits for the engine.
    for client in first_round {
        client.close_abrupt()?;
    }
    for idx in 0..CAP {
        held.mock.wait_closed(idx, IO_TIMEOUT).await?;
    }
    eventually("every aborted request is released", || {
        proxy.pools().requests(Outcome::ClientAborted) == CAP as u64 && proxy.pools().light() == 0
    })
    .await?;

    // The count is back at zero: a full second round fits, and the 33rd is refused again.
    let mut second_round = start_held(&proxy, &held, &vec![light("GET"); CAP]).await?;
    assert_eq!(
        held.mock.connections().len(),
        2 * CAP,
        "all 32 were admitted"
    );
    assert_shed(&proxy, &light("GET"), 2 * CAP, &held.mock).await?;
    held.release_all(2 * CAP);
    for client in &mut second_round {
        assert_eq!(read_response(client).await?.status, 200);
    }
    Ok(())
}

/// Length announced by the engines of [`GatedMock::partial`], and the part sent before the
/// gate.
const BODY_LEN: usize = 8;
const BODY_SENT: &[u8] = b"abc";

/// Steps of an engine that reads the request, sends the head and a part of the body, waits for
/// `gate`, then sends the rest.
fn partial_body(gate: Arc<Notify>) -> Vec<Step> {
    read_then(vec![
        Step::head(200, &[("content-length", &BODY_LEN.to_string())]),
        Step::Body(BODY_SENT.to_vec()),
        Step::WaitFor(gate),
        Step::Body(vec![b'z'; BODY_LEN - BODY_SENT.len()]),
    ])
}

/// Opens `count` light requests and returns their clients once the mock holds them all and every
/// head has been read: the proxy has relayed the head, and only the body is outstanding.
async fn open_with_heads(
    proxy: &ProxyHandle,
    partial: &GatedMock,
    count: usize,
) -> TestResult<Vec<RawClient>> {
    let before = partial.mock.connections().len();
    let mut clients = Vec::new();
    for _ in 0..count {
        let mut client = RawClient::connect(proxy.addr()).await?;
        client.send(&light("GET")).await?;
        clients.push(client);
    }
    partial
        .mock
        .wait_accepted(before + count, IO_TIMEOUT)
        .await?;
    for client in &mut clients {
        let head = client.read_head().await?;
        assert_eq!(head.status, 200, "the head arrives while the body is open");
    }
    Ok(clients)
}

// The cap of 32 counts until the last byte, not until the head. With 32 requests whose upstream has
// sent its head and keeps the body open, the 33rd is shed; when the bodies end, the next request is
// admitted.
#[tokio::test]
async fn light_cap_counts_until_the_body_ends() -> TestResult {
    let partial = GatedMock::partial(CAP);
    let proxy = proxy_for(&partial.mock).await;
    let mut clients = open_with_heads(&proxy, &partial, CAP).await?;

    assert_shed(&proxy, &light("GET"), CAP, &partial.mock).await?;
    counted_once(&proxy, Outcome::ShedLightCap).await?;

    partial.release_all(CAP);
    for client in &mut clients {
        let body = client.read_exact(BODY_LEN).await?;
        assert_eq!(
            body, b"abczzzzz",
            "the body is the part before the gate, then the rest"
        );
    }
    eventually("the finished requests are released", || {
        proxy.pools().requests(Outcome::Completed) == CAP as u64 && proxy.pools().light() == 0
    })
    .await?;

    let (head, _) = exchange(&proxy, &light("GET")).await?;
    assert_eq!(head.status, 200, "the cap is free once the bodies ended");
    Ok(())
}

// The light count returns to zero when a client leaves in the middle of the body, with the head
// received and the body incomplete: 32 more fit afterwards and the 33rd is the one shed.
#[tokio::test]
async fn light_count_returns_to_zero_after_a_client_abort_mid_body() -> TestResult {
    let partial = GatedMock::partial(2 * CAP);
    let proxy = proxy_for(&partial.mock).await;
    let first_round = open_with_heads(&proxy, &partial, CAP).await?;
    assert_shed(&proxy, &light("GET"), CAP, &partial.mock).await?;

    for client in first_round {
        client.close_abrupt()?;
    }
    for idx in 0..CAP {
        partial.mock.wait_closed(idx, IO_TIMEOUT).await?;
    }
    eventually("every aborted request is released", || {
        proxy.pools().requests(Outcome::ClientAborted) == CAP as u64 && proxy.pools().light() == 0
    })
    .await?;

    let second_round = open_with_heads(&proxy, &partial, CAP).await?;
    assert_eq!(
        partial.mock.connections().len(),
        2 * CAP,
        "all 32 of the second round were admitted"
    );
    assert_shed(&proxy, &light("GET"), 2 * CAP, &partial.mock).await?;
    // Held to here so that the second round stays connected while the 33rd request is shed.
    drop(second_round);
    Ok(())
}

// A light guard is released when connecting to or dispatching to the upstream fails, so 32 failures
// never exhaust the light-request cap.
#[tokio::test]
async fn light_guard_is_released_on_upstream_connect_and_dispatch_failures() -> TestResult {
    // 1. Connect failure (`502` before any exchange).
    let refused = closed_port()?;
    let dead = refused.addr();
    let proxy = start_proxy(
        &ConfigBuilder::new()
            .pool("main", &[], &[dead])
            .default_pool("main")
            .build(),
    )
    .await;

    for attempt in 0..=CAP {
        let mut client = RawClient::connect(proxy.addr()).await?;
        client.send(&light("GET")).await?;
        let head = client.read_head().await?;
        let body = client.read_body_content_length(&head).await?;
        assert_eq!(head.status, 502, "connect attempt {attempt}");
        assert_eq!(body, error_body(reply::Error::UpstreamUnavailable));
    }
    eventually("every failed connect was counted", || {
        proxy.pools().requests(Outcome::UpstreamConnectFailed) == (CAP + 1) as u64
    })
    .await?;
    assert_eq!(proxy.pools().requests(Outcome::ShedLightCap), 0);

    // 2. Dispatch failure (upstream resets after reading the request head, before answering).
    let mock = Mock::start(|_| vec![Step::ReadHead, Step::Close(CloseHow::Reset)]);
    let proxy = proxy_for(&mock).await;
    for attempt in 0..=CAP {
        let mut client = RawClient::connect(proxy.addr()).await?;
        client.send(&light("GET")).await?;
        let head = client.read_head().await?;
        let body = client.read_body_content_length(&head).await?;
        assert_eq!(head.status, 502, "dispatch attempt {attempt}");
        assert_eq!(body, error_body(reply::Error::UpstreamError));
    }
    assert_eq!(mock.connections().len(), CAP + 1);
    eventually("every failed dispatch was counted", || {
        proxy.pools().requests(Outcome::UpstreamError) == (CAP + 1) as u64
    })
    .await?;
    assert_eq!(proxy.pools().requests(Outcome::ShedLightCap), 0);
    Ok(())
}

// `request_total`, `ttft`, and `inter_token_idle` do not apply to light requests; a light request
// taking ~300 ms completes even when all three are set to 150 ms.
#[tokio::test]
async fn light_request_ignores_short_request_total() -> TestResult {
    let release = Arc::new(Notify::new());
    let wait = Arc::clone(&release);
    let expected_body = br#"{"object":"list","data":[]}"#;
    let mock = Mock::start(move |_| {
        let mut tail = vec![Step::WaitFor(Arc::clone(&wait))];
        tail.extend(Step::response(
            200,
            &[("content-type", "application/json")],
            expected_body,
        ));
        read_then(tail)
    });
    let config = ConfigBuilder::new()
        .pool("main", &[], &[mock.addr()])
        .default_pool("main")
        .ttft(Duration::from_millis(150))
        .inter_token_idle(Duration::from_millis(150))
        .request_total(Duration::from_millis(150))
        .build();
    let proxy = start_proxy(&config).await;

    let mut client = RawClient::connect(proxy.addr()).await?;
    client.send(&light("GET")).await?;
    eventually("the mock received the light request", || {
        mock.connections()
            .first()
            .is_some_and(|record| record.steps_completed >= 2)
    })
    .await?;

    // Tick 1 fires immediately; tick 2 fires ~300 ms later, well past the 150 ms config timeouts.
    let mut ticker = interval(Duration::from_millis(300));
    ticker.tick().await;
    ticker.tick().await;
    release.notify_one();

    let head = client.read_head().await?;
    let body = client.read_body_content_length(&head).await?;
    assert_eq!(head.status, 200);
    assert_eq!(body, expected_body);
    counted_once(&proxy, Outcome::Completed).await?;
    in_flight_drained(&proxy).await?;
    assert_eq!(proxy.pools().requests(Outcome::TotalTimeout), 0);
    Ok(())
}

// Light requests are always classified unary even when answered with `200 text/event-stream;
// charset=utf-8` — no header hold, no ping discard, no TTFT observation, and mid-stream upstream
// failure aborts the connection without injecting an SSE error frame.
#[tokio::test]
async fn light_request_with_sse_response_stays_unary() -> TestResult {
    let release = Arc::new(Notify::new());
    let wait = Arc::clone(&release);
    let mock = Mock::start(move |_| {
        read_then(vec![
            Step::SseHead,
            Step::Ping,
            Step::WaitFor(Arc::clone(&wait)),
            Step::Close(CloseHow::Reset),
        ])
    });
    let proxy = proxy_for(&mock).await;

    let mut client = RawClient::connect(proxy.addr()).await?;
    client.send(&light("GET")).await?;

    // Receiving `200` and `: ping\n\n` while the mock waits at `WaitFor` proves no header hold
    // and no keep-alive ping discard occurred.
    let head = client.read_head().await?;
    assert_eq!(head.status, 200);
    assert_eq!(
        client.read_chunk().await?.as_deref(),
        Some(b": ping\n\n".as_slice()),
        "light request must relay SSE comment pings verbatim without header hold"
    );

    release.notify_one();
    assert_chunk_cut(client.read_chunk().await, "light response after reset")?;

    mock.wait_closed(0, IO_TIMEOUT).await?;
    counted_once(&proxy, Outcome::UpstreamError).await?;
    in_flight_drained(&proxy).await?;
    assert_eq!(
        proxy.upstream_view(mock.addr())?.ttft().count(),
        0,
        "light responses never observe TTFT"
    );
    assert_eq!(proxy.pools().requests(Outcome::Completed), 0);
    Ok(())
}

/// Verifies that all [`CAP`] concurrent light slots are free after a timed-out light request.
async fn assert_all_light_slots_free(proxy: &ProxyHandle, mock: &Mock, prior: usize) -> TestResult {
    let mut held = Vec::with_capacity(CAP);
    for _ in 0..CAP {
        let mut client = RawClient::connect(proxy.addr()).await?;
        client.send(&light("GET")).await?;
        held.push(client);
    }
    mock.wait_accepted(prior + CAP, IO_TIMEOUT).await?;
    assert_eq!(
        proxy.pools().requests(Outcome::ShedLightCap),
        0,
        "no LightGuard leaked after the 10 s timeout"
    );
    drop(held);
    in_flight_drained(proxy).await
}

// A light request whose response head is withheld past the fixed 10 s deadline gets `504
// upstream_timeout`, records `total_timeout`, resets the upstream, and releases its `LightGuard`.
#[tokio::test]
async fn light_request_10s_deadline_before_head_returns_504_and_releases_guard() -> TestResult {
    let wait_limit = Duration::from_secs(15);
    let mock = Mock::start(|_| read_then(vec![Step::Hold]));
    let config = ConfigBuilder::new()
        .pool("main", &[], &[mock.addr()])
        .default_pool("main")
        .ttft(Duration::from_secs(30))
        .request_total(Duration::from_secs(30))
        .build();
    let proxy = start_proxy(&config).await;

    let mut client = RawClient::connect(proxy.addr()).await?;
    client.set_timeout(wait_limit);
    let t0 = Instant::now();
    client.send(&light("GET")).await?;

    let head = client.read_head().await?;
    let body = client.read_body_content_length(&head).await?;
    let elapsed = t0.elapsed();

    assert_eq!(head.status, 504);
    assert_eq!(body, error_body(reply::Error::UpstreamTimeout));
    assert!(
        (Duration::from_secs(9)..Duration::from_secs(14)).contains(&elapsed),
        "fixed 10 s light deadline fired after {elapsed:?}"
    );
    mock.wait_closed(0, wait_limit).await?;
    assert_eq!(mock.close_kind(0).await, CloseKind::Reset);
    counted_once(&proxy, Outcome::TotalTimeout).await?;
    in_flight_drained(&proxy).await?;

    assert_all_light_slots_free(&proxy, &mock, 1).await
}

// A light request that stalls mid-body past the fixed 10 s deadline aborts the client connection,
// records `total_timeout`, resets the upstream, and releases its `LightGuard`.
#[tokio::test]
async fn light_request_10s_deadline_mid_body_aborts_and_releases_guard() -> TestResult {
    let wait_limit = Duration::from_secs(15);
    let mock = Mock::start(|idx| {
        if idx == 0 {
            read_then(vec![
                Step::head(
                    200,
                    &[
                        ("content-type", "application/json"),
                        ("transfer-encoding", "chunked"),
                    ],
                ),
                Step::Chunk(b"part".to_vec()),
                Step::Hold,
            ])
        } else {
            read_then(vec![Step::Hold])
        }
    });
    let config = ConfigBuilder::new()
        .pool("main", &[], &[mock.addr()])
        .default_pool("main")
        .ttft(Duration::from_secs(30))
        .request_total(Duration::from_secs(30))
        .build();
    let proxy = start_proxy(&config).await;

    let mut client = RawClient::connect(proxy.addr()).await?;
    client.set_timeout(wait_limit);
    let t0 = Instant::now();
    client.send(&light("GET")).await?;
    let head = client.read_head().await?;
    assert_eq!(head.status, 200);
    assert_eq!(
        client.read_chunk().await?.as_deref(),
        Some(b"part".as_slice())
    );

    let aborted = client.read_chunk().await;
    let elapsed = t0.elapsed();

    assert_chunk_cut(aborted, "mid-body fixed 10 s light timeout")?;
    assert!(
        (Duration::from_secs(9)..Duration::from_secs(14)).contains(&elapsed),
        "fixed 10 s light deadline fired after {elapsed:?}"
    );
    mock.wait_closed(0, wait_limit).await?;
    assert_eq!(mock.close_kind(0).await, CloseKind::Reset);
    counted_once(&proxy, Outcome::TotalTimeout).await?;
    in_flight_drained(&proxy).await?;

    assert_all_light_slots_free(&proxy, &mock, 1).await
}
