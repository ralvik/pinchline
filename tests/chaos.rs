//! Chaos tests: client disconnect in every phase, upstream kill mid-SSE line, and the request-body
//! budget.
//!
//! Real sockets, one current-thread runtime, time never paused, no sleeps. The 50 ms bound is
//! measured between two instants taken in the tasks that saw the events (`t0` just before the
//! client socket closes, `Closed::at` in the mock when its read returned); the 5 s timeout around
//! the wait only tells "never" from "late".

mod common;

use std::io;
use std::sync::Arc;
use std::time::Duration;

use common::{
    CloseHow, CloseKind, ConfigBuilder, IO_TIMEOUT, Mock, ProxyHandle, RawClient, Step, TestResult,
    closed_port, counted_once, error_body, eventually, in_flight_drained, proxy_toml, read_request,
    read_then, start_proxy,
};
use pinchline::metrics::Outcome;
use pinchline::reply;
use tokio::sync::Notify;
use tokio::time::{Instant, timeout};

const MAX_BODY: u64 = 1024 * 1024;
const BOUND: Duration = Duration::from_millis(50);
const STREAM_REQUEST_BODY: &[u8] = br#"{"model":"m","stream":true}"#;
const EVENTS: [&[u8]; 3] = [b"data: 1\n\n", b"data: 2\n\n", b"data: 3\n\n"];

/// The request, then an SSE head, three chunks and a wait for the other side to close.
fn sse_hold_script() -> Vec<Step> {
    let mut steps = read_request();
    steps.push(Step::SseHead);
    for event in EVENTS {
        steps.push(Step::Chunk(event.to_vec()));
    }
    steps.push(Step::Hold);
    steps
}

/// The request, then nothing: the response is withheld until the other side closes.
fn withhold_script() -> Vec<Step> {
    let mut steps = read_request();
    steps.push(Step::Hold);
    steps
}

fn stream_request() -> Vec<u8> {
    RawClient::request(
        "POST",
        "/v1/chat/completions",
        &[("host", "p")],
        Some(STREAM_REQUEST_BODY),
    )
}

async fn start(mock: &Mock) -> ProxyHandle {
    start_proxy(&proxy_toml(&[mock.addr()], MAX_BODY)).await
}

/// Proxy and mock with a client that has read the head and three chunks of an SSE stream.
///
/// The mock is then in `Hold` and the stream is open on both sides.
async fn mid_sse() -> TestResult<(Mock, ProxyHandle, RawClient)> {
    let steps = sse_hold_script();
    let mock = Mock::start(move |_| steps.clone());
    let proxy = start(&mock).await;
    let mut client = RawClient::connect(proxy.addr()).await?;
    client.send(&stream_request()).await?;
    let head = client.read_head().await?;
    assert_eq!(head.status, 200);
    for expected in EVENTS {
        assert_eq!(client.read_chunk().await?, Some(expected.to_vec()));
    }
    let record = &mock.connections()[0];
    assert_eq!(mock.chunks_emitted(), 3, "precondition: three chunks sent");
    assert_eq!(
        record.steps_completed, 6,
        "precondition: the mock ran request, head and chunks, and now holds"
    );
    assert!(record.closed.is_none(), "precondition: upstream still open");
    Ok((mock, proxy, client))
}

/// Proxy and mock with a client whose complete request reached the mock, response withheld.
async fn before_head() -> TestResult<(Mock, ProxyHandle, RawClient)> {
    let steps = withhold_script();
    let mock = Mock::start(move |_| steps.clone());
    let proxy = start(&mock).await;
    let mut client = RawClient::connect(proxy.addr()).await?;
    client.send(&stream_request()).await?;
    // Without this the client could close before the proxy ever connected, and the test would
    // pass without exercising the abort.
    eventually("the mock received the whole request", || {
        mock.connections()
            .first()
            .is_some_and(|record| record.steps_completed >= 2)
    })
    .await?;
    assert!(mock.connections()[0].closed.is_none());
    Ok((mock, proxy, client))
}

/// Comment chunks the engine sends during the hold, and the bytes of each.
///
/// Together they are 8 MiB, more than the kernel can queue between the mock and the proxy (a send
/// buffer of at most 4 MiB, a 128 KiB receive buffer). The mock can therefore finish writing them
/// only if the proxy is reading them, and it reads past the head only in the hold.
const HOLD_COMMENTS: usize = 128;
const HOLD_COMMENT_BYTES: usize = 64 * 1024;

/// Proxy and mock with a client whose streaming request reached an engine that sent the SSE head
/// and only comments after it.
///
/// The proxy is then inside the header hold: it has the head, discards the comments while it waits
/// for the first real event, and the client has received nothing yet.
async fn during_hold() -> TestResult<(Mock, ProxyHandle, RawClient)> {
    let mut comment = vec![b'x'; HOLD_COMMENT_BYTES];
    comment[0] = b':';
    comment[HOLD_COMMENT_BYTES - 1] = b'\n';
    let mut steps = read_request();
    steps.push(Step::SseHead);
    steps.extend(std::iter::repeat_n(Step::Chunk(comment), HOLD_COMMENTS));
    steps.push(Step::Hold);
    let mock = Mock::start(move |_| steps.clone());
    let proxy = start(&mock).await;
    let mut client = RawClient::connect(proxy.addr()).await?;
    client.send(&stream_request()).await?;
    eventually("the proxy discarded the comments of the hold", || {
        mock.chunks_emitted() >= HOLD_COMMENTS
    })
    .await?;
    assert!(
        mock.connections()[0].closed.is_none(),
        "precondition: upstream still open"
    );
    Ok((mock, proxy, client))
}

/// Closes the client socket abruptly and returns the instant just before.
fn abort(client: RawClient) -> io::Result<Instant> {
    let t0 = Instant::now();
    client.close_abrupt()?;
    Ok(t0)
}

async fn assert_upstream_closed_within_bound(mock: &Mock, t0: Instant, phase: &str) -> TestResult {
    let closed = mock.wait_closed(0, IO_TIMEOUT).await?;
    let elapsed = closed.at.saturating_duration_since(t0);
    assert!(
        elapsed <= BOUND,
        "{phase}: the upstream closed {elapsed:?} after the client, bound is {BOUND:?}"
    );
    Ok(())
}

// A client that disconnects mid-SSE closes the upstream within 50 ms.
#[tokio::test]
async fn chaos_client_abort_mid_sse_closes_upstream_within_50ms() -> TestResult {
    let (mock, _proxy, client) = mid_sse().await?;

    let t0 = abort(client)?;

    assert_upstream_closed_within_bound(&mock, t0, "mid-SSE").await
}

// A client that disconnects before the response head closes the upstream within 50 ms.
#[tokio::test]
async fn chaos_client_abort_before_head_closes_upstream_within_50ms() -> TestResult {
    let (mock, _proxy, client) = before_head().await?;

    let t0 = abort(client)?;

    assert_upstream_closed_within_bound(&mock, t0, "before the head").await
}

// A client that disconnects while the proxy holds the SSE head back closes the upstream within
// 50 ms with a reset, counts `client_aborted` and leaves no TTFT observation.
#[tokio::test]
async fn chaos_client_abort_during_header_hold_closes_upstream_within_50ms() -> TestResult {
    let (mock, proxy, client) = during_hold().await?;
    assert_eq!(
        proxy.pools().in_flight(),
        1,
        "during the hold: the request holds its slot"
    );

    let t0 = abort(client)?;

    assert_upstream_closed_within_bound(&mock, t0, "during the header hold").await?;
    assert_eq!(mock.close_kind(0).await, CloseKind::Reset);
    counted_once(&proxy, Outcome::ClientAborted).await?;
    in_flight_drained(&proxy).await?;
    assert_eq!(
        proxy.upstream_view(mock.addr())?.ttft().count(),
        0,
        "the client never got a first event, so there is no TTFT to record"
    );
    Ok(())
}

// A client that disconnects while its request waits in the queue frees the position at once, long
// before `queue_timeout`, while the request ahead of it keeps its slot; the abandoned request never
// reaches the engine and counts `client_aborted`.
#[tokio::test]
async fn chaos_client_abort_while_queued_frees_the_position() -> TestResult {
    // Far beyond `IO_TIMEOUT`, so only the abort can free the position within the waits below.
    const QUEUE_TIMEOUT: Duration = Duration::from_secs(30);
    let gate = Arc::new(Notify::new());
    let steps_gate = Arc::clone(&gate);
    let mock = Mock::start(move |_| {
        let mut tail = vec![Step::WaitFor(Arc::clone(&steps_gate))];
        tail.extend(Step::response(200, &[], b"ok"));
        read_then(tail)
    });
    let toml = ConfigBuilder::new()
        .default_pool("main")
        .pool("main", &[], &[mock.addr()])
        .max_body_bytes(MAX_BODY)
        .max_in_flight(1)
        .max_queue_depth(4)
        .queue_timeout(QUEUE_TIMEOUT)
        .build();
    let proxy = start_proxy(&toml).await;
    let pools = proxy.pools();

    let mut holder = RawClient::connect(proxy.addr()).await?;
    holder.send(&stream_request()).await?;
    mock.wait_accepted(1, IO_TIMEOUT).await?;
    let budget = proxy.budget();
    eventually("the holder's body reached the engine", || {
        budget.used() == 0
    })
    .await?;
    let mut waiter = RawClient::connect(proxy.addr()).await?;
    waiter.send(&stream_request()).await?;
    eventually("the second request waits in the queue", || {
        pools.queued() == 1
    })
    .await?;
    assert!(
        budget.used() > 0,
        "the queued request holds its body reservation while waiting"
    );

    waiter.close_abrupt()?;

    eventually("the abort frees the queue position", || pools.queued() == 0).await?;
    counted_once(&proxy, Outcome::ClientAborted).await?;
    assert_eq!(
        budget.used(),
        0,
        "aborting while queued releases the body reservation"
    );
    assert_eq!(proxy.pools().requests(Outcome::ShedQueueTimeout), 0);
    assert_eq!(pools.in_flight(), 1, "the request ahead keeps its slot");
    assert_eq!(mock.connections().len(), 1);

    gate.notify_one();
    let head = holder.read_head().await?;
    assert_eq!(holder.read_body_content_length(&head).await?, b"ok");
    in_flight_drained(&proxy).await?;
    assert_eq!(
        mock.connections().len(),
        1,
        "the abandoned request never reached the engine"
    );
    Ok(())
}

// The abort is abortive, so the engine sees a reset and not an ordinary close.
#[tokio::test]
async fn chaos_abort_resets_upstream_connection() -> TestResult {
    let (mock, _proxy, client) = mid_sse().await?;

    abort(client)?;
    mock.wait_closed(0, IO_TIMEOUT).await?;

    assert_eq!(mock.close_kind(0).await, CloseKind::Reset);
    Ok(())
}

async fn released_after_mid_sse_abort() -> TestResult {
    let (mock, proxy, client) = mid_sse().await?;
    assert_eq!(
        proxy.pools().in_flight(),
        1,
        "mid-SSE: the request holds its slot"
    );
    abort(client)?;
    mock.wait_closed(0, IO_TIMEOUT).await?;
    in_flight_drained(&proxy).await
}

async fn released_after_abort_before_head() -> TestResult {
    let (mock, proxy, client) = before_head().await?;
    assert_eq!(
        proxy.pools().in_flight(),
        1,
        "before the head: the request holds its slot"
    );
    abort(client)?;
    mock.wait_closed(0, IO_TIMEOUT).await?;
    in_flight_drained(&proxy).await
}

async fn released_after_normal_completion() -> TestResult {
    let steps = read_then(Step::response(200, &[], b"ok"));
    let mock = Mock::start(move |_| steps.clone());
    let proxy = start(&mock).await;
    let mut client = RawClient::connect(proxy.addr()).await?;
    client.send(&stream_request()).await?;
    let head = client.read_head().await?;
    assert_eq!(client.read_body_content_length(&head).await?, b"ok");
    counted_once(&proxy, Outcome::Completed).await?;
    in_flight_drained(&proxy).await
}

async fn released_after_proxy_413() -> TestResult {
    let mock = Mock::start(|_| vec![Step::Hold]);
    let proxy = start_proxy(&proxy_toml(&[mock.addr()], 1024)).await;
    let mut client = RawClient::connect(proxy.addr()).await?;
    client
        .send(&RawClient::request(
            "POST",
            "/v1/x",
            &[("host", "p"), ("content-length", "2000")],
            None,
        ))
        .await?;
    let head = client.read_head().await?;
    assert_eq!(head.status, 413);
    counted_once(&proxy, Outcome::Rejected).await?;
    in_flight_drained(&proxy).await
}

async fn released_after_refused_connect() -> TestResult {
    let refused = closed_port()?;
    let dead = refused.addr();
    let proxy = start_proxy(&proxy_toml(&[dead], MAX_BODY)).await;
    let mut client = RawClient::connect(proxy.addr()).await?;
    client.send(&stream_request()).await?;
    let head = client.read_head().await?;
    assert_eq!(head.status, 502);
    counted_once(&proxy, Outcome::UpstreamConnectFailed).await?;
    in_flight_drained(&proxy).await
}

// Every slot is released after an abort, a completion and each early end.
#[tokio::test]
async fn chaos_in_flight_returns_to_zero() -> TestResult {
    released_after_mid_sse_abort().await?;
    released_after_abort_before_head().await?;
    released_after_normal_completion().await?;
    released_after_proxy_413().await?;
    released_after_refused_connect().await
}

// ---------------------------------------------------------------------------------------
// The body budget and false Content-Length
// ---------------------------------------------------------------------------------------
//
// The tests whose abort leaves bytes in flight (the client's body still arriving, or the proxy's
// write facing the zero window of a non-reading mock) are ignored on macOS. Its loopback
// sometimes ignores the reset of such an abortive close: the receiver stays ESTABLISHED until
// keepalive, long after `IO_TIMEOUT`. Two plain sockets show it without the proxy, so it says
// nothing about the proxy; these tests decide on Linux.

const KIB: usize = 1024;
const MIB: usize = 1024 * KIB;
/// `SO_RCVBUF` of the mock that never reads: far below the body, so the proxy's write blocks.
const SMALL_RECV: u32 = 4096;
/// A body that cannot fit in the kernel buffers between the proxy and the mock (`SMALL_RECV` on
/// the mock side). 8 MiB is what the early-413 tests of `tests/proxy/early_413.rs` use to block
/// the proxy's write, on Linux and on macOS; if a platform ever buffers more, raise it here.
const BIG_BODY: usize = 8 * MIB;
/// Yields between two samples of the budget: enough for the proxy to push into the kernel
/// whatever it can, so an unchanged sample means the write is blocked.
const SETTLE_YIELDS: usize = 200;

/// Valid JSON of exactly `len` bytes whose model is served by no pool, so it goes to the default.
fn json_body(len: usize) -> Vec<u8> {
    let head = br#"{"model":"m","prompt":""#;
    let tail = br#""}"#;
    let mut body = head.to_vec();
    body.resize(len - tail.len(), b'a');
    body.extend_from_slice(tail);
    body
}

/// A `POST` carrying `json_body(len)`, with no `content-type`.
fn big_post(len: usize) -> Vec<u8> {
    RawClient::request("POST", "/v1/x", &[("host", "p")], Some(&json_body(len)))
}

/// A `POST` head declaring `declared` bytes, with none of them attached.
fn head_declaring(declared: usize) -> Vec<u8> {
    RawClient::request(
        "POST",
        "/v1/x",
        &[("host", "p"), ("content-length", &declared.to_string())],
        None,
    )
}

/// A `POST` head declaring `declared` bytes with `Expect: 100-continue`, none of them attached.
///
/// `declared` must not exceed `max_body_bytes`: a larger declaration is refused with `413`
/// before the body is polled, so no `100 Continue` is written.
fn head_expecting_continue(declared: usize) -> Vec<u8> {
    RawClient::request(
        "POST",
        "/v1/x",
        &[
            ("host", "p"),
            ("content-length", &declared.to_string()),
            ("expect", "100-continue"),
        ],
        None,
    )
}

/// An engine that reads the whole request and answers `200` with an empty body.
fn answering_mock() -> Mock {
    Mock::start(|_| read_then(vec![Step::head(200, &[("content-length", "0")])]))
}

/// An engine that accepts and never reads, with a tiny receive buffer.
fn non_reading_mock() -> Mock {
    Mock::builder()
        .recv_buffer(SMALL_RECV)
        .start(|_| vec![Step::NeverRead, Step::Hold])
}

/// A non-reading engine behind a proxy with room for `BIG_BODY`, and a client that has sent
/// the whole body and been accepted by the engine.
///
/// The proxy's write is then blocked on the zero window and the body is charged to the budget.
async fn big_body_to_non_reading_upstream() -> TestResult<(Mock, ProxyHandle, RawClient)> {
    let mock = non_reading_mock();
    let proxy = start_proxy(&budget_proxy_toml(&mock, 16 * MIB, 64 * MIB)).await;
    let mut client = RawClient::connect(proxy.addr()).await?;
    client.send(&big_post(BIG_BODY)).await?;
    mock.wait_accepted(1, IO_TIMEOUT).await?;
    Ok((mock, proxy, client))
}

fn budget_proxy_toml(mock: &Mock, max_body: usize, budget: usize) -> String {
    ConfigBuilder::new()
        .pool("main", &[], &[mock.addr()])
        .default_pool("main")
        .max_body_bytes(max_body as u64)
        .budget_bytes(budget as u64)
        .build()
}

/// Sends a small complete request and expects the mock's `200`.
async fn small_request_passes(proxy: &ProxyHandle, what: &str) -> TestResult {
    let mut client = RawClient::connect(proxy.addr()).await?;
    client
        .send(&RawClient::request(
            "POST",
            "/v1/x",
            &[("host", "p"), ("content-type", "application/json")],
            Some(br#"{"model":"m"}"#),
        ))
        .await?;
    let head = client.read_head().await?;
    assert_eq!(head.status, 200, "{what}: a small request is served");
    Ok(())
}

/// Waits until the budget has stopped changing across a stretch of yields and returns its value.
///
/// Tells "the proxy's write into the kernel is blocked" from "still pushing bytes", without a
/// timed pause.
async fn settled(proxy: &ProxyHandle) -> TestResult<u64> {
    let budget = proxy.budget();
    timeout(IO_TIMEOUT, async {
        let mut previous = budget.used();
        loop {
            for _ in 0..SETTLE_YIELDS {
                tokio::task::yield_now().await;
            }
            let now = budget.used();
            if now == previous {
                return now;
            }
            previous = now;
        }
    })
    .await
    .map_err(|_ignored| "the budget never settled".into())
}

// Exhaustion returns `503` + `Retry-After` with `Connection: close`, outcome `shed_body_budget`,
// and the budget returns to zero and serves again once the holders are gone.
#[tokio::test]
async fn budget_exhaustion_returns_503_and_recovers() -> TestResult {
    const BUDGET: usize = 64 * KIB;
    const SENT: usize = 24 * KIB;
    let mock = answering_mock();
    let proxy = start_proxy(&budget_proxy_toml(&mock, BUDGET, BUDGET)).await;
    let budget = proxy.budget();

    // Three clients declare the whole budget and send 24 KiB each: 72 KiB cannot all be held
    // in 64 KiB, so at least one of them is shed while the others keep what they buffered.
    let mut holders = Vec::new();
    for _ in 0..3 {
        let mut client = RawClient::connect(proxy.addr()).await?;
        client.send(&head_declaring(BUDGET)).await?;
        client.send(&vec![b'x'; SENT]).await?;
        holders.push(client);
    }
    // Waiting until the budget is full ensures both surviving holders already grew to 32 KiB
    // (which holds all 24 KiB of SENT); otherwise one could sit at 16 KiB with unread bytes and
    // shed later when reading the remainder, freeing 16 KiB while victim arrives.
    eventually(
        "a holder was shed and the remaining two fill the budget",
        || proxy.pools().requests(Outcome::ShedBodyBudget) >= 1 && budget.used() == BUDGET as u64,
    )
    .await?;
    assert_eq!(
        budget.used(),
        budget.limit().get(),
        "precondition: budget full"
    );

    let shed_before = proxy.pools().requests(Outcome::ShedBodyBudget);
    let mut victim = RawClient::connect(proxy.addr()).await?;
    victim
        .send(&RawClient::request(
            "POST",
            "/v1/x",
            &[("host", "p"), ("content-type", "application/json")],
            Some(br#"{"model":"m"}"#),
        ))
        .await?;
    let head = victim.read_head().await?;
    let body = victim.read_body_content_length(&head).await?;
    assert_eq!(head.status, 503);
    let retry_after: u32 = head
        .header("retry-after")
        .ok_or("the refusal carries Retry-After")?
        .parse()?;
    assert!((1..=3).contains(&retry_after), "Retry-After {retry_after}");
    assert_eq!(
        head.header("connection"),
        Some("close"),
        "the rest of the body is unread, so the connection ends"
    );
    assert_eq!(body, error_body(reply::Error::BodyBudgetExhausted));
    eventually("the refusal is recorded as shed_body_budget", || {
        proxy.pools().requests(Outcome::ShedBodyBudget) == shed_before + 1
    })
    .await?;
    assert!(mock.connections().is_empty(), "nothing reached the engine");

    // Recovery: the holders go away, the budget is empty again.
    for client in holders {
        client.close_abrupt()?;
    }
    eventually("the budget returns to zero", || budget.used() == 0).await?;
    small_request_passes(&proxy, "after recovery").await?;
    eventually("the budget is empty after the new request", || {
        budget.used() == 0
    })
    .await
}

// While the write to the upstream is blocked, the whole capacity of the body stays charged. The
// body is `BIG_BODY` (8 MiB, a power of two, so the charged capacity is exact) against a receive
// buffer of 4 KiB. The body is one chunk, so the release is all or nothing: the kernel taking a
// part of it frees nothing, and the charge stays full until the last byte is written.
//
// Nothing here aborts with bytes in flight, so it also runs on macOS: the test ends by dropping
// the client and the proxy, with no assertion about the reset.
#[tokio::test]
async fn a_blocked_upstream_write_keeps_the_exact_capacity_charged() -> TestResult {
    let (_mock, proxy, _client) = big_body_to_non_reading_upstream().await?;
    let budget = proxy.budget();

    let expected = u64::try_from(BIG_BODY)?;
    for sample in 0..3 {
        assert_eq!(
            settled(&proxy).await?,
            expected,
            "sample {sample}: the whole capacity stays charged while the write is blocked"
        );
        assert_eq!(budget.used(), expected, "sample {sample}: and it is stable");
    }
    assert_eq!(
        proxy.pools().in_flight(),
        1,
        "the request is pending on its slot"
    );
    Ok(())
}

// An upstream that accepts and never reads keeps the reservation charged while the request is
// pending, and the abort of the client releases it and closes the upstream.
//
// The same setup as the test above, which also runs on macOS; this one adds the abort, then
// checks the release and the closing of the upstream.
#[cfg_attr(
    target_os = "macos",
    ignore = "macOS can drop the reset of an abortive close with bytes in flight (README, Platforms)"
)]
#[tokio::test]
async fn a_non_reading_upstream_keeps_the_reservation_charged() -> TestResult {
    let (mock, proxy, client) = big_body_to_non_reading_upstream().await?;
    let budget = proxy.budget();

    let expected = u64::try_from(BIG_BODY)?;
    assert_eq!(
        settled(&proxy).await?,
        expected,
        "the unwritten body is still charged in full"
    );
    assert_eq!(
        settled(&proxy).await?,
        expected,
        "and the charge is stable while the write is blocked"
    );
    assert_eq!(
        proxy.pools().in_flight(),
        1,
        "the request is pending on its slot"
    );

    client.close_abrupt()?;
    mock.wait_closed(0, IO_TIMEOUT).await?;
    eventually("the abort releases the reservation", || budget.used() == 0).await
}

// A Content-Length that is declared and never followed by bytes reserves nothing, so many such
// clients leave the budget free for everyone else.
#[tokio::test]
async fn declared_but_unsent_bodies_reserve_nothing() -> TestResult {
    const LIMIT: usize = 10 * MIB;
    const LIARS: u64 = 30;
    let mock = answering_mock();
    let proxy = start_proxy(&budget_proxy_toml(&mock, LIMIT, 16 * MIB)).await;
    let budget = proxy.budget();
    let mut liars = Vec::new();
    for liar in 0..LIARS {
        let mut client = RawClient::connect(proxy.addr()).await?;
        client.send(&head_expecting_continue(LIMIT)).await?;
        // hyper writes `100 Continue` at the first poll of the body: the head was accepted and
        // the proxy is now reading a body that never comes.
        let head = client.read_head().await?;
        assert_eq!(head.status, 100, "liar {liar}: the head was accepted");
        liars.push(client);
    }

    assert_eq!(budget.used(), 0, "a declaration reserves nothing");
    small_request_passes(&proxy, "while the liars wait").await?;
    assert_eq!(budget.used(), 0, "still nothing held by the liars");
    // Held to here so that the liars stay connected, and counted, while the checks run.
    drop(liars);
    Ok(())
}

// The reservation is released as the bytes are written to the socket, not held for the whole
// generation. The engine reads the whole body and then withholds its response.
#[tokio::test]
async fn reservation_is_released_when_the_bytes_are_written() -> TestResult {
    let gate = Arc::new(Notify::new());
    let steps_gate = Arc::clone(&gate);
    let mock = Mock::start(move |_| {
        read_then(vec![
            Step::WaitFor(Arc::clone(&steps_gate)),
            Step::head(200, &[("content-length", "0")]),
        ])
    });
    let proxy = start_proxy(&budget_proxy_toml(&mock, 16 * MIB, 64 * MIB)).await;
    let budget = proxy.budget();
    let mut client = RawClient::connect(proxy.addr()).await?;
    client.send(&big_post(4 * MIB)).await?;
    eventually("the engine read the whole body", || {
        mock.connections()
            .first()
            .is_some_and(|record| record.steps_completed >= 2)
    })
    .await?;

    eventually(
        "the reservation is released once the bytes are written",
        || budget.used() == 0,
    )
    .await?;
    assert_eq!(
        proxy.pools().in_flight(),
        1,
        "the response is still awaited: the request holds its slot with an empty budget"
    );
    assert_eq!(mock.connections()[0].request_body.len(), 4 * MIB);

    gate.notify_one();
    assert_eq!(client.read_head().await?.status, 200);
    assert_eq!(budget.used(), 0);
    Ok(())
}

// An abort in the middle of the body releases what was reserved so far.
#[cfg_attr(
    target_os = "macos",
    ignore = "macOS can drop the reset of an abortive close with bytes in flight (README, Platforms)"
)]
#[tokio::test]
async fn reservation_is_released_after_client_abort_mid_body() -> TestResult {
    let mock = answering_mock();
    let proxy = start_proxy(&budget_proxy_toml(&mock, 2 * MIB, 8 * MIB)).await;
    let budget = proxy.budget();
    let mut client = RawClient::connect(proxy.addr()).await?;
    client.send(&head_declaring(MIB)).await?;
    client.send(&vec![b'x'; 256 * KIB]).await?;
    eventually("the received part is charged", || budget.used() > 0).await?;

    client.close_abrupt()?;

    eventually("the abort releases the reservation", || budget.used() == 0).await?;
    counted_once(&proxy, Outcome::ClientAborted).await?;
    assert!(mock.connections().is_empty(), "the engine never saw it");
    Ok(())
}

// An abort after the whole body was sent, while the engine does not read it, releases the
// reservation too and closes the upstream.
#[cfg_attr(
    target_os = "macos",
    ignore = "macOS can drop the reset of an abortive close with bytes in flight (README, Platforms)"
)]
#[tokio::test]
async fn reservation_is_released_after_client_abort_with_a_non_reading_upstream() -> TestResult {
    let (mock, proxy, client) = big_body_to_non_reading_upstream().await?;
    let budget = proxy.budget();
    eventually("the body is charged", || budget.used() > 0).await?;

    client.close_abrupt()?;

    mock.wait_closed(0, IO_TIMEOUT).await?;
    eventually("the abort releases the reservation", || budget.used() == 0).await?;
    assert_eq!(mock.close_kind(0).await, CloseKind::Reset);
    Ok(())
}

// ---------------------------------------------------------------------------------------
// Upstream killed mid-SSE line
// ---------------------------------------------------------------------------------------

/// Truncated SSE `data:` line written right before the mock kills the upstream connection.
const PARTIAL_SSE_LINE: &[u8] = br#"data: {"choices":[{"delta":{"con"#;

/// Script for an upstream killed mid-line: request, SSE head, three complete events, a truncated
/// fourth line, a wait until the client holds all four chunks, then an abrupt or premature close.
fn sse_kill_script(release: Arc<Notify>, how: CloseHow) -> Vec<Step> {
    let mut steps = read_request();
    steps.push(Step::SseHead);
    for event in EVENTS {
        steps.push(Step::Chunk(event.to_vec()));
    }
    steps.push(Step::Chunk(PARTIAL_SSE_LINE.to_vec()));
    steps.push(Step::WaitFor(release));
    steps.push(Step::Close(how));
    steps
}

/// Checks that the post-kill tail consists of exactly one `UpstreamError` SSE frame and that
/// the complete stream carries no `[DONE]` sentinel.
fn assert_kill_tail(tail: &[Vec<u8>], whole: &[u8], how: CloseHow) {
    let expected_frame = reply::SseError::UpstreamError.frame();
    assert_eq!(
        tail.len(),
        1,
        "{how:?}: expected exactly one SSE error frame, got {tail:?}"
    );
    assert_eq!(
        tail[0].as_slice(),
        expected_frame,
        "{how:?}: SSE error frame must match UpstreamError"
    );
    assert_eq!(
        whole
            .windows(expected_frame.len())
            .filter(|window| *window == expected_frame)
            .count(),
        1,
        "{how:?}: the stream must contain exactly one SSE error frame"
    );
    assert!(
        !whole
            .windows(b"[DONE]".len())
            .any(|window| window == b"[DONE]"),
        "{how:?}: a killed SSE stream must never emit [DONE]"
    );
}

/// Runs the mid-line kill scenario with the mock killing the upstream connection via `how`.
async fn upstream_kill_mid_sse_line(how: CloseHow) -> TestResult {
    let release = Arc::new(Notify::new());
    let steps = sse_kill_script(Arc::clone(&release), how);
    let mock = Mock::start(move |_| steps.clone());
    let proxy = start(&mock).await;

    let mut client = RawClient::connect(proxy.addr()).await?;
    client.send(&stream_request()).await?;
    let head = client.read_head().await?;
    assert_eq!(head.status, 200, "{how:?}");

    let mut whole = Vec::new();
    for expected in EVENTS {
        let chunk = client
            .read_chunk()
            .await?
            .ok_or_else(|| format!("{how:?}: stream ended before complete event"))?;
        assert_eq!(chunk.as_slice(), expected, "{how:?}");
        whole.extend_from_slice(&chunk);
    }
    let partial = client
        .read_chunk()
        .await?
        .ok_or_else(|| format!("{how:?}: stream ended before partial-line chunk"))?;
    assert_eq!(partial.as_slice(), PARTIAL_SSE_LINE, "{how:?}");
    whole.extend_from_slice(&partial);
    assert_eq!(
        mock.chunks_emitted(),
        4,
        "{how:?}: precondition: three events and the partial line were emitted"
    );

    // Release only after the fourth partial-line chunk is held so `Close` cannot race ahead.
    release.notify_one();

    let read_tail = async {
        let mut chunks = Vec::new();
        while let Some(chunk) = client.read_chunk().await? {
            chunks.push(chunk);
        }
        io::Result::Ok(chunks)
    };
    let tail = timeout(IO_TIMEOUT, read_tail)
        .await
        .map_err(|_elapsed| format!("{how:?}: stream hung instead of ending cleanly"))??;
    for chunk in &tail {
        whole.extend_from_slice(chunk);
    }
    assert_kill_tail(&tail, &whole, how);

    mock.wait_closed(0, IO_TIMEOUT).await?;
    counted_once(&proxy, Outcome::UpstreamError).await?;
    assert_eq!(
        proxy.pools().requests(Outcome::Completed),
        0,
        "{how:?}: a killed stream is never completed"
    );
    assert_eq!(
        proxy.pools().requests(Outcome::ClientAborted),
        0,
        "{how:?}: the upstream failed, the client did not abort"
    );
    in_flight_drained(&proxy).await?;
    assert_eq!(
        proxy.budget().used(),
        0,
        "{how:?}: the request-body budget must be empty after the stream ends"
    );
    Ok(())
}

// An upstream killed after three valid SSE chunks and mid-line yields exactly one well-formed SSE
// error frame with no `[DONE]`, ends cleanly, counts `upstream_error`, and reclaims in-flight and
// body-budget resources.
#[tokio::test]
async fn chaos_upstream_kill_mid_sse_line_emits_one_error_frame_and_reclaims_resources()
-> TestResult {
    upstream_kill_mid_sse_line(CloseHow::Reset).await?;
    upstream_kill_mid_sse_line(CloseHow::Fin).await
}
