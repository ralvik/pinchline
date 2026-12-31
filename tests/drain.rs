//! The drain of a serving proxy: `/readyz`, streams that finish, the
//! forced stop at the end of `timeouts.drain`, and the checks that stop when the drain begins.
//!
//! The proxy runs in-process on one current-thread runtime, bound to port 0, with an admin
//! listener, in front of the scriptable mock engine. Time is never paused: every wait is an event
//! under `IO_TIMEOUT`, which only tells "never" from "late". Tests that need the forced stop use
//! a `drain` of a few hundred milliseconds at most and wait for what the stop causes; tests that
//! need the streams to finish first use a `drain` far longer than the test. The two tests of the
//! close after a refused body measure how long `serve` takes, within bounds seconds apart.

mod common;

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use common::{
    CloseKind, IO_TIMEOUT, Mock, ProxyHandle, RawClient, Step, TestResult, admin_get,
    assert_chunk_cut, chat_request, client_sending, error_body, eventually, in_flight_drained,
    read_all_chunks, read_then, start_proxy,
};
use pinchline::metrics::Outcome;
use pinchline::reply::{self, SseError};
use pinchline::state::{CheckResult, UpstreamState, UpstreamView};
use tokio::net::TcpStream;
use tokio::sync::Notify;
use tokio::time::{Instant, timeout};

/// A `drain` long enough that the forced stop never comes during a test.
const LONG_DRAIN: &str = "60s";

/// A `drain` short enough to wait out in a test, long enough to start every request first.
const SHORT_DRAIN: &str = "400ms";

/// The configuration text: one pool `main` in front of `upstream`, an admin listener, and the
/// given `drain`, extra pool lines and health table.
fn toml(upstream: SocketAddr, drain: &str, pool: &str, health: &str) -> String {
    format!(
        "listen_addr = \"127.0.0.1:0\"\nadmin_addr = \"127.0.0.1:0\"\ndefault_pool = \"main\"\n\n\
         [pools.main]\nmodels = [\"m\"]\nupstreams = [\"http://{upstream}\"]\n{pool}\n\n\
         [timeouts]\ndrain = \"{drain}\"\n\n{health}\n"
    )
}

/// A health table that runs no check.
const NO_CHECKS: &str = "[health_check]\nmode = \"off\"\n";

/// The proxy under test and the engine behind its one pool.
struct Proxy {
    handle: ProxyHandle,
    mock: Mock,
}

impl Proxy {
    async fn start(mock: Mock, drain: &str, pool: &str, health: &str) -> Self {
        let handle = start_proxy(&toml(mock.addr(), drain, pool, health)).await;
        Self { handle, mock }
    }

    /// Applies a configuration built as at the start, as a reload of the file would.
    fn reload(&self, drain: &str, pool: &str, health: &str) -> TestResult {
        self.handle
            .reload(&toml(self.mock.addr(), drain, pool, health))
    }

    /// Waits until the data listener is closed: the phase has turned to draining by then.
    async fn drain_started(&self) -> TestResult {
        timeout(IO_TIMEOUT, async {
            while let Ok(early) = TcpStream::connect(self.handle.addr()).await {
                drop(early);
                tokio::task::yield_now().await;
            }
        })
        .await
        .map_err(|_late| "the data listener still accepts: the drain did not start")?;
        Ok(())
    }

    /// Opens a connection to the admin listener.
    async fn admin(&self) -> TestResult<RawClient> {
        let addr = self.handle.admin_addr().ok_or("admin listener not bound")?;
        Ok(RawClient::connect(addr).await?)
    }

    /// The view of the upstream behind the pool.
    fn upstream(&self) -> TestResult<UpstreamView> {
        self.handle.upstream_view(self.mock.addr())
    }
}

/// A light request: `GET` with no body.
fn light_request() -> Vec<u8> {
    RawClient::request("GET", "/v1/models", &[("host", "p")], None)
}

/// Reads the `503 server_shutdown` a request that had sent nothing gets: status, the
/// `Retry-After` and `Connection: close` headers, and the body of the reply.
async fn expect_shutdown_reply(client: &mut RawClient, which: &str) -> TestResult {
    let head = client.read_head().await?;
    let body = client.read_body_content_length(&head).await?;
    assert_eq!(head.status, 503, "{which}");
    assert_eq!(body, error_body(reply::Error::ServerShutdown), "{which}");
    let retry: u32 = head
        .header("retry-after")
        .ok_or_else(|| format!("{which}: no Retry-After"))?
        .parse()?;
    assert!((1..=3).contains(&retry), "{which}: Retry-After {retry}");
    assert_eq!(head.header("connection"), Some("close"), "{which}");
    Ok(())
}

// `/readyz` is `200` while serving and turns `503` as the drain starts, on the same
// admin connection and on a new one, while `/healthz` stays `200` for as long as the process lives.
// A data request in flight keeps the drain open, so the admin listener is observed during it.
#[tokio::test]
async fn readyz_turns_503_while_healthz_stays_200_during_drain() -> TestResult {
    let mock = Mock::start(|_| read_then(vec![Step::Hold]));
    let mut proxy = Proxy::start(mock, LONG_DRAIN, "max_in_flight = 4", NO_CHECKS).await;
    let mut admin = proxy.admin().await?;
    assert_eq!(admin_get(&mut admin, "/readyz").await?, 200, "serving");
    assert_eq!(admin_get(&mut admin, "/healthz").await?, 200, "serving");
    let busy = client_sending(&proxy.handle, &chat_request(false)).await?;
    proxy.mock.wait_accepted(1, IO_TIMEOUT).await?;

    proxy.handle.start_drain()?;
    proxy.drain_started().await?;

    assert_eq!(
        admin_get(&mut admin, "/readyz").await?,
        503,
        "same connection"
    );
    assert_eq!(
        admin_get(&mut admin, "/healthz").await?,
        200,
        "same connection"
    );
    assert_eq!(
        admin_get(&mut proxy.admin().await?, "/readyz").await?,
        503,
        "new connection"
    );
    assert_eq!(
        admin_get(&mut proxy.admin().await?, "/healthz").await?,
        200,
        "new connection"
    );
    assert!(
        proxy.handle.is_serving(),
        "the request in flight holds the drain open"
    );

    drop(busy);
    proxy.handle.shutdown().await?;
    Ok(())
}

// A response that finishes within the drain window completes untouched, with its
// terminating chunk and no error frame, SSE and non-SSE alike; `serve` returns once they have.
#[tokio::test]
async fn drain_completes_short_streams() -> TestResult {
    let sse_gate = Arc::new(Notify::new());
    let json_gate = Arc::new(Notify::new());
    let (for_sse, for_json) = (Arc::clone(&sse_gate), Arc::clone(&json_gate));
    let mock = Mock::start(move |idx| {
        if idx == 0 {
            read_then(vec![
                Step::SseHead,
                Step::Chunk(b"data: one\n\n".to_vec()),
                Step::WaitFor(Arc::clone(&for_sse)),
                Step::Chunk(b"data: two\n\n".to_vec()),
                Step::Chunk(b"data: [DONE]\n\n".to_vec()),
                Step::EndChunks,
            ])
        } else {
            let mut steps = read_then(vec![Step::WaitFor(Arc::clone(&for_json))]);
            steps.extend(Step::response(
                200,
                &[("content-type", "application/json")],
                b"{\"done\":true}",
            ));
            steps
        }
    });
    let mut proxy = Proxy::start(mock, LONG_DRAIN, "max_in_flight = 4", NO_CHECKS).await;
    let mut stream = client_sending(&proxy.handle, &chat_request(true)).await?;
    assert_eq!(stream.read_head().await?.status, 200);
    assert_eq!(
        stream.read_chunk().await?.as_deref(),
        Some(b"data: one\n\n".as_slice())
    );
    let mut unary = client_sending(&proxy.handle, &chat_request(false)).await?;
    proxy.mock.wait_accepted(2, IO_TIMEOUT).await?;
    eventually("both requests hold a slot", || {
        proxy.handle.pools().in_flight() == 2
    })
    .await?;

    proxy.handle.start_drain()?;
    proxy.drain_started().await?;
    assert!(proxy.handle.is_serving(), "two responses are in progress");
    sse_gate.notify_one();
    json_gate.notify_one();

    let rest = read_all_chunks(&mut stream).await?;
    assert_eq!(rest, b"data: two\n\ndata: [DONE]\n\n");
    let head = unary.read_head().await?;
    assert_eq!(head.status, 200);
    assert_eq!(
        unary.read_body_content_length(&head).await?,
        b"{\"done\":true}"
    );
    proxy.handle.shutdown().await?;
    assert_eq!(proxy.handle.pools().requests(Outcome::Completed), 2);
    assert_eq!(proxy.handle.pools().requests(Outcome::Shutdown), 0);
    in_flight_drained(&proxy.handle).await?;
    Ok(())
}

// A stream that does not finish within `drain` is told so: it receives the
// `server_shutdown` error frame, then its chunked body ends cleanly, and the upstream is reset.
// The cut is no failure of the engine.
#[tokio::test]
async fn drain_cuts_long_sse_with_shutdown_frame() -> TestResult {
    let mock = Mock::start(|_| {
        read_then(vec![
            Step::SseHead,
            Step::Chunk(b"data: one\n\n".to_vec()),
            Step::Hold,
        ])
    });
    let mut proxy = Proxy::start(mock, SHORT_DRAIN, "max_in_flight = 4", NO_CHECKS).await;
    let mut client = client_sending(&proxy.handle, &chat_request(true)).await?;
    assert_eq!(client.read_head().await?.status, 200);
    assert_eq!(
        client.read_chunk().await?.as_deref(),
        Some(b"data: one\n\n".as_slice())
    );

    proxy.handle.start_drain()?;

    let rest = read_all_chunks(&mut client).await?;
    assert_eq!(rest, SseError::ServerShutdown.frame());
    eventually("the cut is counted as shutdown", || {
        proxy.handle.pools().requests(Outcome::Shutdown) == 1
    })
    .await?;
    in_flight_drained(&proxy.handle).await?;
    proxy.mock.wait_closed(0, IO_TIMEOUT).await?;
    assert_eq!(proxy.mock.close_kind(0).await, CloseKind::Reset);
    let only = proxy.upstream()?;
    assert_eq!(only.state(), UpstreamState::Healthy);
    proxy.handle.shutdown().await?;
    assert_eq!(proxy.handle.pools().requests(Outcome::Completed), 0);
    assert_eq!(proxy.handle.pools().requests(Outcome::IdleTimeout), 0);
    Ok(())
}

// The window is that of the configuration current when the drain begins: not of the one the proxy
// was bound with, nor of the one the stream started on. Either of those is `LONG_DRAIN`, far past
// `IO_TIMEOUT`, so the stream would not be cut in time.
#[tokio::test]
async fn drain_window_is_that_of_the_configuration_at_the_start_of_the_drain() -> TestResult {
    let mock = Mock::start(|_| {
        read_then(vec![
            Step::SseHead,
            Step::Chunk(b"data: one\n\n".to_vec()),
            Step::Hold,
        ])
    });
    let mut proxy = Proxy::start(mock, LONG_DRAIN, "max_in_flight = 4", NO_CHECKS).await;
    let mut client = client_sending(&proxy.handle, &chat_request(true)).await?;
    assert_eq!(client.read_head().await?.status, 200);
    assert_eq!(
        client.read_chunk().await?.as_deref(),
        Some(b"data: one\n\n".as_slice())
    );

    proxy.reload(SHORT_DRAIN, "max_in_flight = 4", NO_CHECKS)?;
    proxy.handle.start_drain()?;

    let rest = read_all_chunks(&mut client).await?;
    assert_eq!(rest, SseError::ServerShutdown.frame());
    proxy.handle.shutdown().await?;
    Ok(())
}

// Requests that have sent nothing at the forced stop each get `503 server_shutdown`
// with `Retry-After` and `Connection: close`: one waiting in the queue, one waiting for the
// response head of a non-streaming exchange, and one in the SSE header hold (only a keep-alive
// ping so far). None of them is a failure of the engine, and none is counted as a timeout.
#[tokio::test]
async fn drain_answers_503_server_shutdown_to_queued_awaiting_head_and_held_requests() -> TestResult
{
    let mock = Mock::start(|idx| match idx {
        // Waiting for the response head.
        0 => read_then(vec![Step::Hold]),
        // In the header hold: the head and a ping, never a data chunk.
        _ => read_then(vec![Step::SseHead, Step::Ping, Step::Hold]),
    });
    let mut proxy = Proxy::start(
        mock,
        SHORT_DRAIN,
        "max_in_flight = 2\nmax_queue_depth = 4\nqueue_timeout = \"60s\"",
        NO_CHECKS,
    )
    .await;
    let mut awaiting_head = client_sending(&proxy.handle, &chat_request(false)).await?;
    proxy.mock.wait_accepted(1, IO_TIMEOUT).await?;
    let mut held = client_sending(&proxy.handle, &chat_request(true)).await?;
    proxy.mock.wait_accepted(2, IO_TIMEOUT).await?;
    eventually("both slots are taken", || {
        proxy.handle.pools().in_flight() == 2
    })
    .await?;
    let mut queued = client_sending(&proxy.handle, &chat_request(false)).await?;
    eventually("the third request waits in the queue", || {
        proxy.handle.pools().queued() == 1
    })
    .await?;

    proxy.handle.start_drain()?;

    expect_shutdown_reply(&mut queued, "queued").await?;
    expect_shutdown_reply(&mut awaiting_head, "awaiting the head").await?;
    expect_shutdown_reply(&mut held, "in the header hold").await?;
    eventually("the three requests are counted as shutdown", || {
        proxy.handle.pools().requests(Outcome::Shutdown) == 3
    })
    .await?;
    in_flight_drained(&proxy.handle).await?;
    for idx in 0..2 {
        proxy.mock.wait_closed(idx, IO_TIMEOUT).await?;
        assert_eq!(proxy.mock.close_kind(idx).await, CloseKind::Reset, "{idx}");
    }
    assert_eq!(
        proxy.mock.connections().len(),
        2,
        "the queued one never dialed"
    );
    let only = proxy.upstream()?;
    assert_eq!(only.state(), UpstreamState::Healthy);
    for outcome in [
        Outcome::ShedQueueTimeout,
        Outcome::TtftTimeout,
        Outcome::TotalTimeout,
        Outcome::UpstreamError,
    ] {
        assert_eq!(proxy.handle.pools().requests(outcome), 0, "{outcome:?}");
    }
    proxy.handle.shutdown().await?;
    Ok(())
}

// A non-SSE response in progress is aborted, not ended: the client sees the connection
// cut in the middle of its chunked body, with no terminating chunk and no error frame.
#[tokio::test]
async fn drain_aborts_non_sse_in_progress() -> TestResult {
    let mock = Mock::start(|_| {
        read_then(vec![
            Step::head(
                200,
                &[
                    ("content-type", "application/json"),
                    ("transfer-encoding", "chunked"),
                ],
            ),
            Step::Chunk(b"{\"partial\":1".to_vec()),
            Step::Hold,
        ])
    });
    let mut proxy = Proxy::start(mock, SHORT_DRAIN, "max_in_flight = 4", NO_CHECKS).await;
    let mut client = client_sending(&proxy.handle, &chat_request(false)).await?;
    assert_eq!(client.read_head().await?.status, 200);
    assert_eq!(
        client.read_chunk().await?.as_deref(),
        Some(b"{\"partial\":1".as_slice())
    );

    proxy.handle.start_drain()?;

    assert_chunk_cut(client.read_chunk().await, "the forced stop of the drain")?;
    eventually("the abort is counted as shutdown", || {
        proxy.handle.pools().requests(Outcome::Shutdown) == 1
    })
    .await?;
    in_flight_drained(&proxy.handle).await?;
    proxy.mock.wait_closed(0, IO_TIMEOUT).await?;
    assert_eq!(proxy.mock.close_kind(0).await, CloseKind::Reset);
    let only = proxy.upstream()?;
    assert_eq!(only.state(), UpstreamState::Healthy);
    assert_eq!(proxy.handle.pools().requests(Outcome::TotalTimeout), 0);
    assert_eq!(proxy.handle.pools().requests(Outcome::UpstreamError), 0);
    proxy.handle.shutdown().await?;
    Ok(())
}

// A light request holds no slot but takes a stop of its own before its pick, so
// one still waiting for its response head at the forced stop gets `503 server_shutdown`, and its
// light unit is released.
#[tokio::test]
async fn drain_answers_503_to_light_request_awaiting_head() -> TestResult {
    let mock = Mock::start(|_| read_then(vec![Step::Hold]));
    let mut proxy = Proxy::start(mock, SHORT_DRAIN, "max_in_flight = 4", NO_CHECKS).await;
    let mut client = client_sending(&proxy.handle, &light_request()).await?;
    proxy.mock.wait_accepted(1, IO_TIMEOUT).await?;
    eventually("the light request holds a unit", || {
        proxy.handle.pools().light() == 1
    })
    .await?;

    proxy.handle.start_drain()?;

    expect_shutdown_reply(&mut client, "light request").await?;
    eventually("the request is counted as shutdown", || {
        proxy.handle.pools().requests(Outcome::Shutdown) == 1
    })
    .await?;
    in_flight_drained(&proxy.handle).await?;
    proxy.mock.wait_closed(0, IO_TIMEOUT).await?;
    assert_eq!(proxy.mock.close_kind(0).await, CloseKind::Reset);
    assert_eq!(proxy.handle.pools().requests(Outcome::TotalTimeout), 0);
    proxy.handle.shutdown().await?;
    Ok(())
}

// When the drain begins, a running check is stopped, not finished, and no
// check holds a slot or a socket while the data requests are still going on. The data request
// keeps the drain open, so the canary must be gone while `serve` is still waiting.
#[tokio::test]
async fn no_check_runs_when_drain_starts() -> TestResult {
    let mock = Mock::start(|_| read_then(vec![Step::Hold]));
    let health = "[health_check]\nmode = \"generate\"\ninterval = \"1s\"\ntimeout = \"1s\"\n";
    let mut proxy = Proxy::start(mock, LONG_DRAIN, "max_in_flight = 4", health).await;
    let only = proxy.upstream()?;
    let request = client_sending(&proxy.handle, &chat_request(true)).await?;
    eventually("the data request holds a slot", || {
        proxy.mock.open_connections() == 1 && only.in_flight() == 1
    })
    .await?;
    eventually("the canary is running and holds a slot", || {
        proxy.mock.open_connections() == 2 && only.in_flight() == 2
    })
    .await?;

    proxy.handle.start_drain()?;

    eventually(
        "the canary is stopped while the data request goes on",
        || proxy.mock.open_connections() == 1 && only.in_flight() == 1,
    )
    .await?;
    assert!(
        proxy.handle.is_serving(),
        "the data request holds the drain"
    );
    assert_eq!(only.in_flight(), 1, "only the data request holds a slot");

    drop(request);
    proxy.handle.shutdown().await?;
    assert_eq!(only.in_flight(), 0, "every slot is free when serve returns");
    assert_eq!(
        only.health_checks(CheckResult::Fail) + only.health_checks(CheckResult::Inconclusive),
        0,
        "the canary was stopped, not timed out"
    );
    Ok(())
}

/// A client whose body was refused for its declared length before it sent any of it, and that has
/// read the whole answer and its `FIN` but has not closed.
async fn refused_and_still_open(proxy: &Proxy) -> TestResult<RawClient> {
    let request = RawClient::request(
        "POST",
        "/v1/chat/completions",
        &[("host", "p"), ("content-length", "1073741824")],
        None,
    );
    let mut client = client_sending(&proxy.handle, &request).await?;
    let head = client.read_head().await?;
    assert_eq!(head.status, 413);
    let body = client.read_body_content_length(&head).await?;
    assert_eq!(body, error_body(reply::Error::RequestTooLarge));
    let rest = client.read_to_end().await?;
    assert!(rest.is_empty(), "bytes after the answer: {rest:?}");
    Ok(client)
}

// The proxy waits up to one second for a silent client to close after an answer given before its
// body was read. Within the window the drain lets that wait run to its end, like a response.
#[tokio::test]
async fn drain_waits_for_a_lingering_close() -> TestResult {
    /// How long the proxy waits for a client that sends nothing.
    const IDLE: Duration = Duration::from_secs(1);
    /// Well below the five seconds a client that keeps sending would be given.
    const LATEST: Duration = Duration::from_secs(4);

    let mock = Mock::start(|_| read_then(vec![Step::Hold]));
    let mut proxy = Proxy::start(mock, LONG_DRAIN, "max_in_flight = 4", NO_CHECKS).await;
    // Taken before the answer, so the wait cannot have started earlier.
    let started = Instant::now();
    let client = refused_and_still_open(&proxy).await?;

    proxy.handle.shutdown().await?;

    let elapsed = started.elapsed();
    assert!(
        (IDLE..LATEST).contains(&elapsed),
        "serve returned {elapsed:?} after the request, expected the wait of {IDLE:?}"
    );
    drop(client);
    Ok(())
}

// A client that keeps sending can hold such a connection for five seconds, but not the drain: once
// the window is over `serve` returns within the grace of one second.
#[tokio::test]
async fn a_lingering_close_does_not_extend_the_forced_stop() -> TestResult {
    const WINDOW: Duration = Duration::from_millis(100);
    /// Well above the window plus the grace, well below the five seconds.
    const LATEST: Duration = Duration::from_secs(3);

    let mock = Mock::start(|_| read_then(vec![Step::Hold]));
    let mut proxy = Proxy::start(mock, "100ms", "max_in_flight = 4", NO_CHECKS).await;
    let mut client = refused_and_still_open(&proxy).await?;
    assert_eq!(
        proxy.handle.metrics().connections_active(),
        1,
        "the proxy must still wait for the client to close"
    );

    let started = Instant::now();
    tokio::select! {
        ended = proxy.handle.shutdown() => ended?,
        err = client.trickle() => return Err(format!("the connection was cut early: {err}").into()),
    }

    let elapsed = started.elapsed();
    assert!(
        (WINDOW..LATEST).contains(&elapsed),
        "serve returned {elapsed:?} after the start of the drain"
    );
    Ok(())
}
