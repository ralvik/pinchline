//! The server: listeners, connection caps, the admin routes, the counters of live connections and
//! the stop on shutdown.
//!
//! The proxy runs in-process on one current-thread runtime, bound to port 0, in front of the
//! scriptable mock engine. Time is never paused and nothing sleeps: every wait is an event under
//! a 5 s bound that only tells "never" from "late". The few checks that something did *not*
//! happen use a short bound after a full round trip on another connection, which is the point
//! at which the server would already have acted.

mod common;

use std::net::{SocketAddr, TcpListener as StdListener};
use std::pin::Pin;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use common::{IO_TIMEOUT, Mock, RawClient, Step, TestResult, eventually};
use pinchline::RunError;
use pinchline::config::Config;
use pinchline::metrics::{AcceptKind, Metrics, Outcome};
use pinchline::server::{ADMIN_CAP, Server, serve_connection};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio::time::timeout;

/// How long "nothing happens" is observed after the event that would have caused it.
const ABSENCE: Duration = Duration::from_millis(100);

/// A mock engine answering every request with `200` and the body `ok`.
fn engine() -> Mock {
    Mock::start(|_| {
        let mut steps = vec![Step::ReadHead];
        steps.extend(Step::response(200, &[], b"ok"));
        steps
    })
}

fn toml(upstream: SocketAddr, listen: &str, max_connections: u32) -> String {
    toml_with(upstream, listen, max_connections, "", "")
}

/// `limits` and `timeouts` are extra key lines of the `[limits]` and `[timeouts]` tables.
fn toml_with(
    upstream: SocketAddr,
    listen: &str,
    max_connections: u32,
    limits: &str,
    timeouts: &str,
) -> String {
    format!(
        "listen_addr = \"{listen}\"\nadmin_addr = \"127.0.0.1:0\"\ndefault_pool = \"chat\"\n\n\
         [pools.chat]\nmodels = [\"m\"]\nupstreams = [\"http://{upstream}\"]\nmax_in_flight = 4\n\n\
         [limits]\nmax_connections = {max_connections}\n{limits}\n\n[timeouts]\n{timeouts}\n\n\
         [health_check]\nmode = \"off\"\n"
    )
}

fn config(upstream: SocketAddr, max_connections: u32) -> TestResult<Config> {
    Ok(Config::parse(
        toml(upstream, "127.0.0.1:0", max_connections),
        &|_| None,
    )?)
}

/// A proxy serving in a task, with the shutdown under the test's control.
struct Proxy {
    addr: SocketAddr,
    admin: SocketAddr,
    metrics: Metrics,
    mock: Mock,
    stop: Option<oneshot::Sender<()>>,
    task: JoinHandle<()>,
}

impl Proxy {
    async fn start(max_connections: u32) -> TestResult<Self> {
        let mock = engine();
        let config = config(mock.addr(), max_connections)?;
        Self::with_config(mock, config).await
    }

    /// A proxy with extra key lines in the `[limits]` and `[timeouts]` tables.
    async fn start_with(limits: &str, timeouts: &str) -> TestResult<Self> {
        let mock = engine();
        let text = toml_with(mock.addr(), "127.0.0.1:0", 8, limits, timeouts);
        let config = Config::parse(text, &|_| None)?;
        Self::with_config(mock, config).await
    }

    async fn with_config(mock: Mock, config: Config) -> TestResult<Self> {
        let server = Server::bind(config).await?;
        let addr = server.local_addr();
        let admin = server.admin_addr().ok_or("admin listener not bound")?;
        let metrics = server.metrics();
        let (stop, stopped) = oneshot::channel::<()>();
        let task = tokio::spawn(server.serve(async move {
            // A dropped sender also stops the server: the test is over.
            let _ = stopped.await;
        }));
        Ok(Self {
            addr,
            admin,
            metrics,
            mock,
            stop: Some(stop),
            task,
        })
    }

    fn signal_shutdown(&mut self) -> TestResult {
        self.stop
            .take()
            .ok_or("shutdown already signalled")?
            .send(())
            .map_err(|()| "the server task is already gone")?;
        Ok(())
    }
}

/// One GET on an open connection: the status and the body.
async fn get(client: &mut RawClient, path: &str) -> TestResult<(u16, Vec<u8>)> {
    client
        .send(&RawClient::request("GET", path, &[("host", "t")], None))
        .await?;
    let head = client.read_head().await?;
    let body = client.read_body_content_length(&head).await?;
    Ok((head.status, body))
}

// The admin listener's one real route.
#[tokio::test]
async fn admin_healthz_returns_200() -> TestResult {
    let proxy = Proxy::start(8).await?;
    let mut client = RawClient::connect(proxy.admin).await?;

    let (status, body) = get(&mut client, "/healthz").await?;

    assert_eq!(status, 200);
    assert_eq!(body, b"ok");
    Ok(())
}

// Anything else is 404 with an empty body, and the admin listener never reaches the data plane.
#[tokio::test]
async fn admin_unknown_path_is_404() -> TestResult {
    let proxy = Proxy::start(8).await?;
    let mut client = RawClient::connect(proxy.admin).await?;

    for path in ["/nope", "/v1/models", "/healthz/extra"] {
        let (status, body) = get(&mut client, path).await?;
        assert_eq!(status, 404, "{path}");
        assert!(body.is_empty(), "{path}: empty body");
    }
    assert!(
        proxy.mock.connections().is_empty(),
        "no admin request was relayed to the engine"
    );
    Ok(())
}

// Only `GET` is the health route: any other method on the same path is 404 like an unknown path.
#[tokio::test]
async fn admin_healthz_answers_get_only() -> TestResult {
    let proxy = Proxy::start(8).await?;
    let mut client = RawClient::connect(proxy.admin).await?;

    for method in ["POST", "DELETE"] {
        client
            .send(&RawClient::request(
                method,
                "/healthz",
                &[("host", "t"), ("content-length", "0")],
                None,
            ))
            .await?;
        let head = client.read_head().await?;
        let body = client.read_body_content_length(&head).await?;
        assert_eq!(head.status, 404, "{method}");
        assert!(body.is_empty(), "{method}: empty body");
    }
    Ok(())
}

// The admin listener takes a permit before accept, from a fixed pool of `ADMIN_CAP`.
//
// Observable from outside: the first connection past the cap completes the TCP handshake (the
// kernel backlog) but its request is not answered until one of the held connections closes. The
// connection counters describe the data listener alone, so they say nothing here.
#[tokio::test]
async fn admin_listener_caps_connections_at_the_admin_cap() -> TestResult {
    let proxy = Proxy::start(8).await?;
    let cap = usize::try_from(ADMIN_CAP)?;

    // `ADMIN_CAP` connections, each proven accepted by a served request, then left idle.
    let mut clients = Vec::new();
    for n in 0..cap {
        let mut client = RawClient::connect(proxy.admin).await?;
        let (status, _) = get(&mut client, "/healthz").await?;
        assert_eq!(status, 200, "connection {n}");
        clients.push(client);
    }

    // The next one completes the TCP handshake (the kernel backlog) but is not served.
    let mut extra = RawClient::connect(proxy.admin).await?;
    extra
        .send(&RawClient::request(
            "GET",
            "/healthz",
            &[("host", "t")],
            None,
        ))
        .await?;
    // A full round trip on a held connection gives the accept loop every chance to take it.
    assert_eq!(get(&mut clients[0], "/healthz").await?.0, 200);
    assert!(
        timeout(ABSENCE, extra.read_head()).await.is_err(),
        "connection {} must wait for a permit",
        cap + 1
    );

    // One connection closes, and the waiting one is served.
    clients.remove(0).close().await?;
    let head = extra.read_head().await?;
    assert_eq!(head.status, 200);
    Ok(())
}

// The admin listener's connections and accept errors are not counted in the data-plane metrics. The
// admin client stays open throughout, so a gauge that counted it would read 1 while it is held, and
// a data connection afterwards must bring each counter to exactly 1.
#[tokio::test]
async fn admin_connections_are_not_counted() -> TestResult {
    let proxy = Proxy::start(8).await?;
    let mut admin = RawClient::connect(proxy.admin).await?;

    assert_eq!(get(&mut admin, "/healthz").await?.0, 200);
    assert_eq!(get(&mut admin, "/nope").await?.0, 404);

    assert_eq!(proxy.metrics.connections_accepted(), 0, "accepted");
    assert_eq!(proxy.metrics.connections_active(), 0, "active");
    for kind in [AcceptKind::Resource, AcceptKind::Other] {
        assert_eq!(proxy.metrics.accept_errors(kind), 0, "{kind:?}");
    }

    // A data connection is the first one the counters see, with the admin one still open.
    let mut data = RawClient::connect(proxy.addr).await?;
    assert_eq!(get(&mut data, "/v1/models").await?.0, 200);
    assert_eq!(proxy.metrics.connections_accepted(), 1, "accepted");
    assert_eq!(proxy.metrics.connections_active(), 1, "active");

    // Closing the admin connection must not move the gauge either.
    admin.close().await?;
    let mut again = RawClient::connect(proxy.admin).await?;
    assert_eq!(get(&mut again, "/healthz").await?.0, 200);
    assert_eq!(proxy.metrics.connections_accepted(), 1, "accepted");
    assert_eq!(proxy.metrics.connections_active(), 1, "active");
    Ok(())
}

// The permit comes before accept(). At the cap the proxy stops accepting, so the kernel holds the
// next client in the backlog; the accept counter is what tells the two apart, and it is the only
// external observable of the order (the counter is incremented at the accept). The assertions are
// that `connections_accepted()` never exceeds the permits while the connections are open, and that
// the next one is counted only after a permit is returned.
#[tokio::test]
async fn data_listener_takes_a_permit_before_accept() -> TestResult {
    let proxy = Proxy::start(2).await?;

    let mut a = RawClient::connect(proxy.addr).await?;
    assert_eq!(get(&mut a, "/v1/models").await?, (200, b"ok".to_vec()));
    let mut b = RawClient::connect(proxy.addr).await?;
    assert_eq!(get(&mut b, "/v1/models").await?, (200, b"ok".to_vec()));
    assert_eq!(proxy.metrics.connections_accepted(), 2);

    // C connects and sends its request; the kernel accepts the handshake, the proxy does not.
    let mut c = RawClient::connect(proxy.addr).await?;
    c.send(&RawClient::request(
        "GET",
        "/v1/models",
        &[("host", "t")],
        None,
    ))
    .await?;
    // A full request/response on A after C's request was sent: the accept loop has had its turn.
    assert_eq!(get(&mut a, "/v1/models").await?.0, 200);
    assert_eq!(
        proxy.metrics.connections_accepted(),
        2,
        "C was not accepted at the cap"
    );
    assert!(
        timeout(ABSENCE, c.read_head()).await.is_err(),
        "C must not be served at the cap"
    );

    // A closes, its permit returns, and C is accepted and answered.
    a.close().await?;
    let head = c.read_head().await?;
    assert_eq!(head.status, 200);
    assert_eq!(proxy.metrics.connections_accepted(), 3);
    drop(b);
    Ok(())
}

// `header_read_timeout(client_idle)`. A client that sends half a head and then waits is closed by
// the server once `client_idle` has passed. The wait is on the connection ending, under the 5 s
// client bound: without the setting hyper's own 30 s default applies and the read times out here.
// (`tune_downstream`, the other downstream tuning, has no reliable external observable through
// `Server`; it is covered by tests/io.rs.)
#[tokio::test]
async fn server_closes_a_connection_that_never_finishes_its_head() -> TestResult {
    let proxy = Proxy::start_with("", "client_idle = \"200ms\"").await?;
    let mut client = RawClient::connect(proxy.addr).await?;
    client
        .send(b"GET /v1/models HTTP/1.1\r\nhost: t\r\nx-half: ")
        .await?;

    let (data, end) = client.read_until_end().await;

    assert_eq!(
        end, None,
        "the server must close the stalled connection with a FIN before the client gives up"
    );
    assert!(
        data.is_empty(),
        "an unfinished request is never answered: {}",
        String::from_utf8_lossy(&data)
    );
    assert!(
        proxy.mock.connections().is_empty(),
        "the engine never sees an incomplete request"
    );
    Ok(())
}

// `header_read_timeout(client_idle)` also closes an idle keep-alive connection between requests.
// Completing two requests on the same socket proves keep-alive is active; idling past `client_idle`
// ends it with a clean `FIN` and returns the active-connection gauge to zero.
#[tokio::test]
async fn server_closes_idle_keep_alive_connection_after_client_idle() -> TestResult {
    let proxy = Proxy::start_with("", "client_idle = \"200ms\"").await?;
    let mut client = RawClient::connect(proxy.addr).await?;

    for round in 0..2 {
        assert_eq!(
            get(&mut client, "/v1/models").await?,
            (200, b"ok".to_vec()),
            "round {round}: keep-alive reuses the same connection"
        );
    }
    assert_eq!(proxy.metrics.connections_accepted(), 1);
    assert_eq!(proxy.metrics.connections_active(), 1);
    assert_eq!(proxy.mock.connections().len(), 2);

    let (data, end) = client.read_until_end().await;

    assert!(
        data.is_empty(),
        "an idle connection receives no extra bytes"
    );
    assert_eq!(
        end, None,
        "the server must close an idle keep-alive connection cleanly with FIN"
    );
    eventually("the active-connection gauge drops to 0", || {
        proxy.metrics.connections_active() == 0
    })
    .await
}

// `max_buf_size(max_header_bytes)`. A head of about 20 KiB against an 8 KiB limit is refused (431
// or a close) and never reaches the engine. Without the setting hyper's default buffer of 400 KiB
// takes the head and the request is relayed with a 200.
#[tokio::test]
async fn server_rejects_a_head_larger_than_max_header_bytes() -> TestResult {
    let proxy = Proxy::start_with("max_header_bytes = 8192", "").await?;
    let mut client = RawClient::connect(proxy.addr).await?;
    let pad = "a".repeat(20 * 1024);
    let request = RawClient::request("GET", "/v1/models", &[("host", "t"), ("x-pad", &pad)], None);
    // The server may close before it has read everything it was sent.
    match client.send(&request).await {
        Ok(()) => {}
        Err(error)
            if matches!(
                error.kind(),
                std::io::ErrorKind::BrokenPipe | std::io::ErrorKind::ConnectionReset
            ) => {}
        Err(error) => return Err(error.into()),
    }

    let (data, end) = client.read_until_end().await;

    assert!(
        end.is_none_or(|kind| kind == std::io::ErrorKind::ConnectionReset),
        "the connection must be closed by a FIN or a reset, got {end:?}"
    );
    if !data.is_empty() {
        assert!(
            data.starts_with(b"HTTP/1.1 431"),
            "refusal: {}",
            String::from_utf8_lossy(&data)
        );
        assert!(
            !data.windows(7).any(|w| w == b"\"error\""),
            "no JSON error body for an oversized head"
        );
    }
    assert!(
        proxy.mock.connections().is_empty(),
        "an oversized head is never relayed"
    );
    Ok(())
}

// The gauge follows the connection tasks: up when a connection is accepted, down when it ends.
#[tokio::test]
async fn connections_active_gauge_tracks_open_connections() -> TestResult {
    let proxy = Proxy::start(8).await?;
    assert_eq!(proxy.metrics.connections_active(), 0);

    let mut a = RawClient::connect(proxy.addr).await?;
    assert_eq!(get(&mut a, "/v1/models").await?.0, 200);
    let mut b = RawClient::connect(proxy.addr).await?;
    assert_eq!(get(&mut b, "/v1/models").await?.0, 200);
    assert_eq!(proxy.metrics.connections_active(), 2);
    assert_eq!(proxy.metrics.connections_accepted(), 2);

    a.close().await?;
    eventually("the gauge drops to 1", || {
        proxy.metrics.connections_active() == 1
    })
    .await?;
    b.close().await?;
    eventually("the gauge drops to 0", || {
        proxy.metrics.connections_active() == 0
    })
    .await?;
    assert_eq!(
        proxy.metrics.connections_accepted(),
        2,
        "accepted is a counter: it never goes down"
    );
    Ok(())
}

// Stop accepting, close the idle connections, return.
#[tokio::test]
async fn server_stops_on_shutdown_signal_and_closes_idle_connections() -> TestResult {
    let mut proxy = Proxy::start(8).await?;
    let mut idle = RawClient::connect(proxy.addr).await?;
    assert_eq!(get(&mut idle, "/v1/models").await?.0, 200);

    proxy.signal_shutdown()?;

    timeout(IO_TIMEOUT, &mut proxy.task)
        .await
        .map_err(|_late| "serve did not return after the shutdown signal")??;

    let (data, error) = idle.read_until_end().await;
    assert!(data.is_empty(), "nothing is written to an idle connection");
    assert_eq!(error, None, "closed with a FIN, not reset");

    let reconnect = timeout(IO_TIMEOUT, TcpStream::connect(proxy.addr)).await?;
    assert!(reconnect.is_err(), "the listener is gone");
    Ok(())
}

// The data listener closes as the drain starts, not when it ends. A listener left open would let
// the kernel complete new handshakes into a backlog nobody accepts, and those clients would wait
// out the whole drain instead of being refused at once.
#[tokio::test]
async fn data_listener_refuses_new_clients_while_the_drain_waits() -> TestResult {
    let mock = Mock::start(|_| vec![Step::ReadHead, Step::Hold]);
    let config = config(mock.addr(), 8)?;
    let mut proxy = Proxy::with_config(mock, config).await?;
    let mut busy = RawClient::connect(proxy.addr).await?;
    busy.send(&RawClient::request(
        "GET",
        "/v1/models",
        &[("host", "t")],
        None,
    ))
    .await?;
    proxy.mock.wait_accepted(1, IO_TIMEOUT).await?;

    proxy.signal_shutdown()?;

    // Each attempt yields to the server, which needs one poll to see the signal. The first failure
    // can be a reset, of a handshake caught by the close; the attempt after it meets no listener.
    timeout(IO_TIMEOUT, async {
        while let Ok(early) = TcpStream::connect(proxy.addr).await {
            drop(early);
            tokio::task::yield_now().await;
        }
    })
    .await
    .map_err(|_late| "the data listener still completes handshakes during the drain")?;
    let refused = timeout(IO_TIMEOUT, TcpStream::connect(proxy.addr))
        .await?
        .err()
        .ok_or("a client connected after the listener closed")?;
    assert_eq!(refused.kind(), std::io::ErrorKind::ConnectionRefused);
    assert!(
        !proxy.task.is_finished(),
        "the request in flight holds the drain open"
    );

    // The client leaving ends its request, which is all the drain waits for.
    busy.close_abrupt()?;
    timeout(IO_TIMEOUT, &mut proxy.task)
        .await
        .map_err(|_late| "serve did not return once the busy connection closed")??;
    Ok(())
}

// A bind failure is a process-level error that carries the address it could not bind.
#[tokio::test]
async fn bind_failure_names_the_address() -> TestResult {
    let occupied = StdListener::bind("127.0.0.1:0")?;
    let taken = occupied.local_addr()?;
    let mock = engine();
    let config = Config::parse(toml(mock.addr(), &taken.to_string(), 8), &|_| None)?;

    match Server::bind(config).await {
        Ok(_) => Err("bound an address that is already in use".into()),
        Err(RunError::Bind { addr, source }) => {
            assert_eq!(addr, taken);
            assert_eq!(source.kind(), std::io::ErrorKind::AddrInUse);
            assert!(
                RunError::Bind { addr, source }
                    .to_string()
                    .contains(&taken.to_string()),
                "the message names the address"
            );
            Ok(())
        }
        Err(RunError::Config(error)) => Err(format!("unexpected config error: {error}").into()),
        Err(RunError::Signal(error)) => Err(format!("unexpected signal error: {error}").into()),
    }
}

// The connection code is generic over the transport. Any duplex stream will do.
#[tokio::test]
async fn serve_connection_serves_over_a_duplex_transport() -> TestResult {
    let mock = engine();
    let server = Server::bind(config(mock.addr(), 8)?).await?;
    let (mut client, transport) = tokio::io::duplex(64 * 1024);
    let connection = tokio::spawn(serve_connection(transport, &server));

    client
        .write_all(&RawClient::request(
            "GET",
            "/v1/models",
            &[("host", "t")],
            None,
        ))
        .await?;
    let mut received = Vec::new();
    timeout(IO_TIMEOUT, async {
        let mut chunk = [0_u8; 1024];
        while !received.ends_with(b"\r\n\r\nok") {
            let n = client.read(&mut chunk).await?;
            if n == 0 {
                return Err(std::io::Error::from(std::io::ErrorKind::UnexpectedEof));
            }
            received.extend_from_slice(&chunk[..n]);
        }
        Ok(())
    })
    .await??;
    assert!(
        received.starts_with(b"HTTP/1.1 200"),
        "response: {}",
        String::from_utf8_lossy(&received)
    );

    // The client going away ends the connection task.
    drop(client);
    timeout(IO_TIMEOUT, connection).await??;
    Ok(())
}

/// Polls `future` once: the test decides what the connection has in front of it at each poll.
fn poll_once<F: Future>(future: Pin<&mut F>) -> Poll<F::Output> {
    future.poll(&mut Context::from_waker(Waker::noop()))
}

// hyper can take a pipelined request from its buffer, hand it to the service and then drop the
// connection without ever polling the future: the reply before it is still unsent. That request was
// received, so it counts, once, as abandoned.
#[tokio::test]
async fn a_pipelined_request_never_handled_is_still_counted_once() -> TestResult {
    /// Room for less than one reply, so the first one is never sent whole.
    const PIPE: usize = 128;

    let mock = engine();
    let server = Server::bind(config(mock.addr(), 8)?).await?;
    let metrics = server.metrics();
    let (mut client, transport) = tokio::io::duplex(PIPE);
    let mut connection = Box::pin(serve_connection(transport, &server));

    // Refused on its head alone, with the body still to come.
    client
        .write_all(b"POST /nowhere HTTP/1.1\r\nhost: t\r\ntransfer-encoding: chunked\r\n\r\n")
        .await?;
    assert!(
        poll_once(connection.as_mut()).is_pending(),
        "the reply does not fit the pipe"
    );
    // The end of that body and a second request, which hyper reads while the reply waits.
    client
        .write_all(b"0\r\n\r\nGET /nowhere HTTP/1.1\r\nhost: t\r\n\r\n")
        .await?;
    assert!(poll_once(connection.as_mut()).is_pending());
    assert_eq!(
        metrics.unrouted_requests(Outcome::ClientAborted),
        0,
        "the second request is still the connection's"
    );

    drop(connection);

    assert_eq!(metrics.unrouted_requests(Outcome::Rejected), 1, "the first");
    assert_eq!(
        metrics.unrouted_requests(Outcome::ClientAborted),
        1,
        "the second, never handled"
    );
    let mut sent = Vec::new();
    timeout(IO_TIMEOUT, client.read_to_end(&mut sent)).await??;
    assert!(sent.starts_with(b"HTTP/1.1 404"), "one reply, begun");
    assert_eq!(sent.len(), PIPE, "and cut where the pipe was full");
    Ok(())
}

fn assert_send<T: Send>(_: &T) {}

// Every future the crate hands out can be spawned on a multi-thread runtime. The futures are built
// and checked, not run.
#[tokio::test]
async fn public_futures_are_send() -> TestResult {
    let mock = engine();
    let cfg = config(mock.addr(), 8)?;
    let upstream = cfg
        .pools
        .values()
        .next()
        .and_then(|pool| pool.upstreams.first())
        .ok_or("the test config has an upstream")?
        .clone();

    let bind = Server::bind(cfg);
    assert_send(&bind);
    let server = bind.await?;
    assert_send(&server);

    let (_client, transport) = tokio::io::duplex(1024);
    let connection = serve_connection(transport, &server);
    assert_send(&connection);

    let serving = server.serve(std::future::pending());
    assert_send(&serving);

    let running = pinchline::run(
        "does-not-matter.toml",
        std::future::pending(),
        Metrics::new(),
    );
    assert_send(&running);

    let lookups = pinchline::state::LookupLimit::default();
    let connecting = pinchline::upstream::connect(&upstream, Duration::from_secs(2), &lookups);
    assert_send(&connecting);

    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    let connecting_until = pinchline::upstream::connect_until(&upstream, deadline, &lookups);
    assert_send(&connecting_until);
    Ok(())
}
