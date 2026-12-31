//! Listeners, accept loop and per-connection serving.
//!
//! [`Server::bind`] opens the data listener and, if configured, the admin one. [`Server::serve`]
//! runs both accept loops and the health-check task in one future and, once its shutdown future
//! resolves, drains: it stops accepting data connections, stops the checks, waits for the open
//! connections up to `timeouts.drain`, then stops what is left. The admin listener answers until
//! `serve` returns. [`Server::reloader`] hands out the handle that applies a reload to it.
//! Each accepted connection is one spawned task, the only `tokio::spawn` on the data path, and
//! takes its settings from the snapshot current at its accept, read once.
//! Every connection, data and admin, is served through [`StallTimeoutIo`], which evicts a client
//! that stops reading; on the data listener its [`StallMark`] makes the request record
//! `slow_reader`. A data connection that ends with a request body unread also lingers in its
//! shutdown, inside the connection task, so that a client still sending can read the answer; it
//! counts toward `max_connections` until that is over.

use std::convert::Infallible;
use std::io::{self, ErrorKind};
use std::net::SocketAddr;
use std::pin::{Pin, pin};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use http::header::CONTENT_TYPE;
use http::{HeaderValue, Method, Request, Response, StatusCode};
use http_body::Body as _;
use http_body_util::Full;
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use hyper_util::server::graceful::GracefulShutdown;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore};
use tokio::time::timeout_at;
use tracing::{Level, event};

use crate::RunError;
use crate::config::Config;
use crate::health;
use crate::io::{StallMark, StallTimeoutIo, UnreadMark, tune_downstream};
use crate::metrics::{self, AcceptKind, InFlightGuard, Metrics, RequestTimer};
use crate::proxy;
use crate::state::{BodyBudget, Phase, Pools, Reloader, Shared, Snapshot};

/// Connections the admin listener serves at once, separate from the data-plane cap.
///
/// A scraper and a health probe need a handful; 64 leaves room for a few of each plus operators
/// without letting the unauthenticated listener hold many descriptors. It is fixed, not
/// configurable, so the admin side cannot starve the data plane of file descriptors.
pub const ADMIN_CAP: u32 = 64;

/// How long the responses cut by the forced stop of the drain get to reach their clients.
///
/// A shutdown frame or a `503` is a few hundred bytes, which a client that reads at all takes in
/// far less; the wait ends as soon as the last data connection closes, so it costs nothing when
/// they all do.
const STOP_GRACE: Duration = Duration::from_secs(1);

/// A slot of a listener's connection cap, held for as long as the connection lives.
type ConnPermit = OwnedSemaphorePermit;

/// A bound listener and the cap on the connections it serves.
#[derive(Debug)]
struct Listener {
    socket: TcpListener,
    addr: SocketAddr,
    permits: Arc<Semaphore>,
}

impl Listener {
    async fn bind(addr: SocketAddr, max_connections: u32) -> Result<Self, RunError> {
        let socket = TcpListener::bind(addr)
            .await
            .map_err(|source| RunError::Bind { addr, source })?;
        let bound = socket
            .local_addr()
            .map_err(|source| RunError::Bind { addr, source })?;
        // `Semaphore::new` panics above `MAX_PERMITS`, which a 32-bit `usize` can be below
        // `u32::MAX`.
        let permits = usize::try_from(max_connections)
            .unwrap_or(usize::MAX)
            .min(Semaphore::MAX_PERMITS);
        Ok(Self {
            socket,
            addr: bound,
            permits: Arc::new(Semaphore::new(permits)),
        })
    }
}

/// A bound proxy with its listeners, ready to [`Server::serve`].
#[derive(Debug)]
pub struct Server {
    data: Listener,
    admin: Option<Listener>,
    /// Holds the shared state and the registry its first snapshot filled.
    reloader: Reloader,
    graceful: GracefulShutdown,
}

impl Server {
    /// Binds the data-plane listener and the admin listener if configured.
    ///
    /// Serves nothing and installs no signal handler. The series that belong to no pool go to
    /// metrics of its own, which [`Server::metrics`] returns.
    ///
    /// # Errors
    ///
    /// Returns [`RunError::Bind`] if an address cannot be bound.
    ///
    /// # Panics
    ///
    /// Panics if `config` was not validated: no pool or upstream, or a `max_header_bytes` below
    /// the 8 KiB minimum that hyper accepts. Loading excludes all of them.
    pub async fn bind(config: Config) -> Result<Server, RunError> {
        Self::bind_with(config, Metrics::new()).await
    }

    /// [`Server::bind`], counting in `metrics`.
    pub(crate) async fn bind_with(config: Config, metrics: Metrics) -> Result<Server, RunError> {
        let data = Listener::bind(config.listen_addr, config.limits.max_connections).await?;
        let admin = match config.admin_addr {
            Some(addr) => Some(Listener::bind(addr, ADMIN_CAP).await?),
            None => None,
        };
        Ok(Server {
            data,
            admin,
            reloader: Reloader::new(&config, metrics),
            graceful: GracefulShutdown::new(),
        })
    }

    fn shared(&self) -> &Arc<Shared> {
        self.reloader.shared()
    }

    /// Effective address of the data-plane listener, with the port resolved.
    #[must_use]
    pub fn local_addr(&self) -> SocketAddr {
        self.data.addr
    }

    /// Effective address of the admin listener, if one is configured.
    #[must_use]
    pub fn admin_addr(&self) -> Option<SocketAddr> {
        self.admin.as_ref().map(|admin| admin.addr)
    }

    /// Handle to the series of this server that belong to no pool.
    ///
    /// [`Server::pools`] has what routed requests recorded.
    #[must_use]
    pub fn metrics(&self) -> Metrics {
        self.shared().metrics.clone()
    }

    /// Handle to the global request-body budget, readable while the server runs.
    #[must_use]
    pub fn body_budget(&self) -> BodyBudget {
        self.shared().body_budget.clone()
    }

    /// Read-only view of the pools and of what their requests recorded, readable while it runs.
    #[must_use]
    pub fn pools(&self) -> Pools {
        Pools::new(Arc::clone(self.shared()))
    }

    /// The handle that applies a configuration to this server while it serves.
    ///
    /// Clones share its registry and its reload lock.
    #[must_use]
    pub fn reloader(&self) -> Reloader {
        self.reloader.clone()
    }

    /// Accepts connections and runs the health checks until `shutdown` resolves, then drains.
    ///
    /// The drain turns `/readyz` to `503`, stops accepting data connections, stops the checks
    /// (their `Slot`s and sockets released) and only then lets the open connections finish: idle
    /// ones close at once, busy ones after their current response, and one whose last request body
    /// was left unread may wait up to 5 s for its client to close. At `timeouts.drain`, read from
    /// the configuration serving when the drain starts, the requests still running are stopped
    /// and given at most one more second to deliver what that sends; with no connection left,
    /// there is nothing to stop. The admin listener and its connections answer throughout and
    /// close as this returns.
    pub async fn serve(self, shutdown: impl Future<Output = ()> + Send + 'static) {
        let Server {
            data,
            admin,
            reloader,
            graceful,
        } = self;
        let shared = Arc::clone(reloader.shared());
        // Declared first, so it outlives the checks that borrow it. `notify_one` leaves a permit
        // that the checks see even if they were never polled.
        let stop_checks = Notify::new();
        // Pinned out here, so it survives the select below and is awaited after it.
        let mut checks = pin!(health::run(&shared, stop_checks.notified()));
        let mut checks_ended = false;
        let tune = tuner(&shared);
        // Admin connections stay out of the data connections' shutdown, so they answer through
        // the drain; this one of their own starts when it is dropped, as `serve` returns.
        let admin_graceful = GracefulShutdown::new();
        // Pinned out here, like `checks`: it accepts through the serving phase and the drain.
        let mut serve_admin = pin!(async {
            match &admin {
                Some(admin) => {
                    accept_loop(admin, Role::Admin, tune, |stream, snapshot| {
                        admin_connection(
                            stream,
                            snapshot.timeouts.client_write_stall,
                            &snapshot.http,
                            &admin_graceful,
                            Arc::clone(&shared),
                        )
                    })
                    .await
                }
                None => std::future::pending().await,
            }
        });
        {
            let serve_data = accept_loop(
                &data,
                Role::Data(&shared.metrics),
                tune,
                |stream, snapshot| {
                    data_connection(
                        stream,
                        snapshot.timeouts.client_write_stall,
                        Arc::clone(&shared),
                        &snapshot.http,
                        &graceful,
                    )
                },
            );
            // The loops are polled here, not spawned, so dropping them stops them. They never
            // return, and `health::run` returns only once told to stop, after this select, so
            // only `shutdown` ends it; the flag keeps a completed `health::run` from being polled
            // again.
            tokio::select! {
                () = shutdown => {}
                never = serve_data => match never {},
                never = serve_admin.as_mut() => match never {},
                () = checks.as_mut() => checks_ended = true,
            }
        }

        // The phase first, then the listener: a client refused a connection already finds
        // `/readyz` at `503`.
        shared.begin_draining();
        let window = shared.snapshot.load().timeouts.drain;
        let deadline = tokio::time::Instant::now() + window;
        log_drain_started(window);
        // Dropped before the wait: no new data connection while the open ones finish.
        drop(data);
        let running_checks = (!checks_ended).then_some(checks);
        let stopping = tokio::select! {
            stopping = drain(&shared, &stop_checks, running_checks, graceful, deadline) => stopping,
            never = serve_admin.as_mut() => match never {},
        };
        log_drain_completed(stopping);
    }
}

/// Stops the checks, then waits for the open connections, forcing a stop at `deadline`.
///
/// `checks` is `None` if the checks already returned: they must not be polled again. The caller
/// has already dropped the data listener, so no connection joins `graceful` meanwhile.
async fn drain(
    shared: &Shared,
    stop_checks: &Notify,
    checks: Option<Pin<&mut impl Future<Output = ()>>>,
    graceful: GracefulShutdown,
    deadline: tokio::time::Instant,
) -> Stopping {
    // No check may hold a `Slot` or a socket once the connections are waited for.
    stop_checks.notify_one();
    if let Some(checks) = checks {
        checks.await;
    }
    // Pinned once and polled across both waits: dropping it and calling `shutdown` again is
    // impossible, since it consumes `graceful`, and the signal must be sent once.
    let mut closed = pin!(graceful.shutdown());
    if timeout_at(deadline, closed.as_mut()).await.is_ok() {
        return Stopping::NotNeeded;
    }
    shared.announce_stopping();
    log_drain_stopping();
    match tokio::time::timeout(STOP_GRACE, closed).await {
        Ok(()) => Stopping::Delivered,
        Err(_elapsed) => Stopping::GraceElapsed,
    }
}

/// How the end of a drain went.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stopping {
    /// Every data connection closed within `timeouts.drain`; nothing was stopped.
    NotNeeded,
    /// The forced stop ran and every data connection closed within the grace.
    Delivered,
    /// The forced stop ran and some data connections were still open when the grace ended.
    GraceElapsed,
}

impl Stopping {
    fn label(self) -> &'static str {
        match self {
            Self::NotNeeded => "drained",
            Self::Delivered => "stopped",
            Self::GraceElapsed => "grace_elapsed",
        }
    }
}

/// Logs the start of the drain with the window it allows.
fn log_drain_started(window: Duration) {
    event!(
        name: "server.drain.started",
        Level::INFO,
        event.name = "server.drain.started",
        server.drain.timeout_ms = u64::try_from(window.as_millis()).unwrap_or(u64::MAX),
        "draining: no new connections, open ones get {{server.drain.timeout_ms}} ms"
    );
}

/// Logs the forced stop of the requests still running at the end of the drain window.
fn log_drain_stopping() {
    event!(
        name: "server.drain.stopping",
        Level::WARN,
        event.name = "server.drain.stopping",
        "drain window over: stopping the requests still running"
    );
}

/// Logs the end of the drain and how it ended.
fn log_drain_completed(stopping: Stopping) {
    event!(
        name: "server.drain.completed",
        Level::INFO,
        event.name = "server.drain.completed",
        server.drain.result = stopping.label(),
        "drain completed ({{server.drain.result}})"
    );
}

/// Serves one already-accepted data connection; it does not own any listener.
///
/// `io` is wrapped in [`StallTimeoutIo`] with the `client_write_stall` of the current snapshot,
/// so a client that stops reading is evicted as on an accepted socket; the snapshot is read once
/// here, for the stall and the hyper settings alike. No socket option is set:
/// that is the accept loop's job. The connection is registered for the graceful shutdown of
/// `server`, and the returned future does not borrow it.
pub fn serve_connection<I>(
    io: I,
    server: &Server,
) -> impl Future<Output = ()> + Send + 'static + use<I>
where
    I: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    // A `Guard`, not a clone: nothing awaits before the connection future is built.
    let snapshot = server.shared().snapshot.load();
    data_connection(
        io,
        snapshot.timeouts.client_write_stall,
        Arc::clone(server.shared()),
        &snapshot.http,
        &server.graceful,
    )
}

/// The socket tuning of an accepted connection; returns the snapshot it read.
///
/// Reads the snapshot once per accept, so a snapshot that is replaced reaches the next
/// connection. The snapshot returned is the one the connection must be built from: a second read
/// could see another snapshot and give the connection a `TCP_USER_TIMEOUT` that differs from its
/// stall clock, or hyper settings of another configuration.
fn tuner(shared: &Shared) -> impl Fn(&TcpStream) -> io::Result<Arc<Snapshot>> + Copy {
    |stream| {
        // An owned `Arc`: the accept loop holds it only until the connection future is built,
        // and an idle connection then keeps no snapshot alive.
        let snapshot = shared.snapshot.load_full();
        tune_downstream(stream, snapshot.timeouts.client_write_stall)?;
        Ok(snapshot)
    }
}

/// The future of one data connection, registered with `graceful` before it is first polled.
///
/// The [`StallMark`] and the [`UnreadMark`] are one per connection, shared by its wrapper and by
/// every request on it. The second makes a connection that answered without reading the body whole
/// linger when it closes.
fn data_connection<I>(
    io: I,
    stall: Duration,
    shared: Arc<Shared>,
    http: &http1::Builder,
    graceful: &GracefulShutdown,
) -> impl Future<Output = ()> + Send + 'static + use<I>
where
    I: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let mark = StallMark::new();
    let unread = UnreadMark::new();
    let io = StallTimeoutIo::new(io, stall, mark.clone()).lingering(unread.clone());
    let io = TokioIo::new(io);
    let service = service_fn(move |request: Request<Incoming>| {
        let shared = Arc::clone(&shared);
        // Set for every request, so nothing is left of the one before; the handler clears it once
        // it has read the body whole.
        unread.set(!request.body().is_end_stream());
        let unread = unread.clone();
        // Started here, not in the future: hyper can call the service for a pipelined request and
        // drop the future without ever polling it, and that request was still received.
        let mut timer = RequestTimer::start(&shared.metrics, &mark);
        timer.set_method(request.method());
        async move { Ok::<_, Infallible>(proxy::handle(request, &shared, timer, &unread).await) }
    });
    let connection = graceful.watch(http.serve_connection(io, service));
    async move {
        // A connection error is the peer's doing (reset, malformed head, cut body) and the
        // request path has already counted and answered it; logging each one would let a
        // client fill the log.
        let _ = connection.await;
    }
}

/// The future of one admin connection, with the routes of [`admin_route`] and no data plane.
///
/// Wrapped like a data connection so a scraper that stops reading cannot hold its [`ADMIN_CAP`]
/// slot indefinitely; nothing reads its [`StallMark`], as the admin listener records no request
/// outcome. It never lingers on close: no admin route takes a body, so only a client that sends one
/// anyway can lose its answer to the reset that follows.
/// `graceful` is the admin side's own shutdown, separate from data connections, and `shared` is
/// the server's state, which `/readyz` and `/metrics` report.
fn admin_connection<I>(
    io: I,
    stall: Duration,
    http: &http1::Builder,
    graceful: &GracefulShutdown,
    shared: Arc<Shared>,
) -> impl Future<Output = ()> + Send + 'static + use<I>
where
    I: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let io = TokioIo::new(StallTimeoutIo::new(io, stall, StallMark::new()));
    let service = service_fn(move |request: Request<Incoming>| {
        let shared = Arc::clone(&shared);
        async move { Ok::<_, Infallible>(admin_route(&request, &shared).await) }
    });
    let connection = graceful.watch(http.serve_connection(io, service));
    async move {
        // Same reasoning as `data_connection`.
        let _ = connection.await;
    }
}

/// Answers the admin requests: liveness, readiness, metrics, and `404` for the rest.
///
/// `GET /healthz` answers `200 ok` for as long as the process lives. `GET /readyz` answers
/// `200 ok` while the server is serving and `503` with no body once it drains. `GET /metrics`
/// answers the Prometheus text exposition. Everything else is `404` with no body.
async fn admin_route(request: &Request<Incoming>, shared: &Shared) -> Response<Full<Bytes>> {
    let status = match (request.method(), request.uri().path()) {
        (&Method::GET, "/metrics") => return exposition(shared).await,
        (&Method::GET, "/healthz") => StatusCode::OK,
        (&Method::GET, "/readyz") if shared.phase.get() == Phase::Serving => StatusCode::OK,
        (&Method::GET, "/readyz") => StatusCode::SERVICE_UNAVAILABLE,
        _ => StatusCode::NOT_FOUND,
    };
    if status == StatusCode::OK {
        return Response::new(Full::new(Bytes::from_static(b"ok")));
    }
    let mut response = Response::new(Full::new(Bytes::new()));
    *response.status_mut() = status;
    response
}

/// The `200` of `GET /metrics`, rendered at the current wall clock.
///
/// Yields while it renders; a client that leaves meanwhile drops the future and the unsent text.
async fn exposition(shared: &Shared) -> Response<Full<Bytes>> {
    // A wall clock before 1970 is a host misconfiguration, not a reason to fail a scrape.
    let unix_now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    let text = metrics::render(shared, unix_now).await;
    let mut response = Response::new(Full::new(Bytes::from(text)));
    response.headers_mut().insert(
        CONTENT_TYPE,
        HeaderValue::from_static("text/plain; version=0.0.4; charset=utf-8"),
    );
    response
}

/// Which listener an accept loop serves, and so whether it feeds the connection metrics.
#[derive(Clone, Copy)]
enum Role<'a> {
    /// Counted in the connection metrics, which track the data listener alone.
    Data(&'a Metrics),
    /// Not counted in metrics; logged with its listener role only.
    Admin,
}

impl Role<'_> {
    fn name(self) -> &'static str {
        match self {
            Self::Data(_) => "data",
            Self::Admin => "admin",
        }
    }
}

/// Accepts on `listener` forever, one spawned task per connection built by `serve`.
///
/// The permit is taken before `accept()`, so at the cap the kernel backlog, not an error
/// reply, holds the next client. `serve` runs before the spawn so that the connection is already
/// registered for shutdown when a signal arrives. Both `acquire_owned` and `accept` are
/// cancel-safe, so dropping this future between iterations loses nothing.
///
/// `tune` sets the socket options of an accepted connection and returns what `serve` must build
/// that connection from: in the server, the configuration snapshot that [`tuner`] read. It is a
/// parameter so that a test can make it fail, which no real socket does on demand.
async fn accept_loop<T, F>(
    listener: &Listener,
    role: Role<'_>,
    tune: impl Fn(&TcpStream) -> io::Result<T>,
    serve: impl Fn(TcpStream, T) -> F,
) -> Infallible
where
    F: Future<Output = ()> + Send + 'static,
{
    let mut state = AcceptState::new();
    loop {
        let permit: ConnPermit = Arc::clone(&listener.permits)
            .acquire_owned()
            .await
            .expect("the connection semaphore is never closed");
        match listener.socket.accept().await {
            Ok((stream, _peer)) => {
                state.on_success();
                // A socket that cannot be tuned is typically reset in the backlog; dropping it
                // frees the permit, and it was never accepted as far as the metrics go.
                let tuned = match tune(&stream) {
                    Ok(tuned) => tuned,
                    Err(error) => {
                        let decision = state.on_tune_error(Instant::now());
                        if let Role::Data(metrics) = role {
                            metrics.error_counter(decision.kind).inc();
                        }
                        if decision.log {
                            log_untuned(role, &error);
                        }
                        continue;
                    }
                };
                // Dropped with the task, so the gauge follows the connection's whole life.
                let active = match role {
                    Role::Data(metrics) => {
                        metrics.accepted_counter().inc();
                        Some(InFlightGuard::new(metrics.active_gauge()))
                    }
                    Role::Admin => None,
                };
                let connection = serve(stream, tuned);
                tokio::spawn(async move {
                    let _permit = permit;
                    let _active = active;
                    connection.await;
                });
            }
            Err(error) => {
                // Released before the backoff: a pause must not also shrink the cap.
                drop(permit);
                let decision = state.on_error(&error, Instant::now());
                if let Role::Data(metrics) = role {
                    metrics.error_counter(decision.kind).inc();
                }
                if decision.log {
                    log_accept(role, &error);
                }
                if let Some(delay) = decision.delay {
                    tokio::time::sleep(delay).await;
                }
            }
        }
    }
}

/// Logs a failed `accept` with the listener it happened on.
fn log_accept(role: Role<'_>, error: &io::Error) {
    event!(
        name: "server.accept.failed",
        Level::WARN,
        event.name = "server.accept.failed",
        listener.role = role.name(),
        error.type = ?error.kind(),
        error.message = %error,
        "accept failed on the {{listener.role}} listener: {{error.message}}"
    );
}

/// Logs a connection closed because its socket options could not be set.
fn log_untuned(role: Role<'_>, error: &io::Error) {
    event!(
        name: "server.socket.untuned",
        Level::WARN,
        event.name = "server.socket.untuned",
        listener.role = role.name(),
        error.type = ?error.kind(),
        error.message = %error,
        "socket options not set, connection closed on the {{listener.role}} listener: {{error.message}}"
    );
}

/// Descriptors kept beyond two per data connection.
///
/// The admin listener's cap, plus 192 for the listeners, the runtime, concurrent lookups and
/// health checks. Derived from [`ADMIN_CAP`] so that the target follows the cap.
const NOFILE_MARGIN: u64 = ADMIN_CAP as u64 + 192;

/// Open-file limit to request: twice the connection cap plus a fixed margin.
///
/// The margin covers the admin listener and everything that is not a proxied connection.
#[must_use]
pub fn nofile_target(max_connections: u32) -> u64 {
    // One descriptor for the client and one for the upstream of each connection.
    2 * u64::from(max_connections) + NOFILE_MARGIN
}

/// Result of [`raise_nofile`]: the soft limit the kernel now enforces.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Nofile {
    /// Soft `RLIMIT_NOFILE` in force after the attempt.
    pub granted: u64,
    /// Whether `granted` is below the requested target.
    pub short: bool,
}

/// Raises the soft open-file limit towards `target`, reporting any shortfall without failing.
///
/// # Errors
///
/// Returns the OS error if the limit cannot be read or changed at all.
pub fn raise_nofile(target: u64) -> io::Result<Nofile> {
    // Not a copy of the hard limit into the soft one: on macOS the hard limit can be
    // `RLIM_INFINITY` while the kernel enforces a smaller ceiling, which this call accounts for.
    let granted = rlimit::increase_nofile_limit(target)?;
    Ok(Nofile {
        granted,
        short: granted < target,
    })
}

/// Pause after the first resource error; it doubles on each further one.
///
/// Long enough that an `EMFILE` loop does not burn a core, short enough that a connection
/// closing frees a descriptor and accepting resumes within a few ticks.
const BACKOFF_START: Duration = Duration::from_millis(50);

/// Longest pause between accepts while errors continue.
///
/// A descriptor shortage can last, but the first free descriptor should be used within a second;
/// a longer pause would leave clients in the backlog needlessly.
const BACKOFF_CAP: Duration = Duration::from_secs(1);

/// Doublings of `BACKOFF_START` after which the pause is `BACKOFF_CAP`.
///
/// 50 ms * 2^5 = 1.6 s, so the cap is reached; the value also bounds the shift.
const STEP_CAP: usize = 5;

/// Minimum time between two accept-error log lines.
///
/// One line per second shows a lasting shortage without letting a flood of errors fill the log.
const LOG_WINDOW: Duration = Duration::from_secs(1);

/// Backoff and log-throttle state of the accept loop; one per listener.
#[derive(Debug)]
pub struct AcceptState {
    step: usize,
    last_logged: Option<Instant>,
}

/// What the accept loop does after one accept error.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AcceptDecision {
    /// Classification of the error, for the `accept_errors` counter.
    pub kind: AcceptKind,
    /// How long to pause before the next accept, if at all.
    pub delay: Option<Duration>,
    /// Whether this error should produce a log line.
    pub log: bool,
}

impl AcceptState {
    /// Creates a fresh state with no backoff.
    #[must_use]
    pub fn new() -> Self {
        Self {
            step: 0,
            last_logged: None,
        }
    }

    /// Classifies an accept error and returns the pause and log decision.
    #[must_use]
    pub fn on_error(&mut self, err: &io::Error, now: Instant) -> AcceptDecision {
        // Classified by exclusion: an error not known to concern only the connection being
        // accepted backs off, so an unrecognised failure can never make the loop spin.
        if matches!(
            err.kind(),
            ErrorKind::ConnectionAborted
                | ErrorKind::ConnectionReset
                | ErrorKind::ConnectionRefused
                | ErrorKind::Interrupted
                | ErrorKind::NetworkDown
                | ErrorKind::NetworkUnreachable
                | ErrorKind::HostUnreachable
        ) {
            return AcceptDecision {
                kind: AcceptKind::Other,
                delay: None,
                log: false,
            };
        }
        let delay = (BACKOFF_START * (1_u32 << self.step)).min(BACKOFF_CAP);
        self.step = (self.step + 1).min(STEP_CAP);
        AcceptDecision {
            kind: AcceptKind::Resource,
            delay: Some(delay),
            log: self.take_log(now),
        }
    }

    /// Resets the backoff after a successful accept.
    pub fn on_success(&mut self) {
        self.step = 0;
    }

    /// Decides what to do about a connection whose socket options could not be set.
    ///
    /// Never pauses and leaves the backoff alone: the connection is lost, not the descriptors. The
    /// log shares the window of [`AcceptState::on_error`], so one limiter bounds both.
    #[must_use]
    pub fn on_tune_error(&mut self, now: Instant) -> AcceptDecision {
        AcceptDecision {
            kind: AcceptKind::Other,
            delay: None,
            log: self.take_log(now),
        }
    }

    /// Whether a log line is due at `now`; if so, opens a new window.
    fn take_log(&mut self, now: Instant) -> bool {
        let due = self
            .last_logged
            .is_none_or(|last| now.saturating_duration_since(last) >= LOG_WINDOW);
        if due {
            self.last_logged = Some(now);
        }
        due
    }
}

impl Default for AcceptState {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests;
