//! Active health checking: one control-plane task for the whole process.
//!
//! Every `health_check.interval`, from the start of one tick to the start of the next, the task
//! asks each pool what to do for each upstream ([`Pool::check`]), which promotes, skips or hands
//! out a [`Ticket`]. The checks of one tick run concurrently in a [`JoinSet`], each on a fresh
//! connection, bounded by `health_check.timeout`; since `timeout <= interval`, they have all ended
//! before the next tick, so an upstream is never checked twice at once.
//!
//! Nothing here is on the data path and nothing here holds per-upstream state: what must outlive
//! a tick (the inconclusive status, the clocks of progress) lives on the upstream. The task stops
//! when its shutdown future resolves, between ticks or while checks run, and it returns only
//! after every running check has been dropped, its `Slot` and its socket with it.

use std::future::poll_fn;
use std::pin::{Pin, pin};
use std::sync::Arc;
use std::task::Poll;

use bytes::Bytes;
use http::header::{AUTHORIZATION, CONTENT_TYPE};
use http::{HeaderValue, Method, Request, StatusCode, Uri};
use http_body::Body as _;
use tokio::task::JoinSet;
use tokio::time::{Instant, sleep_until, timeout_at};
use tracing::{Level, event};

use crate::config::Canary;
use crate::pool::{CheckOutcome, CheckSpec, InconclusiveTransition, Pool, Ticket, Upstream};
use crate::state::{LookupLimit, Shared, Snapshot};
use crate::upstream::{self, ConnectError, Exchange, RequestBody};

/// Maximum `2xx` body bytes read by a check; once exceeded, reading stops and the check passes.
const BODY_CAP: u64 = 64 * 1024;

/// Runs active health checks on every pool until `shutdown` resolves.
///
/// On shutdown every running check is cancelled and awaited before this returns, releasing its
/// `Slot` and socket.
///
/// The first tick runs one full interval after the call. Each tick loads the current snapshot, so
/// a reloaded interval, timeout or pool check mode applies from the next tick. A check task that
/// panics is not re-raised here: `run` is polled inside `Server::serve`, so unwinding it would
/// cut active streams instead of letting the process panic hook trigger a graceful drain.
pub(crate) async fn run(shared: &Shared, shutdown: impl Future<Output = ()>) {
    let mut shutdown = pin!(shutdown);
    let mut checks = JoinSet::new();
    let mut next = after(Instant::now(), shared.snapshot.load_full().health_interval);
    loop {
        // Biased, stop first: once it has resolved it is never polled again.
        tokio::select! {
            biased;
            () = shutdown.as_mut() => break,
            () = sleep_until(next) => {}
        }
        // From the wake-up, not `next + interval`: after a pause, adding to the old instant
        // would fire a burst of ticks at once.
        let tick_start = Instant::now();
        let snapshot = shared.snapshot.load_full();
        next = after(tick_start, snapshot.health_interval);
        tick(&snapshot, &shared.lookup_limit, tick_start, &mut checks);
        // Before the wait for the checks: each `Ticket` owns what its check needs, and the loop
        // must not keep a replaced snapshot alive for a whole round.
        drop(snapshot);
        loop {
            tokio::select! {
                biased;
                () = shutdown.as_mut() => {
                    checks.shutdown().await;
                    return;
                }
                joined = checks.join_next() => {
                    // Do not re-raise a check task's panic: the process panic hook triggers a
                    // drain, whereas unwinding `run` would bypass it. A check is cancelled only
                    // by the shutdown above.
                    if joined.is_none() {
                        break;
                    }
                }
            }
        }
    }
    checks.shutdown().await;
}

/// Computes the instant `interval` after `start`.
///
/// # Panics
///
/// Never for a validated configuration, whose durations (interval, timeout, connect) are at most
/// 24 h.
fn after(start: Instant, interval: std::time::Duration) -> Instant {
    start
        .checked_add(interval)
        .expect("a validated duration is at most 24 h and fits the clock")
}

/// Starts in `checks` the check of every upstream of `snapshot` that needs one at `start`.
fn tick(snapshot: &Snapshot, lookups: &LookupLimit, start: Instant, checks: &mut JoinSet<()>) {
    let deadline = after(start, snapshot.health_timeout);
    // Capped at `connect`, but never a timer of its own: a check that runs out of time behind
    // the lookup permits ends inconclusive, not in a timeout.
    let connect_by = after(start, snapshot.timeouts.connect).min(deadline);
    for pool in &snapshot.pools {
        tick_pool(pool, snapshot, lookups, start, deadline, connect_by, checks);
    }
}

fn tick_pool(
    pool: &Pool,
    snapshot: &Snapshot,
    lookups: &LookupLimit,
    start: Instant,
    deadline: Instant,
    connect_by: Instant,
    checks: &mut JoinSet<()>,
) {
    for upstream in pool.upstreams() {
        if let Some(ticket) = pool.check(upstream, start, snapshot.health_interval) {
            let lookups = lookups.clone();
            checks.spawn(async move {
                check(ticket, deadline, connect_by, &lookups).await;
            });
        }
    }
}

/// Runs one check and records its result, then logs a change of its inconclusive status.
async fn check(ticket: Ticket, deadline: Instant, connect_by: Instant, lookups: &LookupLimit) {
    // The connection is closed when this returns, before the result is recorded.
    let answer = probe(&ticket, deadline, connect_by, lookups).await;
    let upstream = Arc::clone(ticket.upstream());
    // Records the result and frees any canary `Slot` before logging.
    if let Some(transition) = ticket.finish(answer.outcome()) {
        log_transition(&upstream, transition, answer);
    }
}

/// What a check found, finer than [`CheckOutcome`] only for the log.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Answer {
    /// A `2xx` read to its end, empty, or past [`BODY_CAP`].
    Pass,
    /// A timeout, a protocol error, a `5xx` other than `501`, or a `2xx` that broke off.
    Fail,
    /// The connect step failed.
    Unreachable(ConnectError),
    Redirect,
    /// A `4xx`: a wrong path, model or key.
    ClientError,
    /// A `501`: the engine does not offer this API.
    NotImplemented,
}

impl Answer {
    fn outcome(self) -> CheckOutcome {
        match self {
            Answer::Pass => CheckOutcome::Passed,
            Answer::Fail => CheckOutcome::Failed,
            Answer::Unreachable(error) => CheckOutcome::Connect(error),
            Answer::Redirect | Answer::ClientError | Answer::NotImplemented => {
                CheckOutcome::Inconclusive
            }
        }
    }

    /// Returns the `upstream.health_check.reason` value for structured logs.
    fn label(self) -> &'static str {
        match self {
            Answer::Pass => "ok",
            Answer::Fail | Answer::Unreachable(ConnectError::Connect) => "fail",
            Answer::Unreachable(ConnectError::ConnectLocal) => "connect_local",
            Answer::Unreachable(ConnectError::LookupShed) => "lookup_shed",
            Answer::Redirect => "3xx",
            Answer::ClientError => "4xx",
            Answer::NotImplemented => "501",
        }
    }

    /// Classifies a non-`2xx` response head without reading its body.
    fn of_status(status: StatusCode) -> Answer {
        if status == StatusCode::NOT_IMPLEMENTED {
            Answer::NotImplemented
        } else if status.is_redirection() {
            Answer::Redirect
        } else if status.is_client_error() {
            Answer::ClientError
        } else {
            // `5xx`, and a status no final answer has, which is no evidence of health.
            Answer::Fail
        }
    }
}

/// Connects by `connect_by`, sends the check and reads its answer, all by `deadline`.
async fn probe(
    ticket: &Ticket,
    deadline: Instant,
    connect_by: Instant,
    lookups: &LookupLimit,
) -> Answer {
    let stream =
        match upstream::connect_until(ticket.upstream().config(), connect_by, lookups).await {
            Ok(stream) => stream,
            Err(error) => return Answer::Unreachable(error),
        };
    let exchange = exchange(stream, request(ticket), ticket.upstream().host());
    timeout_at(deadline, exchange).await.unwrap_or(Answer::Fail)
}

/// Sends `request`, with `host` as its `Host`, and classifies the answer.
///
/// The connection closes when this returns, sending a clean `FIN` only if the response was
/// complete and resetting otherwise.
async fn exchange(
    stream: tokio::net::TcpStream,
    request: Request<RequestBody>,
    host: &HeaderValue,
) -> Answer {
    let Ok(mut exchange) = upstream::dispatch(stream, request, host).await else {
        return Answer::Fail;
    };
    let status = exchange.parts.status;
    if !status.is_success() {
        // Decided at the head; a body is never read, so only an empty one is complete.
        if exchange.body.is_end_stream() {
            exchange.conn.clean.mark();
        }
        return Answer::of_status(status);
    }
    read_to_end(&mut exchange).await
}

/// Reads and discards a `2xx` body to its end, or until it passes [`BODY_CAP`].
///
/// The connection driver is polled alongside the body: hyper's response body alone never advances
/// the socket to receive subsequent chunks.
async fn read_to_end(exchange: &mut Exchange) -> Answer {
    let mut total: u64 = 0;
    poll_fn(|cx| {
        loop {
            // Checked first: an empty body at the head yields no frame to tell it.
            if exchange.body.is_end_stream() {
                exchange.conn.clean.mark();
                return Poll::Ready(Answer::Pass);
            }
            exchange.conn.poll_driver(cx);
            let frame = match Pin::new(&mut exchange.body).poll_frame(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(None) => {
                    exchange.conn.clean.mark();
                    return Poll::Ready(Answer::Pass);
                }
                Poll::Ready(Some(Err(_error))) => return Poll::Ready(Answer::Fail),
                Poll::Ready(Some(Ok(frame))) => frame,
            };
            if frame.is_trailers() {
                exchange.conn.clean.mark();
                return Poll::Ready(Answer::Pass);
            }
            if let Some(data) = frame.data_ref() {
                total = total.saturating_add(u64::try_from(data.len()).unwrap_or(u64::MAX));
            }
            // Before the end of the stream: a body past the cap is not read to its end, even
            // when its last chunk is the one that passes it, so it is reset.
            if total > BODY_CAP {
                return Poll::Ready(Answer::Pass);
            }
        }
    })
    .await
}

/// Builds the HTTP check request for `ticket`.
fn request(ticket: &Ticket) -> Request<RequestBody> {
    let (method, path, body) = match ticket.spec() {
        CheckSpec::Canary(Canary::Get { path }) | CheckSpec::Http(path) => {
            (Method::GET, path, None)
        }
        CheckSpec::Canary(Canary::Post { path, body }) => (Method::POST, path, Some(body)),
    };
    let mut request = Request::new(RequestBody::new(
        body.cloned().unwrap_or_else(Bytes::new),
        None,
    ));
    *request.method_mut() = method;
    *request.uri_mut() = Uri::from(path.clone());
    let headers = request.headers_mut();
    // Engines reject a JSON `POST` without it; a `GET` carries no body to describe.
    if body.is_some() {
        headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    }
    if let Some(authorization) = ticket.authorization() {
        headers.insert(AUTHORIZATION, authorization.clone());
    }
    request
}

/// Logs a transition into or out of inconclusive health checks.
///
/// Emitted once per edge rather than on every tick, and never includes headers or credentials.
fn log_transition(upstream: &Upstream, transition: InconclusiveTransition, answer: Answer) {
    let pool = upstream.pool_name().as_str();
    let id = upstream.config().identity().as_str();
    match transition {
        InconclusiveTransition::Entered => event!(
            name: "upstream.health_check.inconclusive",
            Level::WARN,
            event.name = "upstream.health_check.inconclusive",
            pool.name = pool,
            upstream.id = id,
            upstream.health_check.reason = answer.label(),
            "health checks of upstream {{upstream.id}} of pool {{pool.name}} are inconclusive ({{upstream.health_check.reason}})"
        ),
        InconclusiveTransition::Cleared => event!(
            name: "upstream.health_check.conclusive",
            Level::INFO,
            event.name = "upstream.health_check.conclusive",
            pool.name = pool,
            upstream.id = id,
            upstream.health_check.reason = answer.label(),
            "health checks of upstream {{upstream.id}} of pool {{pool.name}} are conclusive again ({{upstream.health_check.reason}})"
        ),
    }
}

#[cfg(test)]
mod tests;
