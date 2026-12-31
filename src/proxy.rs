//! End-to-end request data plane.
//!
//! Each standard request runs in fixed order: validate the head and path, buffer the body under
//! the global budget and `request_body` timeout via [`body`], probe it for `model` and `stream`,
//! pick the pool, wait for a slot in its bounded queue, connect within `connect` (retrying once
//! on another upstream), dispatch under the head deadline (`ttft` for `stream: true`,
//! `request_total` otherwise), hold SSE response heads via [`crate::stream::Held::prime`] until
//! the first data chunk arrives, and relay the response.
//!
//! Light requests (`GET`, `HEAD`, `OPTIONS` with no body) skip body buffering, the budget,
//! probing, and the queue; they claim a per-upstream light unit and run under a fixed 10 s
//! deadline from dispatch to the last byte.

use std::future::poll_fn;
use std::pin::{Pin, pin};
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

use bytes::Bytes;
use http::header::{CONTENT_TYPE, TRANSFER_ENCODING};
use http::request::Parts;
use http::{HeaderMap, Method, Request, Response, Uri};
use http_body::Body as _;
use hyper::body::Incoming;
use tokio::net::TcpStream;
use tokio::sync::Semaphore;
use tokio::time::{Instant, Sleep};

use crate::config::Timeouts;
use crate::io::UnreadMark;
use crate::metrics::{Outcome, RequestTimer};
use crate::pool::{Claim, Pool};
use crate::state::{BodyReservation, LookupLimit, Shared, Snapshot, Stop};
use crate::stream::{BodyPlan, Guards, ProxyBody};
use crate::upstream::{ConnectError, Exchange, RequestBody};
use crate::{body, pool, probe, reply, stream, upstream};

/// Fixed total deadline for a light request, from dispatch to the last byte.
///
/// Light requests (`GET`, `HEAD`, `OPTIONS` with no body) bypass admission and `request_total`
/// because a model listing or CORS preflight is not a generation. Ten seconds leaves margin for
/// an inference engine's HTTP thread under load without letting hung metadata requests pin the
/// per-upstream light cap (`pool::LIGHT_CAP`). Lowering it risks timing out slow model listings
/// on busy engines; raising it lets a stalled engine hold light slots longer.
const LIGHT_TIMEOUT: Duration = Duration::from_secs(10);

/// Bodies larger than this are probed on the blocking pool, smaller ones inline.
///
/// Set by `benches/probe.rs` (`cargo bench --bench probe`): an async task must not run more than
/// about 100 us between two awaits. Measured on an Apple M3 Pro, 2026-11-24, best of 100 samples,
/// in us per body size (ASCII / non-ASCII with escapes; `model` first and last differ by noise):
///
/// | KiB   |   1 |   4 |  16 |  32 |  64 | 128 | 256 |  1024 |
/// |-------|-----|-----|-----|-----|-----|-----|-----|-------|
/// | ASCII | 0.5 | 1.7 | 6.4 |  13 |  26 |  51 | 102 |   408 |
/// | mixed | 1.2 | 3.4 |  13 |  26 |  51 | 106 | 207 |   826 |
///
/// The slowest series (about 1.25 GB/s) crosses 100 us just under 128 KiB; the 64 KiB step below
/// costs about 51 us there. The development machine is faster per core than the target servers,
/// so the threshold is rounded down to a power of two, which keeps 64 KiB.
///
/// Probes in flight are at most budget / threshold, because each one holds a reservation of at
/// least its body's size, and the permits of `Shared::body_permits` bound how many run at once.
const PROBE_THRESHOLD: usize = 64 * 1024;

/// Handles one proxied request; every failure becomes an HTTP error reply.
///
/// `timer` was started when the request arrived, so that a request cut off at any point, even
/// before this future is first polled, records its outcome when it is dropped.
///
/// `unread` says whether the request has a body still to read; it is cleared once the body has
/// been read whole.
pub(crate) async fn handle(
    req: Request<Incoming>,
    shared: &Shared,
    mut timer: RequestTimer,
    unread: &UnreadMark,
) -> Response<ProxyBody> {
    if !is_origin_form(req.method(), req.uri()) || !is_supported_framing(req.headers()) {
        return reject(
            reply::Error::UnsupportedRequest,
            Outcome::Rejected,
            timer,
            shared,
        );
    }

    // Loaded once: a reload during this request changes nothing for it. An owned `Arc`,
    // never a `Guard`, which must not be held across the awaits below.
    let snapshot = shared.snapshot.load_full();

    // Consumed here so the request does not stay in this future across the awaits below.
    let (parts, body) = req.into_parts();
    if let Err(error) = check_target(parts.uri.path(), &snapshot.allowed_paths) {
        return reject(error, Outcome::Rejected, timer, shared);
    }
    if is_light(&parts.method, &body) {
        drop(body);
        return light(parts, &snapshot, timer, shared).await;
    }

    let (bytes, reservation) = match buffer_body(body, &snapshot, shared).await {
        Ok(buffered) => {
            // Cleared here only: an answer given before this point can leave body bytes unread,
            // and its connection must then linger for the client to receive it.
            unread.set(false);
            buffered
        }
        Err((reply, outcome)) => return reject(reply, outcome, timer, shared),
    };

    let media = Media::of(&parts.headers);
    let routed = route_body(bytes, reservation, media, &snapshot, &shared.body_permits).await;
    let (bytes, reservation, Routed { pool, stream }) = match routed {
        Ok(routed) => routed,
        Err(error) => {
            let (reply, outcome) = error.rejection();
            return reject(reply, outcome, timer, shared);
        }
    };

    let pool = snapshot.pool(pool);
    // Before the admission, so that a request shed or abandoned in the queue counts on its pool.
    timer.set_pool(pool.shared_state());
    // The body and its reservation wait in the queue with the request: admission comes after the
    // budget check so a queued request already holds the memory it will send.
    let request = Request::from_parts(parts, RequestBody::new(bytes, Some(reservation)));
    // From here until its response ends, the request answers the forced stop of the drain.
    let mut stop = Stop::new(shared);
    // The admission is a temporary of this statement, so a stop drops it, and its place in the
    // queue, before the reply.
    let admitted = until_stopped(&mut stop, pin!(pool.admit())).await;
    let slot = match admitted {
        Ok(Ok((slot, waited))) => {
            timer.set_queue_wait(waited);
            slot
        }
        Ok(Err(refusal)) => {
            let (reply, outcome) = refusal_rejection(refusal);
            return reject(reply, outcome, timer, shared);
        }
        Err(Stopped) => return reject_shutdown(timer, shared),
    };
    let guards = Guards::new(Claim::Slot(slot), timer);
    forward(
        request,
        ForwardMode::Standard { stream },
        pool,
        &snapshot.timeouts,
        guards,
        stop,
        shared,
    )
    .await
}

/// Validates the target path against traversal/ambiguous escapes first, then the allowlist.
///
/// Running hygiene checks before prefix matching ensures paths with ambiguous encodings (such as
/// `%2e`, `%2f`, `%5c`, or `%00`) or dot segments are rejected before any prefix check.
fn check_target(path: &str, allowed_prefixes: &[String]) -> Result<(), reply::Error> {
    check_path(path)?;
    if allowed(path, allowed_prefixes) {
        Ok(())
    } else {
        Err(reply::Error::PathNotAllowed)
    }
}

/// Buffers the request body under `max_body_bytes`, the global budget, and `request_body`.
///
/// Returns the reply and outcome to record on a refusal.
async fn buffer_body(
    body: Incoming,
    snapshot: &Snapshot,
    shared: &Shared,
) -> Result<(Bytes, BodyReservation), (reply::Error, Outcome)> {
    let limit = snapshot.limits.max_body_bytes.get();
    // Trust `Content-Length` only to reject oversized requests early; never pre-allocate from it,
    // because a client can declare a huge length and send nothing.
    if body
        .size_hint()
        .exact()
        .is_some_and(|declared| declared > limit)
    {
        return Err((reply::Error::RequestTooLarge, Outcome::Rejected));
    }
    let read = tokio::time::timeout(
        snapshot.timeouts.request_body,
        body::read(body, limit, &shared.body_budget, &shared.body_permits),
    )
    .await;
    match read {
        Ok(Ok(read)) => Ok(read),
        Ok(Err(error)) => Err(error.rejection()),
        Err(_elapsed) => Err((reply::Error::RequestTimeout, Outcome::Rejected)),
    }
}

/// Forwards a bodyless metadata request (`GET`, `HEAD`, or `OPTIONS`) on the default pool.
///
/// Uses a per-upstream light unit instead of a generation slot, bypassing the queue, body budget,
/// and JSON probe so metadata or preflight requests do not contend with inference slots.
async fn light(
    parts: Parts,
    snapshot: &Snapshot,
    mut timer: RequestTimer,
    shared: &Shared,
) -> Response<ProxyBody> {
    let Some(pool) = snapshot.default_pool else {
        return reject(reply::Error::NoRoute, Outcome::Rejected, timer, shared);
    };
    let pool = snapshot.pool(pool);
    // Before the pick, so that a shed request counts on its pool.
    timer.set_pool(pool.shared_state());
    // Before the pick, like the admission of any other request. The pick runs inside the future, so
    // a stop already announced is answered as such, not as a full cap, and touches no upstream.
    let mut stop = Stop::new(shared);
    let picked = until_stopped(&mut stop, pin!(async { pool.pick_light() })).await;
    let light = match picked {
        Ok(Ok(light)) => light,
        Ok(Err(refusal)) => {
            let (reply, outcome) = refusal_rejection(refusal);
            return reject(reply, outcome, timer, shared);
        }
        Err(Stopped) => return reject_shutdown(timer, shared),
    };
    let guards = Guards::new(Claim::Light(light), timer);
    let request = Request::from_parts(parts, RequestBody::new(Bytes::new(), None));
    forward(
        request,
        ForwardMode::Light,
        pool,
        &snapshot.timeouts,
        guards,
        stop,
        shared,
    )
    .await
}

/// Maps a pool refusal to its HTTP error reply and metric outcome.
///
/// Capacity refusals shed with `503`; only a retry with no remaining candidate produces the `502`
/// of a failed connect.
fn refusal_rejection(refusal: pool::Error) -> (reply::Error, Outcome) {
    match refusal {
        pool::Error::QueueFull => (reply::Error::ServerOverloaded, Outcome::ShedQueueFull),
        pool::Error::QueueTimeout => (reply::Error::ServerOverloaded, Outcome::ShedQueueTimeout),
        pool::Error::LightCap => (reply::Error::ServerOverloaded, Outcome::ShedLightCap),
        pool::Error::NoOtherUpstream => (
            reply::Error::UpstreamUnavailable,
            Outcome::UpstreamConnectFailed,
        ),
    }
}

/// Request forwarding mode: standard (probed or unprobed) or light.
#[derive(Clone, Copy, Debug)]
enum ForwardMode {
    /// Standard request; `stream` selects the head deadline (`ttft` vs `request_total`).
    Standard { stream: bool },
    /// Light request: fixed 10 s total deadline.
    Light,
}

/// The deadlines and body plan of one dispatch.
struct Dispatch {
    head_deadline: Instant,
    head_outcome: Outcome,
    plan: BodyPlan,
}

impl Dispatch {
    /// Derives the head deadline, its timeout outcome, and the body plan from `mode`.
    fn plan(mode: ForwardMode, is_head: bool, dispatch_at: Instant, timeouts: &Timeouts) -> Self {
        match mode {
            ForwardMode::Light => {
                let total = dispatch_at + LIGHT_TIMEOUT;
                Self {
                    head_deadline: total,
                    head_outcome: Outcome::TotalTimeout,
                    plan: BodyPlan::Unary { total },
                }
            }
            ForwardMode::Standard { stream } => {
                let (head_timeout, head_outcome) = if stream {
                    (timeouts.ttft, Outcome::TtftTimeout)
                } else {
                    (timeouts.request_total, Outcome::TotalTimeout)
                };
                let total = dispatch_at + timeouts.request_total;
                let plan = if is_head {
                    BodyPlan::Unary { total }
                } else {
                    BodyPlan::Standard {
                        dispatch_at,
                        total,
                        idle: timeouts.inter_token_idle,
                    }
                };
                Self {
                    head_deadline: dispatch_at + head_timeout,
                    head_outcome,
                    plan,
                }
            }
        }
    }
}

/// Why the wait for the response head stopped without one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HeadStop {
    /// The head deadline expired.
    Timeout,
    /// The upstream was ejected for lack of progress.
    Ejected,
}

/// The forced stop of the drain came before the awaited result.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Stopped;

/// Awaits `future`, unless the forced stop of the drain comes first.
///
/// The stop is checked before the future in every poll, so a future that is always ready cannot
/// hide it. The caller pins the future as a temporary of the awaiting statement, so that a
/// future the stop beat is dropped at once, and with it whatever it holds: a queue position, a
/// socket being connected, a request being sent. A plain function over a pinned future, not an
/// `async fn` taking one: an argument of an `async fn` keeps its own slot in the caller's future
/// besides the future it builds.
fn until_stopped<F: Future>(
    stop: &mut Stop,
    mut future: Pin<&mut F>,
) -> impl Future<Output = Result<F::Output, Stopped>> {
    poll_fn(move |cx| {
        if stop.poll_stopped(cx).is_ready() {
            return Poll::Ready(Err(Stopped));
        }
        future.as_mut().poll(cx).map(Ok)
    })
}

/// Waits for the response head built by `make_head` until `deadline` or `ejected` resolves.
///
/// Polls the head first, then ejection, then the deadline so a ready head always wins and an
/// ejection takes precedence over a simultaneously expired deadline. Dropping the losing head
/// future before returning resets the upstream socket and releases its `BodyReservation`.
async fn race_head<F: Future, E: Future<Output = ()>>(
    make_head: impl FnOnce() -> F,
    mut ejected: Pin<&mut E>,
    mut deadline: Pin<&mut Sleep>,
) -> Result<F::Output, HeadStop> {
    // Built here, not passed in: a future argument keeps its own slot in this future besides
    // the pinned one, which doubles the largest future of the request path.
    let mut head = pin!(make_head());
    poll_fn(|cx| {
        if let Poll::Ready(output) = head.as_mut().poll(cx) {
            return Poll::Ready(Ok(output));
        }
        if ejected.as_mut().poll(cx).is_ready() {
            return Poll::Ready(Err(HeadStop::Ejected));
        }
        if deadline.as_mut().poll(cx).is_ready() {
            return Poll::Ready(Err(HeadStop::Timeout));
        }
        Poll::Pending
    })
    .await
}

/// Connects to the claimed upstream, retrying once on a different upstream in `pool`.
///
/// A retry swaps the claim inside `guards` so the request holds a claim continuously across the
/// handover.
///
/// # Errors
///
/// Returns the reply and outcome if connecting fails; `guards` still holds the claim for the
/// caller to release when building the error reply.
async fn connect_with_retry(
    pool: &Pool,
    timeout: Duration,
    lookups: &LookupLimit,
    guards: &mut Guards,
) -> Result<TcpStream, (reply::Error, Outcome)> {
    let mut retried = false;
    loop {
        let target = guards.claim().upstream().config();
        let error = match upstream::connect(target, timeout, lookups).await {
            Ok(stream) => {
                guards.claim_mut().record_connect(Ok(()));
                return Ok(stream);
            }
            Err(error) => error,
        };
        // Before the old claim is released: the record can be the verdict of the trial it holds.
        guards.claim_mut().record_connect(Err(&error));
        let outcome = match error {
            ConnectError::LookupShed => Some(Outcome::ShedQueueTimeout),
            ConnectError::Connect | ConnectError::ConnectLocal if retried => {
                Some(Outcome::UpstreamConnectFailed)
            }
            ConnectError::Connect | ConnectError::ConnectLocal => None,
        };
        if let Some(outcome) = outcome {
            return Err((error.into(), outcome));
        }
        retried = true;
        let failed = guards.claim().upstream();
        let picked = match guards.claim() {
            Claim::Slot(_) => pool.try_pick_excluding(failed).map(Claim::Slot),
            Claim::Light(_) => pool.pick_light_excluding(failed).map(Claim::Light),
        };
        match picked {
            // Swap before dropping the old claim so the request never runs without an active
            // claim and the failed upstream's slot is not freed until the retry slot is held.
            Ok(claim) => drop(guards.replace_claim(claim)),
            Err(refusal) => return Err(refusal_rejection(refusal)),
        }
    }
}

/// Connects to the claimed upstream, dispatches `request` under its deadlines, and relays the
/// response.
///
/// Every failure, upstream ejection, or forced drain stop before the response head is released
/// becomes an HTTP error reply. On success, `guards` and `stop` move into the returned
/// [`ProxyBody`], which holds them until the response finishes.
async fn forward(
    request: Request<RequestBody>,
    mode: ForwardMode,
    pool: &Pool,
    timeouts: &Timeouts,
    mut guards: Guards,
    mut stop: Stop,
    shared: &Shared,
) -> Response<ProxyBody> {
    // In a block of its own, so that the result is not kept in this future across the awaits
    // below; the attempt is a temporary of its statement, dropped before `guards` is used again.
    let stream = {
        let connected = until_stopped(
            &mut stop,
            pin!(connect_with_retry(
                pool,
                timeouts.connect,
                &shared.lookup_limit,
                &mut guards
            )),
        )
        .await;
        match connected {
            Ok(Ok(stream)) => stream,
            Ok(Err((reply, outcome))) => {
                return reject(reply, outcome, guards.into_timer(), shared);
            }
            // An attempt cut by the stop records no connect result: a trial gives its token back.
            Err(Stopped) => return reject_shutdown(guards.into_timer(), shared),
        }
    };
    let is_head = request.method() == Method::HEAD;
    let host = guards.claim().upstream().host();
    // Once, after the connect and its retry: `ttft` and the head deadline count from here.
    let dispatch_at = Instant::now();
    let Dispatch {
        head_deadline,
        head_outcome,
        plan,
    } = Dispatch::plan(mode, is_head, dispatch_at, timeouts);

    let mut sleep = Box::pin(tokio::time::sleep_until(head_deadline));
    // `race_head` drops the dispatch future and its socket before returning, so the TCP reset
    // precedes any failure verdict. A protocol error blames the upstream; a forced stop is
    // server-side, so it records no failure.
    // `ejected` drops at the end of its inner block before `guards` is consumed; `raced` drops at
    // the end of the outer block so its stack slot is not held across the SSE header hold below.
    let exchange = {
        let raced = {
            let mut ejected = pin!(guards.ejected());
            let head = race_head(
                || upstream::dispatch(stream, request, host),
                ejected.as_mut(),
                sleep.as_mut(),
            );
            until_stopped(&mut stop, pin!(head)).await
        };
        match raced {
            Ok(Ok(Ok(exchange))) => exchange,
            Ok(Ok(Err(error))) => {
                return reject(
                    error.into(),
                    Outcome::UpstreamError,
                    guards.into_failure(),
                    shared,
                );
            }
            Ok(Err(cause)) => return reject_head_stop(cause, head_outcome, guards, shared),
            Err(Stopped) => return reject_shutdown(guards.into_timer(), shared),
        }
    };

    let Exchange {
        mut parts,
        body,
        conn,
    } = exchange;
    // Here, so that a head the header hold then fails still counts, and one that `dispatch`
    // refuses does not.
    guards.claim().upstream().record_response(parts.status);
    let held = ProxyBody::start(&mut parts, body, conn, sleep, plan, guards, stop);
    match held.prime(parts.status).await {
        Ok(proxy_body) => Response::from_parts(parts, proxy_body),
        Err((error, timer)) => reject_held(error, head_outcome, timer, shared),
    }
}

/// The error reply of a wait for the response head that ended without one.
///
/// Consumes `guards`, so the upstream socket must be gone already: its reset has to precede the
/// verdict and the release of the claim. A timeout blames the upstream; an ejection was already
/// decided, so it records no failure.
fn reject_head_stop(
    cause: HeadStop,
    head_outcome: Outcome,
    guards: Guards,
    shared: &Shared,
) -> Response<ProxyBody> {
    match cause {
        HeadStop::Timeout => reject(
            reply::Error::UpstreamTimeout,
            head_outcome,
            guards.into_failure(),
            shared,
        ),
        HeadStop::Ejected => reject(
            reply::Error::UpstreamEjected,
            Outcome::UpstreamEjected,
            guards.into_timer(),
            shared,
        ),
    }
}

/// The error reply of a held response that failed before its first data chunk.
///
/// The hold has already given any verdict and released the claim; only `timer` is left.
fn reject_held(
    error: stream::Error,
    head_outcome: Outcome,
    timer: RequestTimer,
    shared: &Shared,
) -> Response<ProxyBody> {
    match error {
        stream::Error::Timeout => {
            reject(reply::Error::UpstreamTimeout, head_outcome, timer, shared)
        }
        stream::Error::Upstream => reject(
            reply::Error::UpstreamError,
            Outcome::UpstreamError,
            timer,
            shared,
        ),
        stream::Error::Ejected => reject(
            reply::Error::UpstreamEjected,
            Outcome::UpstreamEjected,
            timer,
            shared,
        ),
        stream::Error::Shutdown => reject_shutdown(timer, shared),
    }
}

fn is_light(method: &Method, body: &Incoming) -> bool {
    matches!(*method, Method::GET | Method::HEAD | Method::OPTIONS) && body.is_end_stream()
}

/// The structured-syntax suffix that marks a media type as JSON, as in `application/vnd.x+json`.
const JSON_SUFFIX: &[u8] = b"+json";

/// How a request's `Content-Type` governs JSON body probing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Media {
    /// `multipart/*`: not probed.
    Multipart,
    /// `application/json` or `type/subtype+json`: a failed probe is a `400`.
    Json,
    /// Anything else, or no `Content-Type`: probed, but a failure only means "not probed".
    Other,
}

impl Media {
    /// Classifies the first `Content-Type` header, ignoring parameters and ASCII case.
    ///
    /// Operates on raw bytes rather than `HeaderValue::to_str` because parameters may contain
    /// non-ASCII bytes above `0x7F` while only the `type/subtype` essence before `;` matters.
    fn of(headers: &HeaderMap) -> Self {
        let Some(value) = headers.get(CONTENT_TYPE) else {
            return Self::Other;
        };
        let essence = crate::media_essence(value);
        let Some(slash) = essence.iter().position(|&byte| byte == b'/') else {
            return Self::Other;
        };
        let (kind, rest) = essence.split_at(slash);
        let subtype = rest.get(1..).unwrap_or_default();
        if kind.eq_ignore_ascii_case(b"multipart") {
            Self::Multipart
        } else if essence.eq_ignore_ascii_case(b"application/json")
            || subtype
                .last_chunk::<{ JSON_SUFFIX.len() }>()
                .is_some_and(|suffix| suffix.eq_ignore_ascii_case(JSON_SUFFIX))
        {
            Self::Json
        } else {
            Self::Other
        }
    }
}

/// Whether routing `body` runs the JSON probe, the only CPU work worth offloading.
///
/// An empty body has no model to look up and must not fail probing regardless of `Content-Type`,
/// since official `openai` clients send `Content-Type: application/json` on bodyless requests.
/// Multipart uploads (such as audio or file endpoints) are opaque and never probed.
fn is_probed(body: &[u8], media: Media) -> bool {
    media != Media::Multipart && !body.is_empty()
}

/// Pool index and streaming flag extracted while routing one request.
///
/// Borrows nothing from the body so it can cross `spawn_blocking`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct Routed {
    pool: usize,
    stream: bool,
}

/// Why a buffered request could not be routed.
///
/// Holds exactly the refusals produced by [`route`] and [`route_body`] so the mapping to HTTP
/// reply and metric outcome stays exhaustive.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
enum Error {
    /// The body is not acceptable JSON although its media type says JSON.
    #[error("request body is not acceptable JSON")]
    InvalidJson,
    /// No pool serves the model, and there is no default pool.
    #[error("no pool serves the model")]
    ModelNotFound,
    /// There is no model to look up, and there is no default pool.
    #[error("no pool for a request without a model")]
    NoRoute,
    /// The runtime stopped under the blocking probe.
    #[error("the runtime stopped while the body was probed")]
    Shutdown,
}

impl Error {
    /// Maps this routing refusal to its HTTP error reply and metric outcome.
    ///
    /// A request cut by runtime shutdown records `shutdown`; every other refusal is a client
    /// rejection.
    fn rejection(self) -> (reply::Error, Outcome) {
        match self {
            Self::InvalidJson => (reply::Error::InvalidJson, Outcome::Rejected),
            Self::ModelNotFound => (reply::Error::ModelNotFound, Outcome::Rejected),
            Self::NoRoute => (reply::Error::NoRoute, Outcome::Rejected),
            Self::Shutdown => (reply::Error::ServerShutdown, Outcome::Shutdown),
        }
    }
}

/// Probes `body` when [`is_probed`] holds and selects the destination pool and streaming mode.
///
/// Returns owned values borrowing nothing from `body` so it can run inside `spawn_blocking`.
fn route(body: &[u8], media: Media, snapshot: &Snapshot) -> Result<Routed, Error> {
    let (model, stream) = if is_probed(body, media) {
        match probe::probe(body) {
            Ok(probed) => (probed.model, probed.stream.unwrap_or(false)),
            Err(_invalid) if media == Media::Json => return Err(Error::InvalidJson),
            Err(_not_json) => (None, false),
        }
    } else {
        (None, false)
    };
    let pool = match model {
        Some(model) => snapshot
            .by_model
            .get(&*model)
            .copied()
            .or(snapshot.default_pool)
            .ok_or(Error::ModelNotFound)?,
        None => snapshot.default_pool.ok_or(Error::NoRoute)?,
    };
    Ok(Routed { pool, stream })
}

/// [`route`] for a buffered body, on the blocking pool when a large body is to be probed.
///
/// The bytes and their reservation come back with the route, to travel on to the upstream; on an
/// error both are dropped.
///
/// Waiting for a permit is cancel-safe: if the client leaves, the permit and the reservation go
/// back with the dropped future. Once the closure runs, it owns both until it ends, so a client
/// that leaves then still cannot free memory the probe is reading. The permit travels back with
/// the result and is released here, after the join, so it is held for the whole probe.
///
/// # Errors
///
/// Returns any routing refusal from [`route`], or [`Error::Shutdown`] if the blocking task was
/// cancelled by runtime shutdown.
///
/// # Panics
///
/// Resumes a panic of the probe: it is a bug, and it must not be hidden as an error reply. Panics
/// if the permit semaphore was closed, which nothing does.
async fn route_body(
    bytes: Bytes,
    reservation: BodyReservation,
    media: Media,
    snapshot: &Arc<Snapshot>,
    permits: &Arc<Semaphore>,
) -> Result<(Bytes, BodyReservation, Routed), Error> {
    if bytes.len() <= PROBE_THRESHOLD || !is_probed(&bytes, media) {
        let routed = route(&bytes, media, snapshot)?;
        return Ok((bytes, reservation, routed));
    }
    let permit = Arc::clone(permits)
        .acquire_owned()
        .await
        .expect("the body permits are never closed");
    let snapshot = Arc::clone(snapshot);
    let joined = tokio::task::spawn_blocking(move || {
        let routed = route(&bytes, media, &snapshot);
        (bytes, reservation, routed, permit)
    })
    .await;
    match joined {
        Ok((bytes, reservation, routed, permit)) => {
            drop(permit);
            Ok((bytes, reservation, routed?))
        }
        Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
        // A blocking task is not aborted by anyone: it is cancelled only as the runtime stops.
        Err(_cancelled) => Err(Error::Shutdown),
    }
}

/// Whether the request target is origin-form: a `/`-prefixed path with no scheme or authority.
///
/// Rejects `CONNECT host:port`, `OPTIONS *`, and absolute-form proxy targets.
fn is_origin_form(method: &Method, uri: &Uri) -> bool {
    *method != Method::CONNECT
        && uri.scheme().is_none()
        && uri.authority().is_none()
        && uri.path().starts_with('/')
}

/// Whether the request has no `Transfer-Encoding`, or only the `chunked` transfer coding.
///
/// hyper accepts `gzip, chunked` and decodes it as plain chunked, so without this check the body
/// would reach the upstream still gzipped after `Transfer-Encoding` is stripped as hop-by-hop.
fn is_supported_framing(headers: &HeaderMap) -> bool {
    !headers.contains_key(TRANSFER_ENCODING) || upstream::is_chunked_alone(headers)
}

/// Rejects traversal segments and ambiguous percent-encodings in `path`.
///
/// The proxy matches paths raw against the allowlist, whereas upstream inference engines
/// percent-decode and normalize them. Any raw or encoded form that upstream decoding could turn
/// into `.`, `..`, `/`, `\`, or NUL is refused outright to prevent allowlist bypasses.
///
/// # Errors
///
/// Returns [`reply::Error::InvalidPath`] for a `.` or `..` segment, an empty segment (other than
/// a single trailing slash), a backslash, or `%2e`, `%2f`, `%5c`, or `%00` in any case.
fn check_path(path: &str) -> Result<(), reply::Error> {
    let bytes = path.as_bytes();
    let forbidden_escape = bytes.windows(3).any(|escape| {
        matches!(
            escape,
            [b'%', b'2', b'e' | b'E' | b'f' | b'F']
                | [b'%', b'5', b'c' | b'C']
                | [b'%', b'0', b'0']
        )
    });
    if forbidden_escape || bytes.contains(&b'\\') {
        return Err(reply::Error::InvalidPath);
    }
    let segments = path.strip_prefix('/').unwrap_or(path);
    let mut parts = segments.split('/').peekable();
    while let Some(segment) = parts.next() {
        let last = parts.peek().is_none();
        // Only the last segment may be empty: that is the trailing slash of `/v1/`.
        if segment == "." || segment == ".." || (segment.is_empty() && !last) {
            return Err(reply::Error::InvalidPath);
        }
    }
    Ok(())
}

/// Whether `path` matches one of `prefixes` at a path-segment boundary.
///
/// Prevents a prefix like `/v1/chat` from accidentally matching `/v1/chat2`.
fn allowed(path: &str, prefixes: &[String]) -> bool {
    prefixes.iter().any(|prefix| {
        path.strip_prefix(prefix.as_str())
            .is_some_and(|rest| rest.is_empty() || prefix.ends_with('/') || rest.starts_with('/'))
    })
}

/// The `503 server_shutdown` of a request stopped before its response head, recorded as
/// `shutdown`.
fn reject_shutdown(timer: RequestTimer, shared: &Shared) -> Response<ProxyBody> {
    reject(
        reply::Error::ServerShutdown,
        Outcome::Shutdown,
        timer,
        shared,
    )
}

/// A reply generated by the proxy, whose body records `outcome` when it is dropped.
fn reject(
    error: reply::Error,
    outcome: Outcome,
    mut timer: RequestTimer,
    shared: &Shared,
) -> Response<ProxyBody> {
    timer.mark(outcome);
    let (parts, bytes) = error.into_response(&shared.retry_after).into_parts();
    timer.set_status(parts.status);
    Response::from_parts(parts, ProxyBody::fixed(bytes, timer))
}

/// The path rules, for the fuzz targets, which link the library from outside the crate.
#[cfg(fuzzing)]
pub mod fuzzing {
    use crate::reply;

    /// Applies the traversal and escape rules to `path`.
    ///
    /// # Errors
    ///
    /// Returns [`reply::Error::InvalidPath`] for a path the proxy refuses to relay.
    pub fn check_path(path: &str) -> Result<(), reply::Error> {
        super::check_path(path)
    }

    /// Whether `path` matches one of `prefixes` at a path-segment boundary.
    #[must_use]
    pub fn allowed(path: &str, prefixes: &[String]) -> bool {
        super::allowed(path, prefixes)
    }
}

#[cfg(test)]
mod tests;
