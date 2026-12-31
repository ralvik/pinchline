//! Pull-based response body handed to hyper.
//!
//! Relays upstream frames under streaming or unary deadlines, or sends a fixed reply.
//!
//! The relay is pull-based: a frame is taken from the upstream only when hyper asks for one, and
//! nothing sits between the two connections but the `ProxyBody` itself. It owns the upstream
//! connection, so dropping it (client gone, response done) closes the upstream socket at once.
//! For SSE responses (`200 text/event-stream` on non-light, non-`HEAD` requests), the header hold
//! waits for the first data chunk before yielding a `ProxyBody`, tracks keep-alive comment
//! boundaries with [`LineTracker`], enforces `inter_token_idle` with lazy re-arming, and emits one
//! pre-serialized SSE error frame on mid-stream failure.

mod sse;

use std::future::poll_fn;
use std::pin::{Pin, pin};
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use http::StatusCode;
use http::header::CONTENT_LENGTH;
use http_body::{Body, Frame, SizeHint};
use hyper::body::Incoming;
use tokio::time::{Instant, Sleep};

use crate::metrics::{Outcome, RequestTimer};
use crate::pool::{ActiveStream, Claim, Failure};
use crate::reply::SseError;
use crate::state::Stop;
use crate::upstream::Conn;
#[doc(inline)]
pub use sse::{ChunkKind, LineState, LineTracker};
use sse::{Encoding, classify_prime, is_sse};

/// Maximum empty or keep-alive chunks discarded in one poll before yielding.
///
/// Bounds synchronous work per poll so an upstream flooding keep-alive comments or empty frames
/// cannot starve sibling tasks on the Tokio worker thread. Raising it increases worst-case poll
/// latency; lowering it increases self-wake overhead during bursts of empty frames.
const DISCARD_CAP: usize = 64;

/// Failure of the upstream response, before or after its head is sent.
///
/// Before the head (`Held::prime`, the SSE header hold) the handler still owns the status and
/// answers `504` for [`Self::Timeout`], `502` for [`Self::Upstream`] and `503` for
/// [`Self::Ejected`] and [`Self::Shutdown`]. After it (returned by `poll_frame`) no status can
/// change, so hyper aborts the downstream connection.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, thiserror::Error)]
pub enum Error {
    /// The upstream errored or closed the stream before the response completed.
    #[error("upstream failed before the response completed")]
    Upstream,
    /// A deadline expired before the response completed.
    ///
    /// It is `ttft` or `request_total` before the first data chunk, or `request_total` or the 10 s
    /// light limit mid-body, also with the next chunk ready, or `inter_token_idle` on an SSE body
    /// with a non-`identity` `Content-Encoding`, which cannot carry an error frame.
    #[error("upstream timed out before the response completed")]
    Timeout,
    /// The upstream was ejected for lack of progress during the header hold.
    ///
    /// Returned only by `Held::prime`, before any response head is sent.
    #[error("upstream was ejected before the first data chunk")]
    Ejected,
    /// The drain ran out of time and the server stopped the response.
    ///
    /// An SSE body that can carry an error frame ends with one instead.
    #[error("the server stopped the response at the end of its drain")]
    Shutdown,
}

/// Request-scoped RAII guards held until the response body drops.
///
/// Fields drop in declaration order: the claim goes before the timer, so the outcome is recorded
/// only once the slot or light unit is free. They are private so no holder can move one out and
/// break that order. Holders place `Guards` after the upstream and the sleep so both are gone
/// before any guard is released.
#[derive(Debug)]
#[must_use = "dropping it releases the claim and records the outcome"]
pub(crate) struct Guards {
    claim: Claim,
    timer: RequestTimer,
    /// Set once by `HeldBody::start` for a non-SSE `2xx`, because only `2xx` body bytes count as
    /// progress. SSE responses report progress from `Awaiting::prime` and `poll_streaming`.
    progress_allowed: bool,
}

impl Guards {
    /// Bundles the claim with the timer right after admission so neither is ever held apart.
    ///
    /// The request counts on the upstream of the claim from here on.
    pub(crate) fn new(claim: Claim, mut timer: RequestTimer) -> Self {
        timer.set_upstream(claim.upstream());
        Self {
            claim,
            timer,
            progress_allowed: false,
        }
    }

    fn allow_progress(&mut self) {
        self.progress_allowed = true;
    }

    /// Reports progress seen at `now` on a slot; light claims never report.
    ///
    /// The slot throttles reports to once per 250 ms, so calling this on every chunk writes no
    /// shared memory between reports.
    fn record_progress_at(&mut self, now: Instant) {
        if let Claim::Slot(slot) = &mut self.claim {
            slot.record_progress_at(now);
        }
    }

    fn record_progress_if_allowed_at(&mut self, now: Instant) {
        if self.progress_allowed {
            self.record_progress_at(now);
        }
    }

    /// Records a failure verdict on a slot without releasing it; light claims never report.
    ///
    /// A holder that still owns the upstream must drop it first so the socket reset precedes the
    /// verdict, except for a `5xx` head whose error body is still to be relayed.
    fn record_failure(&mut self, failure: Failure) {
        if let Claim::Slot(slot) = &mut self.claim {
            slot.record_failure(failure);
        }
    }

    /// Resolves if the slot's upstream is ejected while waiting; never resolves for a light claim.
    ///
    /// Borrows `self` so the caller must drop this future before consuming the guards.
    pub(crate) fn ejected(&self) -> impl Future<Output = ()> {
        self.claim.ejected()
    }

    #[cfg(test)]
    fn run_on_header_hold(&self) {
        self.claim.run_on_header_hold();
    }

    /// Registers an active SSE stream on the slot's upstream; `None` for a light claim.
    fn stream(&self) -> Option<ActiveStream> {
        match &self.claim {
            Claim::Slot(slot) => Some(slot.stream()),
            Claim::Light(_) => None,
        }
    }

    /// Swaps in a retry claim so the request holds a claim continuously until the caller drops
    /// the old one.
    ///
    /// The request then counts on the upstream of the new claim.
    pub(crate) fn replace_claim(&mut self, new: Claim) -> Claim {
        self.timer.set_upstream(new.upstream());
        std::mem::replace(&mut self.claim, new)
    }

    pub(crate) fn claim(&self) -> &Claim {
        &self.claim
    }

    pub(crate) fn claim_mut(&mut self) -> &mut Claim {
        &mut self.claim
    }

    /// Releases the claim without a failure verdict and returns the timer for an error reply.
    ///
    /// Releases the claim immediately, so a holder that still owns an upstream must drop it first
    /// to ensure the socket closes before the slot is freed.
    #[must_use = "the claim is already released; the timer records the outcome on drop"]
    pub(crate) fn into_timer(self) -> RequestTimer {
        let Self { claim, timer, .. } = self;
        drop(claim);
        timer
    }

    /// Records a broken-upstream failure, releases the claim, and returns the timer.
    ///
    /// Used on every post-connect upstream failure (timeout, premature close, or protocol error);
    /// a `5xx` head relays its body instead and records `ServerError` directly. The holder must
    /// drop the upstream first so the reset reaches the engine before the verdict and before the
    /// slot is freed.
    #[must_use = "the verdict is given and the claim released; the timer records the outcome on drop"]
    pub(crate) fn into_failure(mut self) -> RequestTimer {
        self.record_failure(Failure::Broken);
        self.into_timer()
    }
}

/// Deadlines and classification policy for one proxied response body.
#[derive(Clone, Copy, Debug)]
pub(crate) enum BodyPlan {
    /// Standard request (not light, not `HEAD`): `200 text/event-stream` uses SSE hold and `idle`.
    Standard {
        /// Moment the request was dispatched upstream, used to measure TTFT.
        dispatch_at: Instant,
        /// Absolute deadline (`dispatch_at + request_total`) for non-SSE responses.
        total: Instant,
        /// Maximum silence between SSE data chunks (`inter_token_idle`).
        idle: Duration,
    },
    /// Light request or `HEAD` request (RFC 9110 §9.3.2): always unary under `total`.
    Unary {
        /// Absolute deadline for the whole exchange.
        total: Instant,
    },
}

/// The first SSE data chunk stashed by `prime` until the first `poll_frame`.
struct FirstChunk {
    data: Bytes,
    /// True if the upstream body already reached end-of-stream with this chunk.
    ended: bool,
}

impl std::fmt::Debug for FirstChunk {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Omit stashed completion bytes so response content never leaks through `{:?}`.
        f.debug_struct("FirstChunk")
            .field("len", &self.data.len())
            .field("ended", &self.ended)
            .finish()
    }
}

/// First data chunk observed during the SSE header hold, paired with its arrival instant.
#[derive(Debug)]
struct Primed {
    first: FirstChunk,
    observed_at: Instant,
}

/// Marker that the upstream stream failed; the hyper cause is dropped so upstream details never
/// enter outcomes or logs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct UpstreamFailed;

/// Pull-based upstream response stream for [`Relay`].
///
/// Has one production implementation ([`LiveUpstream`]) and exists as a seam so unit tests can
/// drive the relay state machine under paused time without sockets.
trait UpstreamStream: Send + Unpin {
    fn poll_next(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, UpstreamFailed>>>;
    fn is_end_stream(&self) -> bool;
    fn size_hint(&self) -> SizeHint;
    fn mark_clean(&self);
}

/// Real upstream response body paired with its in-task HTTP/1.1 connection driver.
#[derive(Debug)]
struct LiveUpstream {
    body: Incoming,
    conn: Conn,
}

impl UpstreamStream for LiveUpstream {
    fn poll_next(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, UpstreamFailed>>> {
        // Poll the in-task driver before `body`: the driver performs the socket reads that feed
        // `body`, so advancing it first lets a frame arriving in this poll be yielded at once
        // without an extra wake cycle.
        self.conn.poll_driver(cx);
        match Pin::new(&mut self.body).poll_frame(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Ready(Some(Ok(frame))) => Poll::Ready(Some(Ok(frame))),
            Poll::Ready(Some(Err(_error))) => Poll::Ready(Some(Err(UpstreamFailed))),
        }
    }

    fn is_end_stream(&self) -> bool {
        self.body.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.body.size_hint()
    }

    fn mark_clean(&self) {
        self.conn.clean.mark();
    }
}

/// Response body: either fixed bytes or frames relayed from an upstream connection.
#[derive(Debug)]
pub(crate) struct ProxyBody {
    kind: Kind,
}

#[derive(Debug)]
enum Kind {
    Fixed(Fixed),
    Relay(Relay<LiveUpstream>),
}

#[derive(Debug)]
struct Fixed {
    /// Taken by the one data frame; `None` once sent.
    bytes: Option<Bytes>,
    /// Held only for its `Drop`: records the proxy-generated reply when the body finishes.
    _timer: RequestTimer,
}

/// Active SSE streaming state after the header hold has released.
///
/// `active` comes after `upstream` so the socket closes before the stream leaves the upstream's
/// active-stream count; both drop together on entering `Done`, before any failure verdict.
#[derive(Debug)]
struct Streaming<S> {
    upstream: S,
    /// Counts this stream against its upstream until dropped; `None` for a light claim.
    #[expect(
        dead_code,
        reason = "held only for its `Drop`, which ends the stream in the count"
    )]
    active: Option<ActiveStream>,
    first: Option<FirstChunk>,
    last_data: Instant,
    idle: Duration,
    tracker: LineTracker,
    encoding: Encoding,
}

/// Relay state machine; the upstream lives in the states that read from it, so a relay without an
/// upstream can only be `Done`, and entering `Done` is what drops the upstream.
#[derive(Debug)]
enum State<S> {
    /// SSE response after its first data chunk.
    Streaming(Streaming<S>),
    /// Non-SSE response (including all light and `HEAD` responses): bounded by `sleep.deadline()`.
    Relaying(S),
    /// Terminal state: `poll_frame` forever returns `Poll::Ready(None)`.
    Done,
}

/// Whether a per-state poll helper asks [`Relay::poll_frame`] to move the relay to [`State::Done`],
/// which drops the upstream before the polled value reaches hyper.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Transition {
    Continue,
    /// The response completed; the upstream is marked clean.
    Completed,
    /// The upstream failed: the relay drops it unmarked, then records the failure verdict.
    Failed,
    /// The relay ended for a reason that is not the upstream's.
    ///
    /// The reason is the forced stop of the drain, or the absolute deadline met with a chunk
    /// ready, which means the client is behind. The relay drops the upstream unmarked and gives no
    /// verdict, so a trial gives its token back.
    Stopped,
}

/// Mid-stream failure kinds produced on an active SSE response.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SseFailure {
    IdleTimeout,
    Upstream,
    /// The forced stop of the drain; not a failure of the upstream.
    Shutdown,
}

/// Pull-based upstream relay whose fields drop in teardown order.
///
/// `state` drops first and takes the upstream with it (resetting the socket unless marked clean),
/// then the timer sleep and the stop listener, then `guards`, whose claim releases before the
/// timer flushes `response_bytes` and records the final outcome.
#[derive(Debug)]
struct Relay<S> {
    state: State<S>,
    sleep: Pin<Box<Sleep>>,
    stop: Stop,
    guards: Guards,
}

/// Pending SSE header hold before any response head is sent to the client.
///
/// Fields drop in declaration order, matching [`Relay`]: dropping a pending hold mid-wait resets
/// the upstream socket first, then drops the timer and the stop listener, then releases the
/// claim, and finally records `client_aborted` (or `slow_reader` on an evicted connection).
#[derive(Debug)]
struct Awaiting<S> {
    upstream: S,
    dispatch_at: Instant,
    idle: Duration,
    tracker: LineTracker,
    encoding: Encoding,
    sleep: Pin<Box<Sleep>>,
    stop: Stop,
    guards: Guards,
}

impl<S: UpstreamStream> Awaiting<S> {
    async fn prime(mut self) -> Result<Relay<S>, (Error, RequestTimer)> {
        #[cfg(test)]
        self.guards.run_on_header_hold();
        // Borrow fields disjointly instead of destructuring `self` before the await: if the
        // client disconnects during the hold, `self` drops whole in declaration order (upstream
        // first, guards last). `ejected` drops at the end of the block, before `guards` is used.
        let primed = {
            let mut ejected = pin!(self.guards.ejected());
            poll_fn(|cx| {
                poll_prime(
                    &mut self.upstream,
                    self.encoding,
                    &mut self.tracker,
                    &mut self.stop,
                    ejected.as_mut(),
                    self.sleep.as_mut(),
                    cx,
                )
            })
            .await
        };
        match primed {
            Ok(primed) => {
                let now = primed.observed_at;
                self.guards
                    .timer
                    .observe_ttft(now.saturating_duration_since(self.dispatch_at));
                // The first data chunk proves generation has started; keep-alive comments
                // discarded during the hold never reach here.
                self.guards.record_progress_at(now);
                // Must follow `record_progress_at`: `stream()` increments `active_streams` with
                // `Release` ordering so a `suspect` check seeing this stream also sees the fresh
                // progress timestamp.
                let active = self.guards.stream();
                self.sleep.as_mut().reset(idle_deadline(now, self.idle));
                Ok(Relay {
                    state: State::Streaming(Streaming {
                        upstream: self.upstream,
                        active,
                        first: Some(primed.first),
                        last_data: now,
                        idle: self.idle,
                        tracker: self.tracker,
                        encoding: self.encoding,
                    }),
                    sleep: self.sleep,
                    stop: self.stop,
                    guards: self.guards,
                })
            }
            // Terminated, with no verdict: the ejection is already decided, and the
            // forced stop is not the upstream's doing.
            Err(error @ (Error::Ejected | Error::Shutdown)) => {
                Err((error, self.release().into_timer()))
            }
            Err(error) => Err((error, self.release().into_failure())),
        }
    }

    /// Releases in the order of [`Relay`] and returns the guards.
    ///
    /// Drops the upstream, unmarked, then the sleep and the stop.
    ///
    /// The reset reaches the engine before the caller gives a verdict or frees the slot through
    /// the guards; consuming them before these drops would do so with the socket still open.
    fn release(self) -> Guards {
        let Self {
            upstream,
            sleep,
            stop,
            guards,
            ..
        } = self;
        drop(upstream);
        drop(sleep);
        drop(stop);
        guards
    }
}

/// Polls the header hold, giving the forced stop priority over everything.
///
/// The order is the forced stop, the upstream, the ejection, then the deadline, so a ready chunk
/// wins over the two others and an ejection over an expired deadline.
fn poll_prime<S: UpstreamStream, E: Future<Output = ()>>(
    upstream: &mut S,
    encoding: Encoding,
    tracker: &mut LineTracker,
    stop: &mut Stop,
    ejected: Pin<&mut E>,
    sleep: Pin<&mut Sleep>,
    cx: &mut Context<'_>,
) -> Poll<Result<Primed, Error>> {
    if stop.poll_stopped(cx).is_ready() {
        return Poll::Ready(Err(Error::Shutdown));
    }
    let mut hit_cap = true;
    for _ in 0..DISCARD_CAP {
        match upstream.poll_next(cx) {
            Poll::Ready(Some(Ok(frame))) => {
                let Ok(chunk) = frame.into_data() else {
                    return Poll::Ready(Err(Error::Upstream));
                };
                if let Some(trim_prefix) = classify_prime(&chunk, encoding, tracker) {
                    let data = if trim_prefix > 0 {
                        chunk.slice(trim_prefix..)
                    } else {
                        chunk
                    };
                    let ended = upstream.is_end_stream();
                    return Poll::Ready(Ok(Primed {
                        first: FirstChunk { data, ended },
                        observed_at: Instant::now(),
                    }));
                }
                if upstream.is_end_stream() {
                    return Poll::Ready(Err(Error::Upstream));
                }
            }
            Poll::Ready(None | Some(Err(UpstreamFailed))) => {
                return Poll::Ready(Err(Error::Upstream));
            }
            Poll::Pending => {
                hit_cap = false;
                break;
            }
        }
    }

    if ejected.poll(cx).is_ready() {
        return Poll::Ready(Err(Error::Ejected));
    }
    if sleep.poll(cx).is_ready() {
        return Poll::Ready(Err(Error::Timeout));
    }
    if hit_cap {
        cx.waker().wake_by_ref();
    }
    Poll::Pending
}

/// Unprimed upstream response body before the SSE header hold completes.
#[derive(Debug)]
enum HeldBody<S> {
    Awaiting(Awaiting<S>),
    Ready(Relay<S>),
}

impl<S: UpstreamStream> HeldBody<S> {
    fn start(
        parts: &mut http::response::Parts,
        upstream: S,
        mut sleep: Pin<Box<Sleep>>,
        plan: BodyPlan,
        mut guards: Guards,
        stop: Stop,
    ) -> Self {
        match plan {
            BodyPlan::Standard {
                dispatch_at, idle, ..
            } if is_sse(parts) => {
                // Hold-phase discards and mid-stream error frames change the byte length, so
                // stripping `Content-Length` lets hyper frame the SSE body chunked.
                parts.headers.remove(CONTENT_LENGTH);
                let encoding = Encoding::of(&parts.headers);
                Self::Awaiting(Awaiting {
                    upstream,
                    dispatch_at,
                    idle,
                    tracker: LineTracker::new(),
                    encoding,
                    sleep,
                    stop,
                    guards,
                })
            }
            BodyPlan::Standard { total, .. } | BodyPlan::Unary { total } => {
                // A `stream: true` request answered with a non-SSE head switches from the `ttft`
                // head deadline to the `request_total` absolute deadline.
                if sleep.deadline() != total {
                    sleep.as_mut().reset(total);
                }
                // A `5xx` head fails at once while keeping the upstream open so its error body is
                // relayed verbatim, and never counts as progress. Only a `2xx` body is evidence of
                // generation; other statuses are neither. `501` indicates an unsupported endpoint
                // rather than a fault, so it must not eject a working engine.
                if parts.status.is_server_error() && parts.status != StatusCode::NOT_IMPLEMENTED {
                    guards.record_failure(Failure::ServerError);
                } else if parts.status.is_success() {
                    guards.allow_progress();
                }
                // hyper's server never polls a body that is already at its end, so an empty
                // non-SSE response must be marked complete here. An empty SSE response waits for
                // `prime` to fail the hold and drop unmarked.
                let state = if upstream.is_end_stream() {
                    complete(&upstream, &mut guards);
                    State::Done
                } else {
                    State::Relaying(upstream)
                };
                Self::Ready(Relay {
                    state,
                    sleep,
                    stop,
                    guards,
                })
            }
        }
    }

    async fn prime(self) -> Result<Relay<S>, (Error, RequestTimer)> {
        match self {
            Self::Ready(relay) => Ok(relay),
            Self::Awaiting(awaiting) => awaiting.prime().await,
        }
    }
}

/// Response body before its SSE header hold completes.
///
/// Not an `http_body::Body`: the caller must await [`Self::prime`] to obtain a [`ProxyBody`],
/// making it impossible at compile time to hand an unprimed SSE body to hyper.
#[derive(Debug)]
#[must_use = "dropping it resets the upstream; `prime` yields the body"]
pub(crate) struct Held(HeldBody<LiveUpstream>);

impl Held {
    /// Runs the SSE header hold until the first data chunk arrives, returning the ready body.
    ///
    /// For non-SSE, light, and `HEAD` responses, returns [`ProxyBody`] immediately without
    /// polling the upstream. `status` is that of the upstream head held back here; the request
    /// records it only once the head is released, so a client that leaves during the hold, or a
    /// hold that fails, leaves none.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Timeout`] if the head deadline expires before any data chunk arrives,
    /// [`Error::Upstream`] if the upstream closes or errors before sending data,
    /// [`Error::Ejected`] if its upstream is ejected meanwhile, or [`Error::Shutdown`] at
    /// the forced stop of the drain; the last two record no failure.
    /// In every case the upstream socket and in-flight/light guards are already dropped and the
    /// [`RequestTimer`] is returned for the error reply.
    pub(crate) async fn prime(
        self,
        status: StatusCode,
    ) -> Result<ProxyBody, (Error, RequestTimer)> {
        self.0.prime().await.map(|mut relay| {
            relay.guards.timer.set_status(status);
            ProxyBody {
                kind: Kind::Relay(relay),
            }
        })
    }
}

type FramePoll = Poll<Option<Result<Frame<Bytes>, Error>>>;

impl<S: UpstreamStream> Relay<S> {
    fn poll_frame(&mut self, cx: &mut Context<'_>) -> FramePoll {
        let guards = &mut self.guards;
        // Before the upstream: an upstream that always has a chunk ready must not hide the stop.
        // One atomic load while the server is not stopping.
        let stopped = !matches!(self.state, State::Done) && self.stop.poll_stopped(cx).is_ready();
        let (poll, transition) = match &mut self.state {
            State::Done => return Poll::Ready(None),
            State::Streaming(streaming) if stopped => (
                fail_sse(&mut guards.timer, SseFailure::Shutdown, streaming.encoding),
                Transition::Stopped,
            ),
            State::Relaying(_) if stopped => (
                abort(&mut guards.timer, Outcome::Shutdown, Error::Shutdown),
                Transition::Stopped,
            ),
            State::Streaming(streaming) => {
                poll_streaming(streaming, self.sleep.as_mut(), guards, cx)
            }
            State::Relaying(upstream) => poll_relaying(upstream, self.sleep.as_mut(), guards, cx),
        };
        match transition {
            Transition::Continue => {}
            // Drops the upstream, marked clean by `complete`. `Stopped` drops it unmarked, a
            // reset, and gives no verdict.
            Transition::Completed | Transition::Stopped => self.state = State::Done,
            Transition::Failed => {
                // Drop the upstream unmarked (resetting the socket) before recording the verdict.
                // The verdict must happen in this poll because hyper drops the body on error (or
                // if the client disconnects before the next poll) and may never poll again for
                // `Ready(None)`.
                self.state = State::Done;
                self.guards.record_failure(Failure::Broken);
            }
        }
        poll
    }

    fn is_end_stream(&self) -> bool {
        match &self.state {
            State::Done => true,
            State::Relaying(upstream) => upstream.is_end_stream(),
            State::Streaming(_) => false,
        }
    }

    fn size_hint(&self) -> SizeHint {
        match &self.state {
            State::Done => SizeHint::with_exact(0),
            // Forwarded so that a `Content-Length` response stays valid toward the client.
            State::Relaying(upstream) => upstream.size_hint(),
            // Unbounded: `Content-Length` was stripped for chunked framing because hold-phase
            // discards and mid-stream SSE error frames alter the final byte count.
            State::Streaming(_) => SizeHint::default(),
        }
    }
}

/// Polls one SSE frame; returns [`Transition::Completed`] or [`Transition::Failed`] only after
/// the outcome is recorded, with the upstream marked clean on success and left unmarked on
/// failure.
fn poll_streaming<S: UpstreamStream>(
    streaming: &mut Streaming<S>,
    mut sleep: Pin<&mut Sleep>,
    guards: &mut Guards,
    cx: &mut Context<'_>,
) -> (FramePoll, Transition) {
    // Already classified, recorded as progress, and used to seed `last_data` and `sleep` in
    // `Awaiting::prime`, so deliver it directly without re-classifying or polling the idle timer.
    if let Some(FirstChunk { data, ended }) = streaming.first.take() {
        count_bytes(&mut guards.timer, data.len());
        let transition = complete_if(ended, &streaming.upstream, guards);
        return (Poll::Ready(Some(Ok(Frame::data(data)))), transition);
    }

    for _ in 0..DISCARD_CAP {
        let frame = match streaming.upstream.poll_next(cx) {
            Poll::Ready(Some(Ok(frame))) => frame,
            Poll::Ready(None) => {
                complete(&streaming.upstream, guards);
                return (Poll::Ready(None), Transition::Completed);
            }
            Poll::Ready(Some(Err(UpstreamFailed))) => {
                let poll = fail_sse(&mut guards.timer, SseFailure::Upstream, streaming.encoding);
                return (poll, Transition::Failed);
            }
            Poll::Pending => {
                if poll_idle(sleep.as_mut(), streaming.last_data, streaming.idle, cx).is_ready() {
                    let poll = fail_sse(
                        &mut guards.timer,
                        SseFailure::IdleTimeout,
                        streaming.encoding,
                    );
                    return (poll, Transition::Failed);
                }
                return (Poll::Pending, Transition::Continue);
            }
        };

        let ended = streaming.upstream.is_end_stream();
        let chunk = match frame.into_data() {
            Ok(chunk) => chunk,
            Err(frame) => {
                let transition =
                    complete_if(frame.is_trailers() || ended, &streaming.upstream, guards);
                return (Poll::Ready(Some(Ok(frame))), transition);
            }
        };
        // Empty frames carry no payload (even on encoded streams), so skip them without updating
        // `last_data` or progress; otherwise an upstream flooding empty chunks could defeat the
        // idle timeout and stall detection. The `DISCARD_CAP` loop bounds synchronous discards.
        if chunk.is_empty() {
            if ended {
                complete(&streaming.upstream, guards);
                return (Poll::Ready(None), Transition::Completed);
            }
            continue;
        }
        let is_data = streaming.encoding == Encoding::Encoded
            || matches!(streaming.tracker.classify(&chunk), ChunkKind::Data { .. });
        if is_data {
            // Ready data refreshes the idle clock and counts as progress; keep-alive comments do
            // neither. One clock reading serves both.
            let now = Instant::now();
            streaming.last_data = now;
            guards.record_progress_at(now);
        }
        count_bytes(&mut guards.timer, chunk.len());
        let transition = complete_if(ended, &streaming.upstream, guards);
        return (Poll::Ready(Some(Ok(Frame::data(chunk)))), transition);
    }

    cx.waker().wake_by_ref();
    (Poll::Pending, Transition::Continue)
}

/// Polls one frame of a non-SSE response.
///
/// Returns [`Transition::Completed`], [`Transition::Failed`] or [`Transition::Stopped`] only after
/// the outcome is recorded, with the upstream marked clean on success and left unmarked otherwise.
///
/// The absolute deadline bounds the whole response, a client too slow to take it included: a
/// chunk that is not the last frame and is ready at or after the deadline is discarded and the
/// response cut, with no verdict, since the upstream delivered. The check compares one clock
/// reading with the deadline and never polls the timer, which only runs when the upstream is
/// `Pending`. The last frame always completes the response.
fn poll_relaying<S: UpstreamStream>(
    upstream: &mut S,
    mut sleep: Pin<&mut Sleep>,
    guards: &mut Guards,
    cx: &mut Context<'_>,
) -> (FramePoll, Transition) {
    match upstream.poll_next(cx) {
        Poll::Ready(None) => {
            complete(upstream, guards);
            (Poll::Ready(None), Transition::Completed)
        }
        Poll::Ready(Some(Ok(frame))) => {
            // hyper's server stops polling a body of known length once its last byte is queued,
            // so `Ready(None)` would never arrive. Trailers are always last.
            let final_frame = upstream.is_end_stream() || frame.is_trailers();
            // One reading of the clock serves the deadline and the progress report.
            let now = Instant::now();
            if !final_frame && now >= sleep.deadline() {
                // Discarded, never counted: the client does not get it.
                drop(frame);
                let poll = abort(&mut guards.timer, Outcome::TotalTimeout, Error::Timeout);
                return (poll, Transition::Stopped);
            }
            if let Some(data) = frame.data_ref() {
                count_bytes(&mut guards.timer, data.len());
                // Reported as soon as the upstream delivers the chunk, before hyper writes it, so
                // a slow client does not make a working upstream look stalled.
                if !data.is_empty() {
                    guards.record_progress_if_allowed_at(now);
                }
            }
            let transition = complete_if(final_frame, upstream, guards);
            (Poll::Ready(Some(Ok(frame))), transition)
        }
        Poll::Ready(Some(Err(UpstreamFailed))) => {
            let poll = abort(&mut guards.timer, Outcome::UpstreamError, Error::Upstream);
            (poll, Transition::Failed)
        }
        Poll::Pending => {
            if sleep.as_mut().poll(cx).is_ready() {
                let poll = abort(&mut guards.timer, Outcome::TotalTimeout, Error::Timeout);
                return (poll, Transition::Failed);
            }
            (Poll::Pending, Transition::Continue)
        }
    }
}

fn count_bytes(timer: &mut RequestTimer, len: usize) {
    timer.add_bytes(u64::try_from(len).unwrap_or(u64::MAX));
}

/// Records the outcome of an SSE stream cut short and returns what ends it.
///
/// That is the SSE error frame, or the abort error for an encoded body, which cannot carry one.
/// The caller drops the upstream unmarked in the same poll, since hyper may never poll again: by
/// returning [`Transition::Failed`] if the upstream is at fault, or [`Transition::Stopped`], which
/// gives no verdict, if it is not.
///
/// Takes the timer alone, never [`Guards`], so it cannot give a verdict: only the caller knows
/// whether there is one, and it must wait for the upstream to drop.
fn fail_sse(timer: &mut RequestTimer, failure: SseFailure, encoding: Encoding) -> FramePoll {
    let (outcome, sse, abort_error) = match failure {
        SseFailure::Shutdown => (Outcome::Shutdown, SseError::ServerShutdown, Error::Shutdown),
        SseFailure::IdleTimeout => (
            Outcome::IdleTimeout,
            SseError::UpstreamTimeout,
            Error::Timeout,
        ),
        SseFailure::Upstream => (
            Outcome::UpstreamError,
            SseError::UpstreamError,
            Error::Upstream,
        ),
    };
    timer.mark(outcome);
    match encoding {
        Encoding::Plain => {
            let frame = sse.frame();
            count_bytes(timer, frame.len());
            Poll::Ready(Some(Ok(Frame::data(Bytes::from_static(frame)))))
        }
        Encoding::Encoded => Poll::Ready(Some(Err(abort_error))),
    }
}

/// Records `outcome` and returns `error`, which aborts the response.
///
/// The caller drops the upstream unmarked in the same poll, by returning [`Transition::Failed`]
/// if the upstream is at fault or [`Transition::Stopped`] if it is not.
///
/// Takes the timer alone, never [`Guards`], for the same reason as [`fail_sse`].
fn abort(timer: &mut RequestTimer, outcome: Outcome, error: Error) -> FramePoll {
    timer.mark(outcome);
    Poll::Ready(Some(Err(error)))
}

/// Records clean completion and marks the upstream socket for a graceful `FIN`.
///
/// The caller drops the upstream by moving the relay to [`State::Done`]. Completion itself is not
/// reported as progress: a `2xx` with zero body bytes does not prove generation occurred.
fn complete<S: UpstreamStream>(upstream: &S, guards: &mut Guards) {
    upstream.mark_clean();
    guards.timer.mark(Outcome::Completed);
}

/// Completes the relay when `last` is true and returns the matching [`Transition`].
///
/// The relay must drop the upstream in the same poll as the final frame because hyper may never
/// poll again once it receives a known-length body's last frame.
fn complete_if<S: UpstreamStream>(last: bool, upstream: &S, guards: &mut Guards) -> Transition {
    if last {
        complete(upstream, guards);
        Transition::Completed
    } else {
        Transition::Continue
    }
}

fn idle_deadline(since: Instant, idle: Duration) -> Instant {
    since
        .checked_add(idle)
        .expect("the idle deadline overflows Instant: inter_token_idle exceeds the 24 h cap")
}

/// Polls the reusable idle timer, lazily re-arming it when `last_data` moved forward.
///
/// Called only when the upstream returned `Poll::Pending`, so ready chunks never touch the timer
/// wheel or consume Tokio's cooperative budget.
fn poll_idle(
    mut sleep: Pin<&mut Sleep>,
    last_data: Instant,
    idle: Duration,
    cx: &mut Context<'_>,
) -> Poll<()> {
    while sleep.as_mut().poll(cx).is_ready() {
        let next = idle_deadline(last_data, idle);
        // Strictly greater avoids sub-millisecond spin loops when Tokio rounds up ticks.
        if next > sleep.deadline() {
            sleep.as_mut().reset(next);
        } else {
            return Poll::Ready(());
        }
    }
    Poll::Pending
}

impl ProxyBody {
    /// Body of a reply the proxy generated itself; `timer` records the request on drop.
    #[must_use]
    pub(crate) fn fixed(bytes: Bytes, timer: RequestTimer) -> Self {
        Self {
            kind: Kind::Fixed(Fixed {
                bytes: Some(bytes),
                _timer: timer,
            }),
        }
    }

    /// Starts relaying an upstream response under `plan` and `guards`, until `stop`.
    ///
    /// For a standard `200 text/event-stream` response, strips `Content-Length` from `parts` and
    /// enters the SSE header hold; await [`Held::prime`] to obtain the [`ProxyBody`]. For every
    /// other response, resets `sleep` to the plan's total deadline if needed and completes empty
    /// responses immediately.
    pub(crate) fn start(
        parts: &mut http::response::Parts,
        body: Incoming,
        conn: Conn,
        sleep: Pin<Box<Sleep>>,
        plan: BodyPlan,
        guards: Guards,
        stop: Stop,
    ) -> Held {
        let upstream = LiveUpstream { body, conn };
        Held(HeldBody::start(parts, upstream, sleep, plan, guards, stop))
    }
}

impl Body for ProxyBody {
    type Data = Bytes;
    type Error = Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Error>>> {
        match &mut self.get_mut().kind {
            Kind::Fixed(fixed) => {
                // `take()` leaves `None`, making `is_end_stream()` immediately `true` so hyper
                // finishes a single-frame reply without a trailing `Ready(None)` poll.
                Poll::Ready(fixed.bytes.take().map(|bytes| Ok(Frame::data(bytes))))
            }
            Kind::Relay(relay) => relay.poll_frame(cx),
        }
    }

    fn is_end_stream(&self) -> bool {
        match &self.kind {
            Kind::Fixed(fixed) => fixed.bytes.as_ref().is_none_or(Bytes::is_empty),
            Kind::Relay(relay) => relay.is_end_stream(),
        }
    }

    fn size_hint(&self) -> SizeHint {
        match &self.kind {
            Kind::Fixed(fixed) => {
                let len = fixed.bytes.as_ref().map_or(0, Bytes::len);
                SizeHint::with_exact(u64::try_from(len).unwrap_or(u64::MAX))
            }
            Kind::Relay(relay) => relay.size_hint(),
        }
    }
}

// Checked at compile time: hyper requires a `Send` body, `get_mut` requires `Unpin`, and public
// value types stay thread-safe across threads.
const _: () = {
    const fn assert_send_unpin<T: Send + Unpin>() {}
    const fn assert_sync<T: Sync>() {}

    assert_send_unpin::<ProxyBody>();
    assert_send_unpin::<Held>();
    assert_send_unpin::<Error>();
    assert_send_unpin::<LineState>();
    assert_send_unpin::<ChunkKind>();
    assert_send_unpin::<LineTracker>();

    assert_sync::<Error>();
    assert_sync::<LineState>();
    assert_sync::<ChunkKind>();
    assert_sync::<LineTracker>();
};

#[cfg(test)]
mod tests;
