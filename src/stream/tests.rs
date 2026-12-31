//! Deterministic paused-time tests for `ProxyBody` and `Relay`.
//!
//! Uses a private `FakeUpstream` (`UpstreamStream`) under `tokio::time::pause` with zero sockets
//! and zero real sleeps. Every await is bounded so a timer that fails to fire produces an
//! assertion failure instead of hanging.

mod active_streams;
mod classification;
mod health_reports;
mod non_sse;
mod sse_hold;
mod sse_streaming;
mod stop;
mod trial_verdicts;

use std::collections::VecDeque;
use std::fmt;
use std::future::poll_fn;
use std::pin::{Pin, pin};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use bytes::Bytes;
use http::header::{
    CONTENT_ENCODING, CONTENT_LENGTH, CONTENT_TYPE, HeaderMap, HeaderName, HeaderValue,
};
use http::{Response, StatusCode};
use http_body::{Frame, SizeHint};
use tokio::time::{Instant, Sleep};

use super::{
    BodyPlan, DISCARD_CAP, Encoding, Error, Guards, HeldBody, Relay, UpstreamFailed,
    UpstreamStream, is_sse,
};
use crate::io::StallMark;
use crate::metrics::{Metrics, Outcome, RequestTimer};
use crate::pool::{Claim, Pool, PoolState, Slot, Upstream};
use crate::reply::SseError;
use crate::test_support::{WakeCount, minimal_config, one_pool_config, poll_once, run_bounded};

/// Paused-time ceiling for every test await: passes immediately when progress happens, and turns
/// a disabled timer or missing wake into an assertion failure instead of a hang. A poll that
/// loops without yielding is beyond it and left to the real-time bound of [`run_bounded`].
const AWAIT_BOUND: Duration = Duration::from_secs(60);

/// Ample for a test that is not about the total deadline.
const TOTAL: Duration = Duration::from_secs(30);

// ---------------------------------------------------------------- test double & helpers

enum FakeItem {
    Data {
        bytes: Bytes,
        end_stream: bool,
    },
    Trailers(HeaderMap),
    /// Trailers as hyper yields them from a chunked body: `is_end_stream()` stays false, so only
    /// the frame itself says the body is over.
    ChunkedTrailers(HeaderMap),
    Error,
    Eof,
}

enum FakeStep {
    Ready(FakeItem),
    Delay(Duration, FakeItem),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Lifecycle {
    Alive,
    Dropped,
}

struct FakeState {
    steps: VecDeque<FakeStep>,
    size_hint: SizeHint,
    end_stream: bool,
    clean: bool,
    lifecycle: Lifecycle,
    polls: usize,
    waker: Option<Waker>,
}

#[derive(Clone)]
struct FakeHandle {
    state: Arc<Mutex<FakeState>>,
}

impl FakeHandle {
    fn lock(&self) -> MutexGuard<'_, FakeState> {
        self.state
            .lock()
            .expect("fake upstream lock is not poisoned")
    }

    fn is_dropped(&self) -> bool {
        self.lock().lifecycle == Lifecycle::Dropped
    }

    fn is_clean(&self) -> bool {
        self.lock().clean
    }

    fn polls(&self) -> usize {
        self.lock().polls
    }

    fn push(&self, step: FakeStep) {
        let waker = {
            let mut state = self.lock();
            state.steps.push_back(step);
            state.waker.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }
}

struct FakeUpstream {
    state: Arc<Mutex<FakeState>>,
    delay: Option<Pin<Box<Sleep>>>,
    pending_item: Option<FakeItem>,
    on_drop: Option<Box<dyn FnOnce() + Send>>,
}

impl fmt::Debug for FakeUpstream {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FakeUpstream").finish_non_exhaustive()
    }
}

impl FakeUpstream {
    fn new(steps: impl IntoIterator<Item = FakeStep>) -> (Self, FakeHandle) {
        let state = Arc::new(Mutex::new(FakeState {
            steps: steps.into_iter().collect(),
            size_hint: SizeHint::default(),
            end_stream: false,
            clean: false,
            lifecycle: Lifecycle::Alive,
            polls: 0,
            waker: None,
        }));
        let handle = FakeHandle {
            state: Arc::clone(&state),
        };
        let upstream = Self {
            state,
            delay: None,
            pending_item: None,
            on_drop: None,
        };
        (upstream, handle)
    }

    fn lock(&self) -> MutexGuard<'_, FakeState> {
        self.state
            .lock()
            .expect("fake upstream lock is not poisoned")
    }

    fn empty() -> (Self, FakeHandle) {
        let (upstream, handle) = Self::new(std::iter::empty());
        upstream.lock().end_stream = true;
        (upstream, handle)
    }

    fn with_size_hint(self, hint: SizeHint) -> Self {
        self.lock().size_hint = hint;
        self
    }

    fn with_on_drop(mut self, hook: impl FnOnce() + Send + 'static) -> Self {
        self.on_drop = Some(Box::new(hook));
        self
    }

    fn emit(&self, item: FakeItem) -> Poll<Option<Result<Frame<Bytes>, UpstreamFailed>>> {
        match item {
            FakeItem::Data { bytes, end_stream } => {
                if end_stream {
                    self.lock().end_stream = true;
                }
                Poll::Ready(Some(Ok(Frame::data(bytes))))
            }
            FakeItem::Trailers(headers) => {
                self.lock().end_stream = true;
                Poll::Ready(Some(Ok(Frame::trailers(headers))))
            }
            FakeItem::ChunkedTrailers(headers) => Poll::Ready(Some(Ok(Frame::trailers(headers)))),
            FakeItem::Error => Poll::Ready(Some(Err(UpstreamFailed))),
            FakeItem::Eof => {
                self.lock().end_stream = true;
                Poll::Ready(None)
            }
        }
    }
}

impl Drop for FakeUpstream {
    fn drop(&mut self) {
        self.lock().lifecycle = Lifecycle::Dropped;
        if let Some(on_drop) = self.on_drop.take() {
            on_drop();
        }
    }
}

impl UpstreamStream for FakeUpstream {
    fn poll_next(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, UpstreamFailed>>> {
        self.lock().polls += 1;

        if let Some(sleep) = self.delay.as_mut() {
            if sleep.as_mut().poll(cx).is_pending() {
                return Poll::Pending;
            }
            self.delay = None;
            let item = self
                .pending_item
                .take()
                .expect("a delayed step always pairs with an item");
            return self.emit(item);
        }

        let next = {
            let mut state = self.lock();
            if let Some(step) = state.steps.pop_front() {
                Some(step)
            } else if state.end_stream {
                return Poll::Ready(None);
            } else {
                state.waker = Some(cx.waker().clone());
                None
            }
        };

        match next {
            None => Poll::Pending,
            Some(FakeStep::Ready(item)) => self.emit(item),
            Some(FakeStep::Delay(dur, item)) => {
                let mut sleep = Box::pin(tokio::time::sleep(dur));
                if sleep.as_mut().poll(cx).is_ready() {
                    self.emit(item)
                } else {
                    self.delay = Some(sleep);
                    self.pending_item = Some(item);
                    Poll::Pending
                }
            }
        }
    }

    fn is_end_stream(&self) -> bool {
        self.lock().end_stream
    }

    fn size_hint(&self) -> SizeHint {
        self.lock().size_hint
    }

    fn mark_clean(&self) {
        self.lock().clean = true;
    }
}

fn ready_data(bytes: &'static [u8]) -> FakeStep {
    FakeStep::Ready(FakeItem::Data {
        bytes: Bytes::from_static(bytes),
        end_stream: false,
    })
}

fn ready_final_data(bytes: &'static [u8]) -> FakeStep {
    FakeStep::Ready(FakeItem::Data {
        bytes: Bytes::from_static(bytes),
        end_stream: true,
    })
}

fn delayed_data(after: Duration, bytes: &'static [u8]) -> FakeStep {
    FakeStep::Delay(
        after,
        FakeItem::Data {
            bytes: Bytes::from_static(bytes),
            end_stream: false,
        },
    )
}

fn parts_with(status: StatusCode, content_types: &[&[u8]]) -> http::response::Parts {
    let mut parts = Response::builder()
        .status(status)
        .body(())
        .expect("valid test response")
        .into_parts()
        .0;
    for value in content_types {
        parts.headers.append(
            CONTENT_TYPE,
            HeaderValue::from_bytes(value).expect("valid header value"),
        );
    }
    parts
}

fn sse_parts() -> http::response::Parts {
    parts_with(StatusCode::OK, &[b"text/event-stream; charset=utf-8"])
}

fn sse_parts_with(name: HeaderName, value: &'static str) -> http::response::Parts {
    let mut parts = sse_parts();
    parts.headers.insert(name, HeaderValue::from_static(value));
    parts
}

fn json_parts() -> http::response::Parts {
    parts_with(StatusCode::OK, &[b"application/json"])
}

fn test_pool() -> Pool {
    let config = minimal_config(&["m"], &["http://127.0.0.1:8001"], "");
    let (name, pool) = config
        .pools
        .get_key_value("main")
        .expect("pool `main` exists");
    Pool::new(name, pool)
}

/// What the requests of one test recorded.
///
/// A request is counted where it was routed, so building guards registers the upstream they hold,
/// and a read sums the series of every registered upstream and of its pool.
#[derive(Clone)]
struct Recorded {
    metrics: Metrics,
    upstreams: Arc<Mutex<Vec<Arc<Upstream>>>>,
}

impl Recorded {
    fn new() -> Self {
        Self {
            metrics: Metrics::new(),
            upstreams: Arc::default(),
        }
    }

    /// Guards holding `claim`, with a timer that starts now.
    fn guards(&self, claim: Claim) -> Guards {
        let mut upstreams = self.lock();
        if !upstreams
            .iter()
            .any(|known| Arc::ptr_eq(known, claim.upstream()))
        {
            upstreams.push(Arc::clone(claim.upstream()));
        }
        drop(upstreams);
        let timer = RequestTimer::start(&self.metrics, &StallMark::new());
        Guards::new(claim, timer)
    }

    fn lock(&self) -> MutexGuard<'_, Vec<Arc<Upstream>>> {
        self.upstreams
            .lock()
            .expect("registered upstreams lock is not poisoned")
    }

    /// The pool of every registered upstream, each once.
    fn pools(&self) -> Vec<Arc<PoolState>> {
        let mut pools: Vec<Arc<PoolState>> = Vec::new();
        for upstream in self.lock().iter() {
            if !pools
                .iter()
                .any(|known| Arc::ptr_eq(known, upstream.pool_state()))
            {
                pools.push(Arc::clone(upstream.pool_state()));
            }
        }
        pools
    }

    fn requests(&self, outcome: Outcome) -> u64 {
        let routed: u64 = self.pools().iter().map(|pool| pool.requests(outcome)).sum();
        self.metrics.unrouted_requests(outcome) + routed
    }

    fn response_bytes(&self) -> u64 {
        self.pools().iter().map(|pool| pool.response_bytes()).sum()
    }

    fn ttft(&self) -> Ttft {
        Ttft(self.lock().clone())
    }

    fn on_record(&self, hook: impl FnOnce() + Send + 'static) {
        self.metrics.on_record(hook);
    }
}

/// The TTFT observations of several upstreams, read as one histogram.
struct Ttft(Vec<Arc<Upstream>>);

impl Ttft {
    fn count(&self) -> u64 {
        self.0.iter().map(|upstream| upstream.ttft().count()).sum()
    }

    fn sum(&self) -> f64 {
        self.0.iter().map(|upstream| upstream.ttft().sum()).sum()
    }
}

/// Slots and light units still held on one upstream while a request timer records its outcome.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct HeldAtRecord {
    in_flight: u32,
    light: u32,
}

impl HeldAtRecord {
    /// The timer records last, once every slot is free.
    const NONE: Self = Self {
        in_flight: 0,
        light: 0,
    };
}

/// Snapshots, from inside the next `RequestTimer` drop on `metrics`, the slots and the light
/// units held on `upstream`; `None` until a timer has recorded.
///
/// A snapshot rather than an assertion: a panic inside `Drop` during an unwind aborts the run.
fn watch_record(metrics: &Recorded, upstream: &Arc<Upstream>) -> Arc<Mutex<Option<HeldAtRecord>>> {
    let seen = Arc::new(Mutex::new(None));
    let slot = Arc::clone(&seen);
    let upstream = Arc::clone(upstream);
    metrics.on_record(move || {
        let held = HeldAtRecord {
            in_flight: upstream.in_flight(),
            light: upstream.light_in_flight(),
        };
        *slot.lock().expect("record snapshot lock is not poisoned") = Some(held);
    });
    seen
}

fn held_at_record(seen: &Mutex<Option<HeldAtRecord>>) -> Option<HeldAtRecord> {
    *seen.lock().expect("record snapshot lock is not poisoned")
}

/// A pool of `upstreams` (a TOML list of URLs) with room for `max_in_flight` slots each and no
/// queue, so admission answers in its first poll.
fn no_queue_pool(upstreams: &str, max_in_flight: u32) -> Pool {
    let config = one_pool_config(
        "\"m\"",
        upstreams,
        &format!("max_in_flight = {max_in_flight}\nmax_queue_depth = 0"),
        "",
    )
    .expect("valid test pool config");
    let (name, pool) = config
        .pools
        .get_key_value("main")
        .expect("pool `main` exists");
    Pool::new(name, pool)
}

/// A slot of `pool`, taken on the fast path of `admit`, which completes in its first poll.
fn take_slot(pool: &Pool) -> Slot {
    let mut admit = pin!(pool.admit_slot());
    match poll_once(admit.as_mut()) {
        Poll::Ready(Ok(slot)) => slot,
        other => panic!("a pool with a free slot admits at once, got {other:?}"),
    }
}

/// Guards holding a slot of `pool`, and the upstream the slot is on.
fn slot_guards(metrics: &Recorded, pool: &Pool) -> (Guards, Arc<Upstream>) {
    let slot = take_slot(pool);
    let upstream = Arc::clone(slot.upstream());
    (metrics.guards(Claim::Slot(slot)), upstream)
}

/// Guards holding a light unit of `pool`, and the upstream the unit is on.
fn light_guards(metrics: &Recorded, pool: &Pool) -> (Guards, Arc<Upstream>) {
    let light = pool.pick_light().expect("a fresh pool grants a light unit");
    let upstream = Arc::clone(light.upstream());
    (metrics.guards(Claim::Light(light)), upstream)
}

/// Guards holding a slot of a pool of their own, for a test that does not look at the slot.
fn make_guards(metrics: &Recorded) -> Guards {
    slot_guards(metrics, &test_pool()).0
}

fn sleep_until(deadline: Instant) -> Pin<Box<Sleep>> {
    Box::pin(tokio::time::sleep_until(deadline))
}

fn start_sse(
    parts: &mut http::response::Parts,
    upstream: FakeUpstream,
    head: Duration,
    idle: Duration,
    metrics: &Recorded,
) -> HeldBody<FakeUpstream> {
    start_sse_guarded(parts, upstream, head, idle, make_guards(metrics))
}

/// [`start_sse`] with the caller's guards, for a test that watches the slot they hold.
fn start_sse_guarded(
    parts: &mut http::response::Parts,
    upstream: FakeUpstream,
    head: Duration,
    idle: Duration,
    guards: Guards,
) -> HeldBody<FakeUpstream> {
    let dispatch_at = Instant::now();
    let plan = BodyPlan::Standard {
        dispatch_at,
        total: dispatch_at + Duration::from_secs(30),
        idle,
    };
    HeldBody::start(
        parts,
        upstream,
        sleep_until(dispatch_at + head),
        plan,
        guards,
        crate::stream::tests::stop::never_stop(),
    )
}

fn start_json(
    upstream: FakeUpstream,
    head: Duration,
    total: Duration,
    metrics: &Recorded,
) -> HeldBody<FakeUpstream> {
    let dispatch_at = Instant::now();
    let mut parts = json_parts();
    let plan = BodyPlan::Standard {
        dispatch_at,
        total: dispatch_at + total,
        idle: Duration::from_secs(1),
    };
    HeldBody::start(
        &mut parts,
        upstream,
        sleep_until(dispatch_at + head),
        plan,
        make_guards(metrics),
        crate::stream::tests::stop::never_stop(),
    )
}

/// A unary light exchange under the fixed 10 s total; `guards` should hold a light unit.
fn start_unary_light(upstream: FakeUpstream, guards: Guards) -> HeldBody<FakeUpstream> {
    let mut parts = json_parts();
    let total = Instant::now() + Duration::from_secs(10);
    HeldBody::start(
        &mut parts,
        upstream,
        sleep_until(total),
        BodyPlan::Unary { total },
        guards,
        crate::stream::tests::stop::never_stop(),
    )
}

async fn prime(held: HeldBody<FakeUpstream>) -> Result<Relay<FakeUpstream>, (Error, RequestTimer)> {
    tokio::time::timeout(AWAIT_BOUND, held.prime())
        .await
        .expect("prime() timed out in paused time: timer or wake did not fire")
}

async fn prime_ok(held: HeldBody<FakeUpstream>) -> Relay<FakeUpstream> {
    prime(held)
        .await
        .expect("expected prime() to succeed and return Relay")
}

async fn prime_err(held: HeldBody<FakeUpstream>) -> (Error, RequestTimer) {
    prime(held).await.expect_err("expected prime() to fail")
}

async fn next_frame(relay: &mut Relay<FakeUpstream>) -> Option<Result<Frame<Bytes>, Error>> {
    tokio::time::timeout(AWAIT_BOUND, poll_fn(|cx| relay.poll_frame(cx)))
        .await
        .expect("poll_frame() timed out in paused time: timer or wake did not fire")
}

fn expect_data(frame: Option<Result<Frame<Bytes>, Error>>) -> Bytes {
    let Some(Ok(frame)) = frame else {
        panic!("expected data frame, got {frame:?}");
    };
    frame.into_data().expect("expected data frame")
}

async fn assert_data(relay: &mut Relay<FakeUpstream>, expected: &[u8]) {
    let got = expect_data(next_frame(relay).await);
    assert_eq!(got.as_ref(), expected);
}

async fn expect_err(relay: &mut Relay<FakeUpstream>) -> Error {
    let frame = next_frame(relay).await;
    let Some(Err(err)) = frame else {
        panic!("expected stream error, got {frame:?}");
    };
    err
}

async fn assert_end(relay: &mut Relay<FakeUpstream>) {
    let frame = next_frame(relay).await;
    assert!(frame.is_none(), "expected end of stream, got {frame:?}");
}

fn to_u64(len: usize) -> u64 {
    u64::try_from(len).expect("slice length fits in u64")
}
