//! Verdicts the relay gives on the trial of a probation: the passes, the cases that give no
//! verdict, and the failures. The progress a slot reports on any stream is covered by
//! `health_reports`.
//!
//! Every test runs on a real `Slot` of a real pool. In the probation fixture the other upstream
//! is Healthy and full, so the pool is not fail-static and the probation upstream is a candidate
//! only while its trial token is free: whether a pick lands on it tells whether the token is
//! held, without reading the health word.
//!
//! Each test runs under `run_bounded`: a pick on a probation that loops without finding its
//! candidate must fail the test, not hang the suite.

mod failures;
mod no_verdict;
mod passes;

use super::*;
use crate::pool::{Error as PoolError, Reason, State as Health};
use crate::stream::{LineTracker, State, Streaming};
use crate::upstream::ConnectError;

/// The first cooldown of an upstream never ejected before.
const COOLDOWN: Duration = Duration::from_secs(5);

/// One admission attempt; with no queue it answers at once.
fn try_take(pool: &Pool) -> Result<Slot, PoolError> {
    let mut admit = pin!(pool.admit_slot());
    match poll_once(admit.as_mut()) {
        Poll::Ready(result) => result,
        Poll::Pending => panic!("a pool without a queue answers in the first poll"),
    }
}

/// Ejects `target` with three remote connect failures on slots that `pool` can only give on it.
fn eject_through_slots(pool: &Pool, target: &Arc<Upstream>) {
    for _ in 0..3 {
        let mut slot = take_slot(pool);
        assert!(
            Arc::ptr_eq(slot.upstream(), target),
            "only the target has room"
        );
        slot.record_connect(Err(&ConnectError::Connect));
    }
    assert_eq!(target.state(), Health::Ejected, "three failures eject");
}

/// A target upstream in probation beside a Healthy upstream whose every slot is held.
struct Probation {
    pool: Pool,
    target: Arc<Upstream>,
    /// Keeps the other upstream full, so a pick has no candidate but the target.
    _full: Vec<Slot>,
}

impl Probation {
    /// Ejects the target, lets its cooldown pass on the paused clock, and leaves it in
    /// probation with its trial free.
    async fn new() -> Self {
        let pool = no_queue_pool("\"http://127.0.0.1:8001\", \"http://127.0.0.1:8002\"", 2);
        let target = Arc::clone(&pool.upstreams()[0]);
        let slots: Vec<Slot> = (0..4).map(|_| take_slot(&pool)).collect();
        let (on_target, full): (Vec<Slot>, Vec<Slot>) = slots
            .into_iter()
            .partition(|slot| Arc::ptr_eq(slot.upstream(), &target));
        assert_eq!(full.len(), 2, "four admissions fill both upstreams");
        drop(on_target);

        eject_through_slots(&pool, &target);
        tokio::time::advance(COOLDOWN).await;
        let fixture = Self {
            pool,
            target,
            _full: full,
        };
        // The pick promotes the target; the token it then takes is given back by the drop.
        assert!(
            fixture.trial_is_free(),
            "past the cooldown the trial is free"
        );
        assert_eq!(fixture.target.state(), Health::Probation);
        fixture
    }

    /// Takes the trial of the target.
    fn trial(&self) -> Slot {
        let slot = try_take(&self.pool).expect("the target's trial is free");
        assert!(Arc::ptr_eq(slot.upstream(), &self.target));
        assert_eq!(self.target.state(), Health::Probation);
        assert_eq!(
            try_take(&self.pool).err(),
            Some(PoolError::QueueFull),
            "with its token taken the target is no candidate"
        );
        slot
    }

    /// Guards holding the trial of the target.
    fn trial_guards(&self, metrics: &Recorded) -> Guards {
        metrics.guards(Claim::Slot(self.trial()))
    }

    /// Whether a pick can land on the target now: true when its trial token is free (or it is
    /// Healthy). The slot taken to find out is given back at once.
    fn trial_is_free(&self) -> bool {
        match try_take(&self.pool) {
            Ok(slot) => {
                assert!(Arc::ptr_eq(slot.upstream(), &self.target));
                true
            }
            Err(PoolError::QueueFull) => false,
            Err(other) => panic!("a pick in this pool is a slot or `QueueFull`, got {other:?}"),
        }
    }

    /// Probation and the trial free again: the request left no verdict.
    fn assert_probation_intact(&self, what: &str) {
        assert_eq!(self.target.state(), Health::Probation, "{what}");
        assert_eq!(self.target.ejections(Reason::Trial), 0, "{what}");
        assert!(self.trial_is_free(), "{what}: the token is given back");
        assert_eq!(self.target.state(), Health::Probation, "{what}");
    }

    /// The trial passed: the target is Healthy and no trial ejection was recorded.
    fn assert_passed(&self, what: &str) {
        assert_eq!(self.target.state(), Health::Healthy, "{what}");
        assert_eq!(self.target.ejections(Reason::Trial), 0, "{what}");
    }

    /// The trial failed: the target is Ejected again, once, for reason `trial`.
    fn assert_failed(&self, what: &str) {
        assert_eq!(self.target.state(), Health::Ejected, "{what}");
        assert_eq!(self.target.ejections(Reason::Trial), 1, "{what}");
    }

    /// Records into the returned cell the target's health when `upstream` drops.
    fn health_at_drop(&self, upstream: FakeUpstream) -> (FakeUpstream, Arc<Mutex<Option<Health>>>) {
        let seen = Arc::new(Mutex::new(None));
        let cell = Arc::clone(&seen);
        let target = Arc::clone(&self.target);
        // A snapshot rather than an assertion: a panic inside `Drop` during an unwind aborts.
        let upstream = upstream.with_on_drop(move || {
            *cell.lock().expect("drop snapshot lock is not poisoned") = Some(target.state());
        });
        (upstream, seen)
    }
}

fn seen(cell: &Mutex<Option<Health>>) -> Option<Health> {
    *cell.lock().expect("drop snapshot lock is not poisoned")
}

/// A non-SSE response with `status` relayed under a standard plan and the caller's guards.
fn start_status(
    status: StatusCode,
    upstream: FakeUpstream,
    total: Duration,
    guards: Guards,
) -> HeldBody<FakeUpstream> {
    let mut parts = parts_with(status, &[b"application/json"]);
    let dispatch_at = Instant::now();
    let plan = BodyPlan::Standard {
        dispatch_at,
        total: dispatch_at + total,
        idle: Duration::from_secs(1),
    };
    HeldBody::start(
        &mut parts,
        upstream,
        sleep_until(dispatch_at + total),
        plan,
        guards,
        crate::stream::tests::stop::never_stop(),
    )
}

/// An SSE response under a 1 s `ttft` and a 5 s idle limit, with the caller's guards.
fn start_sse_trial(upstream: FakeUpstream, guards: Guards) -> HeldBody<FakeUpstream> {
    start_sse_guarded(
        &mut sse_parts(),
        upstream,
        Duration::from_secs(1),
        Duration::from_secs(5),
        guards,
    )
}

/// A relay already past its header hold, built directly so that its slot has not reported:
/// the only way to reach the `poll_streaming` failure sites with a live trial, since `prime`
/// reports progress at the first data chunk, which spends the trial.
fn streaming_relay(
    upstream: FakeUpstream,
    encoding: Encoding,
    idle: Duration,
    guards: Guards,
) -> Relay<FakeUpstream> {
    let now = Instant::now();
    Relay {
        state: State::Streaming(Streaming {
            upstream,
            // Built past the hold, where the stream is never counted: these tests are about the
            // verdicts, and `active_streams` has tests of its own.
            active: None,
            first: None,
            last_data: now,
            idle,
            tracker: LineTracker::new(),
            encoding,
        }),
        sleep: sleep_until(now + idle),
        stop: crate::stream::tests::stop::never_stop(),
        guards,
    }
}

fn poll_once_relay(relay: &mut Relay<FakeUpstream>) -> Poll<Option<Result<Frame<Bytes>, Error>>> {
    relay.poll_frame(&mut Context::from_waker(Waker::noop()))
}

/// Relays a whole `status` response of `body` on the slot of `guards`, then drops the body.
async fn relay_whole(status: StatusCode, body: &'static [u8], guards: Guards) {
    let (upstream, _handle) = FakeUpstream::new([ready_final_data(body)]);
    let mut relay = prime_ok(start_status(status, upstream, TOTAL, guards)).await;
    assert_data(&mut relay, body).await;
    drop(relay);
}
