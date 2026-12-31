//! The forced stop of the drain as the relay sees it.
//!
//! The listener is checked before the upstream. The stop ends a plain SSE stream with the shutdown
//! frame, aborts an encoded one and any other body, and turns a pending header hold into an error
//! the handler answers with `503`.
//!
//! The upstream is the paused-time `FakeUpstream`; the stop is a real `Stop` on a real `Shared`,
//! announced the way the server announces it.

use super::*;
use crate::state::{Shared, Stop};

/// A new `Shared` and one stop listener on it.
///
/// The listener is created while the phase is `Serving`.
pub(super) fn stop_pair() -> (Shared, Stop) {
    let shared = Shared::new(&minimal_config(&["m"], &["http://127.0.0.1:8001"], ""));
    let stop = Stop::new(&shared);
    (shared, stop)
}

/// A listener whose phase never leaves `Serving`, for a test that is not about the stop.
pub(super) fn never_stop() -> Stop {
    stop_pair().1
}

/// An SSE response under a 30 s total, with the caller's stop.
fn start_sse_with(
    upstream: FakeUpstream,
    head: Duration,
    idle: Duration,
    guards: Guards,
    stop: Stop,
) -> HeldBody<FakeUpstream> {
    start_sse_parts_with(sse_parts(), upstream, head, idle, guards, stop)
}

/// [`start_sse_with`] with the response head given by the caller.
fn start_sse_parts_with(
    mut parts: http::response::Parts,
    upstream: FakeUpstream,
    head: Duration,
    idle: Duration,
    guards: Guards,
    stop: Stop,
) -> HeldBody<FakeUpstream> {
    let dispatch_at = Instant::now();
    let plan = BodyPlan::Standard {
        dispatch_at,
        total: dispatch_at + TOTAL,
        idle,
    };
    HeldBody::start(
        &mut parts,
        upstream,
        sleep_until(dispatch_at + head),
        plan,
        guards,
        stop,
    )
}

/// A non-SSE `200` under a 30 s total, with the caller's stop.
fn start_json_with(upstream: FakeUpstream, guards: Guards, stop: Stop) -> HeldBody<FakeUpstream> {
    let mut parts = json_parts();
    let dispatch_at = Instant::now();
    let total = dispatch_at + TOTAL;
    let plan = BodyPlan::Standard {
        dispatch_at,
        total,
        idle: Duration::from_secs(1),
    };
    HeldBody::start(&mut parts, upstream, sleep_until(total), plan, guards, stop)
}

/// A unary light exchange under the fixed 10 s total, with the caller's stop.
fn start_light_with(upstream: FakeUpstream, guards: Guards, stop: Stop) -> HeldBody<FakeUpstream> {
    let mut parts = json_parts();
    let total = Instant::now() + Duration::from_secs(10);
    HeldBody::start(
        &mut parts,
        upstream,
        sleep_until(total),
        BodyPlan::Unary { total },
        guards,
        stop,
    )
}

/// An upstream that keeps `count` identical data chunks ready, so it is never `Pending`.
fn always_ready(count: usize) -> (FakeUpstream, FakeHandle) {
    FakeUpstream::new((0..count).map(|_| ready_data(b"data: x\n\n")))
}

// On `Stopping`, an SSE stream that is waiting for its next chunk is woken by the
// announcement, emits the `server_shutdown` frame as a data frame, ends, and drops the upstream
// unmarked.
#[test]
fn stop_during_streaming_emits_shutdown_frame_and_ends() {
    run_bounded(|| async {
        let metrics = Recorded::new();
        let (shared, stop) = stop_pair();
        let (upstream, handle) = FakeUpstream::new([ready_data(b"data: one\n\n")]);
        let held = start_sse_with(
            upstream,
            Duration::from_secs(10),
            Duration::from_secs(20),
            make_guards(&metrics),
            stop,
        );

        let mut relay = prime_ok(held).await;
        assert_data(&mut relay, b"data: one\n\n").await;

        // The relay waits for a chunk that never comes; only the announcement, made while it waits,
        // can end the wait. A stop that registered no wake would let `next_frame` time out.
        let (frame, ()) = tokio::join!(next_frame(&mut relay), async {
            shared.announce_stopping();
        });
        let Some(Ok(frame)) = frame else {
            panic!("expected the shutdown frame, got {frame:?}");
        };
        assert_eq!(
            frame.into_data().expect("a data frame").as_ref(),
            SseError::ServerShutdown.frame()
        );
        assert!(handle.is_dropped(), "the upstream is reset with the frame");
        assert!(!handle.is_clean());
        assert!(relay.is_end_stream());
        assert_end(&mut relay).await;

        drop(relay);
        assert_eq!(metrics.requests(Outcome::Shutdown), 1);
        assert_eq!(metrics.requests(Outcome::Completed), 0);
        assert_eq!(
            metrics.response_bytes(),
            to_u64(b"data: one\n\n".len() + SseError::ServerShutdown.frame().len())
        );
    });
}

// An encoded SSE body cannot carry a frame in clear text, so the stop aborts it: the body fails
// with `Error::Shutdown`, the upstream is reset and nothing is added to what was relayed.
#[test]
fn stop_during_encoded_sse_streaming_aborts_without_a_frame() {
    run_bounded(|| async {
        let metrics = Recorded::new();
        let (shared, stop) = stop_pair();
        let (upstream, handle) = FakeUpstream::new([ready_data(b"gzip-bytes")]);
        let held = start_sse_parts_with(
            sse_parts_with(CONTENT_ENCODING, "gzip"),
            upstream,
            Duration::from_secs(10),
            Duration::from_secs(20),
            make_guards(&metrics),
            stop,
        );

        let mut relay = prime_ok(held).await;
        assert_data(&mut relay, b"gzip-bytes").await;

        let (err, ()) = tokio::join!(expect_err(&mut relay), async {
            shared.announce_stopping();
        });
        assert_eq!(err, Error::Shutdown);
        assert!(handle.is_dropped(), "the upstream is reset in that poll");
        assert!(!handle.is_clean());
        assert!(relay.is_end_stream());
        assert_end(&mut relay).await;

        drop(relay);
        assert_eq!(metrics.requests(Outcome::Shutdown), 1);
        assert_eq!(metrics.requests(Outcome::Completed), 0);
        assert_eq!(metrics.requests(Outcome::UpstreamError), 0);
        assert_eq!(metrics.response_bytes(), to_u64(b"gzip-bytes".len()));
    });
}

// The stop is checked before the upstream is polled, so an upstream that always has a
// chunk ready cannot keep it from being seen: the SSE stream, a non-SSE body and a light body each
// end at the next poll, with the upstream not polled again. A header hold ends the same way.
#[test]
fn stop_wins_over_a_ready_chunk() {
    run_bounded(|| async {
        // SSE, past its hold.
        let metrics = Recorded::new();
        let (shared, stop) = stop_pair();
        let (upstream, handle) = always_ready(1_000);
        let held = start_sse_with(
            upstream,
            Duration::from_secs(10),
            Duration::from_secs(20),
            make_guards(&metrics),
            stop,
        );
        let mut relay = prime_ok(held).await;
        assert_data(&mut relay, b"data: x\n\n").await;
        assert_data(&mut relay, b"data: x\n\n").await;
        let polls = handle.polls();
        shared.announce_stopping();
        assert_data(&mut relay, SseError::ServerShutdown.frame()).await;
        assert_eq!(handle.polls(), polls, "SSE: the stop precedes the upstream");
        assert!(handle.is_dropped() && !handle.is_clean());
        assert_end(&mut relay).await;
        drop(relay);
        assert_eq!(metrics.requests(Outcome::Shutdown), 1, "SSE");

        // Non-SSE.
        let metrics = Recorded::new();
        let (shared, stop) = stop_pair();
        let (upstream, handle) = always_ready(1_000);
        let held = start_json_with(upstream, make_guards(&metrics), stop);
        let mut relay = prime_ok(held).await;
        assert_data(&mut relay, b"data: x\n\n").await;
        assert_data(&mut relay, b"data: x\n\n").await;
        let polls = handle.polls();
        shared.announce_stopping();
        assert_eq!(expect_err(&mut relay).await, Error::Shutdown);
        assert_eq!(
            handle.polls(),
            polls,
            "non-SSE: the stop precedes the upstream"
        );
        assert!(handle.is_dropped() && !handle.is_clean());
        drop(relay);
        assert_eq!(metrics.requests(Outcome::Shutdown), 1, "non-SSE");
        assert_eq!(metrics.response_bytes(), to_u64(2 * b"data: x\n\n".len()));

        // Light.
        let metrics = Recorded::new();
        let pool = test_pool();
        let (guards, engine) = light_guards(&metrics, &pool);
        let (shared, stop) = stop_pair();
        let (upstream, handle) = always_ready(1_000);
        let mut relay = prime_ok(start_light_with(upstream, guards, stop)).await;
        assert_data(&mut relay, b"data: x\n\n").await;
        let polls = handle.polls();
        shared.announce_stopping();
        assert_eq!(expect_err(&mut relay).await, Error::Shutdown);
        assert_eq!(
            handle.polls(),
            polls,
            "light: the stop precedes the upstream"
        );
        assert!(handle.is_dropped() && !handle.is_clean());
        drop(relay);
        assert_eq!(engine.light_in_flight(), 0);
        assert_eq!(metrics.requests(Outcome::Shutdown), 1, "light");

        // The header hold, with its first chunk ready.
        let metrics = Recorded::new();
        let (shared, stop) = stop_pair();
        let (upstream, handle) = always_ready(1_000);
        let held = start_sse_with(
            upstream,
            Duration::from_secs(10),
            Duration::from_secs(20),
            make_guards(&metrics),
            stop,
        );
        shared.announce_stopping();
        let (error, timer) = prime_err(held).await;
        assert_eq!(error, Error::Shutdown);
        assert_eq!(handle.polls(), 0, "hold: the stop precedes the upstream");
        assert!(handle.is_dropped() && !handle.is_clean());
        drop(timer);
    });
}

// Any other response in progress is aborted, not ended: the body fails with
// `Error::Shutdown`, counted as `shutdown` and not as a timeout or an upstream error.
#[test]
fn stop_during_non_sse_relay_aborts_with_outcome_shutdown() {
    run_bounded(|| async {
        let metrics = Recorded::new();
        let (shared, stop) = stop_pair();
        let (upstream, handle) = FakeUpstream::new([ready_data(b"{\"part\":")]);
        let held = start_json_with(upstream, make_guards(&metrics), stop);

        let mut relay = prime_ok(held).await;
        assert_data(&mut relay, b"{\"part\":").await;

        let (err, ()) = tokio::join!(expect_err(&mut relay), async {
            shared.announce_stopping();
        });
        assert_eq!(err, Error::Shutdown);
        assert!(handle.is_dropped(), "the upstream is reset in that poll");
        assert!(!handle.is_clean());
        assert!(relay.is_end_stream());
        assert_end(&mut relay).await;

        drop(relay);
        assert_eq!(metrics.requests(Outcome::Shutdown), 1);
        assert_eq!(metrics.requests(Outcome::TotalTimeout), 0);
        assert_eq!(metrics.requests(Outcome::UpstreamError), 0);
        assert_eq!(metrics.response_bytes(), to_u64(b"{\"part\":".len()));
    });
}

// A request still in the SSE header hold becomes an error the handler turns into
// `503 server_shutdown`: `prime` fails with `Error::Shutdown`, the upstream is reset, the claim is
// released and the timer comes back for the reply.
#[test]
fn stop_during_hold_returns_shutdown_error() {
    run_bounded(|| async {
        let metrics = Recorded::new();
        let pool = test_pool();
        let (guards, engine) = slot_guards(&metrics, &pool);
        let (shared, stop) = stop_pair();
        let (upstream, handle) = FakeUpstream::new([ready_data(b": ping\n\n")]);
        let held = start_sse_with(
            upstream,
            Duration::from_secs(10),
            Duration::from_secs(20),
            guards,
            stop,
        );

        // The hold waits for a data chunk that never comes; only the announcement, made while it
        // waits, can end it.
        assert_eq!(engine.in_flight(), 1);
        let (primed, ()) = tokio::join!(prime_err(held), async {
            shared.announce_stopping();
        });
        let (error, timer) = primed;
        assert_eq!(error, Error::Shutdown);
        assert!(handle.is_dropped(), "the upstream is reset");
        assert!(!handle.is_clean());
        assert_eq!(engine.in_flight(), 0, "the claim is released");
        assert_eq!(metrics.ttft().count(), 0, "no first token was seen");
        drop(timer);
    });
}

// The listener is created before the phase is read, so a request that reaches the
// listener after the announcement sees `Stopping` at once, with no notification to wait for; and
// one created while the server only drains is not stopped.
#[test]
fn stop_listener_created_after_announce_sees_stopping_phase() {
    run_bounded(|| async {
        let (shared, _before) = stop_pair();
        shared.begin_draining();
        let mut during_drain = Stop::new(&shared);
        let (drain_count, drain_waker) = WakeCount::waker();
        let mut cx = Context::from_waker(&drain_waker);
        assert!(
            during_drain.poll_stopped(&mut cx).is_pending(),
            "draining is not the stop"
        );

        shared.announce_stopping();
        assert!(
            drain_count.get() >= 1,
            "a listener registered before it is woken"
        );
        assert!(during_drain.poll_stopped(&mut cx).is_ready());

        let mut after = Stop::new(&shared);
        let (late_count, late_waker) = WakeCount::waker();
        assert!(
            after
                .poll_stopped(&mut Context::from_waker(&late_waker))
                .is_ready(),
            "created after the announcement, ready in its first poll"
        );
        assert_eq!(late_count.get(), 0, "it needed no wake");
        assert!(
            after
                .poll_stopped(&mut Context::from_waker(&late_waker))
                .is_ready(),
            "and it stays stopped"
        );
    });
}
