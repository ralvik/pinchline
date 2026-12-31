//! What a response reports to the health word of its upstream: failures counted once per request, a
//! stream that stalls after progress, and the 250 ms throttle of progress on the chunks after the
//! first.
//!
//! The word's counters are private to the pool, so each test reads them through what they cause:
//! three counted failures eject, and a failure counts only after 3 s without progress, so where
//! the clock of progress stands decides whether three failures at a known instant eject.

use super::*;
use crate::pool::{Failure, Reason, State as Health};

/// A non-SSE response with `status` whose body is `steps`, on `guards`.
fn start_plain(
    status: StatusCode,
    steps: impl IntoIterator<Item = FakeStep>,
    total: Duration,
    guards: Guards,
) -> HeldBody<FakeUpstream> {
    let (upstream, _handle) = FakeUpstream::new(steps);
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

// A `5xx` head followed by a broken or timed-out body is one failure, so two such requests leave
// the third failure of the series still to come.
#[test]
fn a_5xx_that_also_fails_mid_body_counts_once() {
    run_bounded(|| async {
        let metrics = Recorded::new();
        let pool = no_queue_pool("\"http://127.0.0.1:8001\"", 4);
        let only = Arc::clone(&pool.upstreams()[0]);

        // The body breaks.
        let (guards, _) = slot_guards(&metrics, &pool);
        let held = start_plain(
            StatusCode::SERVICE_UNAVAILABLE,
            [ready_data(b"{\"error\":"), FakeStep::Ready(FakeItem::Error)],
            TOTAL,
            guards,
        );
        let mut relay = prime_ok(held).await;
        assert_data(&mut relay, b"{\"error\":").await;
        assert_eq!(expect_err(&mut relay).await, Error::Upstream);
        drop(relay);
        assert_eq!(only.state(), Health::Healthy, "one failure so far, not two");

        // The body runs out of time.
        let (guards, _) = slot_guards(&metrics, &pool);
        let held = start_plain(
            StatusCode::SERVICE_UNAVAILABLE,
            [
                ready_data(b"{\"error\":"),
                delayed_data(Duration::from_secs(60), b"late"),
            ],
            Duration::from_secs(2),
            guards,
        );
        let mut relay = prime_ok(held).await;
        assert_data(&mut relay, b"{\"error\":").await;
        assert_eq!(expect_err(&mut relay).await, Error::Timeout);
        drop(relay);
        assert_eq!(
            only.state(),
            Health::Healthy,
            "two failures so far: each request counted once"
        );
        assert_eq!(only.ejections(Reason::NoProgress), 0);

        // The third request, a clean 5xx, is the third failure.
        let (guards, _) = slot_guards(&metrics, &pool);
        let held = start_plain(
            StatusCode::SERVICE_UNAVAILABLE,
            [ready_final_data(b"{}")],
            TOTAL,
            guards,
        );
        drop(prime_ok(held).await);
        assert_eq!(only.state(), Health::Ejected, "the third one ejects");
        assert_eq!(only.ejections(Reason::NoProgress), 1);
    });
}

// A stream that produced and then went quiet is the anomaly the trigger is for. Its progress at the
// start does not shield its own failure once 3 s have passed without progress.
#[test]
fn a_stream_that_stalls_after_progress_still_counts_as_silent() {
    run_bounded(|| async {
        let metrics = Recorded::new();
        let pool = no_queue_pool("\"http://127.0.0.1:8001\"", 4);
        let only = Arc::clone(&pool.upstreams()[0]);

        // Three streams produce together, then go quiet together.
        let mut relays = Vec::new();
        for _ in 0..3 {
            let (guards, _) = slot_guards(&metrics, &pool);
            let (upstream, _handle) = FakeUpstream::new([ready_data(b"data: a\n\n")]);
            let held = start_sse_guarded(
                &mut sse_parts(),
                upstream,
                Duration::from_secs(1),
                Duration::from_secs(5),
                guards,
            );
            relays.push(prime_ok(held).await);
        }

        for (index, relay) in relays.iter_mut().enumerate() {
            assert_data(relay, b"data: a\n\n").await;
            assert_data(relay, SseError::UpstreamTimeout.frame()).await;
            let expected = if index < 2 {
                Health::Healthy
            } else {
                Health::Ejected
            };
            assert_eq!(
                only.state(),
                expected,
                "after the idle failure of stream {}",
                index + 1
            );
        }
        assert_eq!(only.ejections(Reason::NoProgress), 1);
        drop(relays);
    });
}

/// Streams `steps` as one SSE response, then waits until `failure_at` after the first chunk and
/// reports three failures of other requests: whether they eject says whether `last_progress` is
/// 3 s or more behind that instant.
async fn ejects_with_failures_at(steps: Vec<FakeStep>, failure_at: Duration) -> bool {
    let metrics = Recorded::new();
    let pool = no_queue_pool("\"http://127.0.0.1:8001\"", 8);
    let only = Arc::clone(&pool.upstreams()[0]);
    let frames = steps.len();
    let (guards, _) = slot_guards(&metrics, &pool);
    let (upstream, _handle) = FakeUpstream::new(steps);
    let held = start_sse_guarded(
        &mut sse_parts(),
        upstream,
        Duration::from_secs(1),
        Duration::from_secs(60),
        guards,
    );
    let start = Instant::now();
    let mut relay = prime_ok(held).await;
    for _ in 0..frames {
        assert!(next_frame(&mut relay).await.is_some());
    }
    tokio::time::advance(failure_at.saturating_sub(start.elapsed())).await;
    for _ in 0..3 {
        take_slot(&pool).record_failure(Failure::Broken);
    }
    let ejected = only.state() == Health::Ejected;
    drop(relay);
    ejected
}

fn ms(ms: u64) -> Duration {
    Duration::from_millis(ms)
}

// The first data chunk reports, then at most one report every 250 ms per stream, and keep-alive
// pings never report.
#[test]
fn progress_is_reported_at_most_every_250_ms_on_a_stream() {
    run_bounded(|| async {
        let first = || ready_data(b"data: a\n\n");
        let data = |after: u64| delayed_data(ms(after), b"data: b\n\n");
        let ping = |after: u64| delayed_data(ms(after), b": ping\n\n");

        assert!(
            ejects_with_failures_at(vec![first(), data(100)], ms(3_050)).await,
            "a chunk 100 ms after the first is not reported: the clock stays at the first chunk"
        );
        assert!(
            ejects_with_failures_at(vec![first(), data(249)], ms(3_200)).await,
            "249 ms: still throttled"
        );
        assert!(
            !ejects_with_failures_at(vec![first(), data(250)], ms(3_200)).await,
            "250 ms: reported, so 2 950 ms of silence is not enough to count"
        );
        assert!(
            !ejects_with_failures_at(vec![first(), data(300)], ms(3_050)).await,
            "a later data chunk is progress, not only the first"
        );
        assert!(
            !ejects_with_failures_at(
                vec![first(), data(1_000), data(1_000), data(1_000)],
                ms(3_050)
            )
            .await,
            "every second a chunk reports, so the clock follows the stream"
        );
        assert!(
            ejects_with_failures_at(
                vec![first(), ping(1_000), ping(1_000), ping(1_000)],
                ms(3_050)
            )
            .await,
            "keep-alive pings are not progress, however often they come"
        );
    });
}

// An ejection that lands while the SSE header hold waits ends the hold with `Error::Ejected`. The
// held request records no failure of its own, and its upstream is dropped while its slot is still
// held, so the reset reaches the engine before the slot is given back.
#[test]
fn an_ejection_during_the_header_hold_ends_it_without_a_failure_of_its_own() {
    run_bounded(|| async {
        let metrics = Recorded::new();
        let pool = no_queue_pool("\"http://127.0.0.1:8001\", \"http://127.0.0.1:8002\"", 8);
        let first = Arc::clone(&pool.upstreams()[0]);
        let second = Arc::clone(&pool.upstreams()[1]);
        let at_drop = Arc::new(Mutex::new(None));

        let slot = pool
            .try_pick_excluding(&second)
            .expect("the first upstream has room");
        let guards = metrics.guards(Claim::Slot(slot));
        let hook_at_drop = Arc::clone(&at_drop);
        let hook_first = Arc::clone(&first);
        let (upstream, _handle) = FakeUpstream::new([]);
        let upstream = upstream.with_on_drop(move || {
            *hook_at_drop
                .lock()
                .expect("drop snapshot lock is not poisoned") = Some(hook_first.in_flight());
        });
        let mut parts = sse_parts();
        let held = start_sse_guarded(&mut parts, upstream, TOTAL, TOTAL, guards);

        let mut cx = Context::from_waker(Waker::noop());
        let mut priming = pin!(held.prime());
        assert!(
            priming.as_mut().poll(&mut cx).is_pending(),
            "the head is in, but no data chunk: the hold waits"
        );

        for _ in 0..3 {
            let mut failing = pool
                .try_pick_excluding(&second)
                .expect("the other three slots are on the first upstream");
            failing.record_failure(Failure::Broken);
        }
        assert_eq!(first.state(), Health::Ejected);
        assert_eq!(first.ejections(Reason::NoProgress), 1);
        assert_eq!(
            second.state(),
            Health::Healthy,
            "the pool stays in normal mode"
        );

        let Poll::Ready(outcome) = priming.as_mut().poll(&mut cx) else {
            panic!("the ejection ends the hold on its next poll");
        };
        let Err((error, timer)) = outcome else {
            panic!("the hold ended with a body although no data chunk came");
        };
        assert!(
            matches!(error, Error::Ejected),
            "the held request is ejected, not failed"
        );
        drop(timer);

        assert_eq!(
            *at_drop.lock().expect("drop snapshot lock is not poisoned"),
            Some(1),
            "the upstream was dropped while the slot was still held"
        );
        assert_eq!(first.in_flight(), 0, "the slot is given back");
        assert_eq!(
            first.ejections(Reason::NoProgress),
            1,
            "the held request recorded no failure of its own"
        );
    });
}
