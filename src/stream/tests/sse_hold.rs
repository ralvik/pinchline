//! The SSE header hold of `prime`: keep-alive pings, TTFT and the discard cap.

use super::*;

#[test]
fn sse_start_strips_content_length_header() {
    run_bounded(|| async {
        let metrics = Recorded::new();
        let mut parts = sse_parts_with(CONTENT_LENGTH, "999");
        let (upstream, _handle) = FakeUpstream::new([ready_data(b"data: ok\n\n")]);

        let held = start_sse(
            &mut parts,
            upstream,
            Duration::from_secs(10),
            Duration::from_secs(5),
            &metrics,
        );

        assert!(
            !parts.headers.contains_key(CONTENT_LENGTH),
            "Content-Length must be stripped on SSE responses"
        );
        let relay = prime_ok(held).await;
        assert_eq!(relay.size_hint().exact(), None);
    });
}

#[test]
fn sse_prime_discards_whole_keep_alive_pings() {
    run_bounded(|| async {
        let metrics = Recorded::new();
        let mut parts = sse_parts();
        let (upstream, handle) = FakeUpstream::new([
            delayed_data(Duration::from_millis(50), b": ping 1\n\n"),
            delayed_data(Duration::from_millis(50), b": ping 2\n\n"),
            ready_data(b"data: first\n\n"),
            ready_data(b"data: second\n\n"),
            FakeStep::Ready(FakeItem::Eof),
        ]);
        let held = start_sse(
            &mut parts,
            upstream,
            Duration::from_secs(10),
            Duration::from_secs(5),
            &metrics,
        );

        let mut relay = prime_ok(held).await;
        assert!(!relay.is_end_stream());
        assert_data(&mut relay, b"data: first\n\n").await;
        assert_data(&mut relay, b"data: second\n\n").await;
        assert_end(&mut relay).await;
        assert!(relay.is_end_stream());
        assert!(handle.is_clean());
        assert!(handle.is_dropped());

        drop(relay);
        assert_eq!(metrics.requests(Outcome::Completed), 1);
        assert_eq!(
            metrics.response_bytes(),
            to_u64(b"data: first\n\n".len() + b"data: second\n\n".len())
        );
    });
}

#[test]
fn sse_prime_trims_split_comment_tail_on_crlf() {
    run_bounded(|| async {
        let metrics = Recorded::new();
        let mut parts = sse_parts();
        let (upstream, handle) = FakeUpstream::new([
            delayed_data(Duration::from_millis(50), b": pi"),
            delayed_data(Duration::from_millis(50), b"ng\r\ndata: first\n\n"),
            FakeStep::Ready(FakeItem::Eof),
        ]);
        let held = start_sse(
            &mut parts,
            upstream,
            Duration::from_secs(10),
            Duration::from_secs(5),
            &metrics,
        );

        let mut relay = prime_ok(held).await;
        assert_data(&mut relay, b"data: first\n\n").await;
        assert_end(&mut relay).await;
        assert!(handle.is_clean());
        drop(relay);
        assert_eq!(metrics.response_bytes(), to_u64(b"data: first\n\n".len()));
    });
}

#[test]
fn sse_prime_observes_ttft_from_dispatch_at() {
    run_bounded(|| async {
        let metrics = Recorded::new();
        let dispatch_at = Instant::now();
        // Simulate 100 ms awaiting the response head before `HeldBody::start` runs.
        tokio::time::advance(Duration::from_millis(100)).await;

        let mut parts = sse_parts();
        let (upstream, _handle) = FakeUpstream::new([
            delayed_data(Duration::from_millis(75), b": ping\n\n"),
            delayed_data(Duration::from_millis(75), b"data: first\n\n"),
        ]);
        let plan = BodyPlan::Standard {
            dispatch_at,
            total: dispatch_at + Duration::from_secs(30),
            idle: Duration::from_secs(5),
        };
        let held = HeldBody::start(
            &mut parts,
            upstream,
            sleep_until(dispatch_at + Duration::from_secs(10)),
            plan,
            make_guards(&metrics),
            crate::stream::tests::stop::never_stop(),
        );
        assert_eq!(metrics.ttft().count(), 0);

        let _relay = prime_ok(held).await;
        assert_eq!(metrics.ttft().count(), 1);
        assert!(
            (metrics.ttft().sum() - 0.25).abs() < 0.005,
            "TTFT must be measured from dispatch_at (250 ms), got {} s",
            metrics.ttft().sum()
        );
    });
}

#[test]
fn sse_prime_times_out_under_paced_keep_alive_pings() {
    run_bounded(|| async {
        let metrics = Recorded::new();
        let mut parts = sse_parts();
        let (upstream, handle) = FakeUpstream::new(
            (0..20).map(|_| delayed_data(Duration::from_millis(200), b": ping\n\n")),
        );
        let (guards, engine) = slot_guards(&metrics, &test_pool());
        let held = start_sse_guarded(
            &mut parts,
            upstream,
            Duration::from_secs(1),
            Duration::from_secs(5),
            guards,
        );

        let (error, timer) = prime_err(held).await;
        assert_eq!(error, Error::Timeout);
        assert!(handle.is_dropped());
        assert!(!handle.is_clean());
        assert_eq!(
            engine.in_flight(),
            0,
            "the slot is free before the timer is handed back"
        );
        assert_eq!(metrics.ttft().count(), 0);
        drop(timer);
    });
}

#[test]
fn sse_prime_yields_after_discard_cap_then_times_out() {
    run_bounded(|| async {
        let ttft = Duration::from_secs(1);
        let metrics = Recorded::new();
        let mut parts = sse_parts();
        // Three caps of ready pings: after the second poll more are still queued, so only a deadline
        // checked at the cap can end the hold. A check made only on `Pending` would yield again.
        let (upstream, handle) =
            FakeUpstream::new((0..(3 * DISCARD_CAP)).map(|_| ready_data(b": ping\n\n")));
        let held = start_sse(&mut parts, upstream, ttft, Duration::from_secs(5), &metrics);

        let (tally, waker) = WakeCount::waker();
        let mut cx = Context::from_waker(&waker);
        let mut priming = pin!(held.prime());

        assert!(priming.as_mut().poll(&mut cx).is_pending());
        assert_eq!(handle.polls(), DISCARD_CAP);
        assert!(tally.get() >= 1, "DISCARD_CAP yield must self-wake");
        assert!(!handle.is_dropped());

        tokio::time::advance(ttft).await;
        let Poll::Ready(Err((error, timer))) = priming.as_mut().poll(&mut cx) else {
            panic!("expected Error::Timeout after head deadline elapsed");
        };
        assert_eq!(error, Error::Timeout);
        assert_eq!(handle.polls(), 2 * DISCARD_CAP);
        assert!(handle.is_dropped());
        assert!(!handle.is_clean());
        assert_eq!(metrics.ttft().count(), 0);
        drop(timer);
    });
}

// A ready data chunk behind a ping wins over a head deadline that has already elapsed.
#[test]
fn sse_prime_ready_data_behind_ping_wins_over_expired_deadline() {
    run_bounded(|| async {
        let ttft = Duration::from_secs(1);
        let metrics = Recorded::new();
        let mut parts = sse_parts();
        let (upstream, _handle) =
            FakeUpstream::new([ready_data(b": ping\n\n"), ready_data(b"data: arrived\n\n")]);
        let held = start_sse(&mut parts, upstream, ttft, Duration::from_secs(5), &metrics);

        tokio::time::advance(Duration::from_secs(2)).await;
        let mut relay = prime_ok(held).await;
        assert_data(&mut relay, b"data: arrived\n\n").await;
    });
}

#[test]
fn sse_prime_eof_after_pings_returns_upstream_error() {
    run_bounded(|| async {
        let metrics = Recorded::new();
        let mut parts = sse_parts();
        let (upstream, handle) =
            FakeUpstream::new([ready_data(b": ping\n\n"), FakeStep::Ready(FakeItem::Eof)]);
        let held = start_sse(
            &mut parts,
            upstream,
            Duration::from_secs(10),
            Duration::from_secs(5),
            &metrics,
        );

        let (error, timer) = prime_err(held).await;
        assert_eq!(error, Error::Upstream);
        assert!(handle.is_dropped());
        assert!(!handle.is_clean());
        assert_eq!(metrics.ttft().count(), 0);
        drop(timer);
    });
}

#[test]
fn sse_prime_empty_stream_returns_upstream_error() {
    run_bounded(|| async {
        let metrics = Recorded::new();
        let mut parts = sse_parts();
        let (upstream, handle) = FakeUpstream::empty();
        let held = start_sse(
            &mut parts,
            upstream,
            Duration::from_secs(10),
            Duration::from_secs(5),
            &metrics,
        );

        let (error, timer) = prime_err(held).await;
        assert_eq!(error, Error::Upstream);
        assert!(handle.is_dropped());
        assert!(!handle.is_clean());
        assert_eq!(metrics.ttft().count(), 0);
        drop(timer);
    });
}

#[test]
fn sse_prime_trailers_before_data_returns_upstream_error() {
    run_bounded(|| async {
        let metrics = Recorded::new();
        let mut parts = sse_parts();
        let (upstream, handle) =
            FakeUpstream::new([FakeStep::Ready(FakeItem::Trailers(HeaderMap::new()))]);
        let held = start_sse(
            &mut parts,
            upstream,
            Duration::from_secs(10),
            Duration::from_secs(5),
            &metrics,
        );

        let (error, timer) = prime_err(held).await;
        assert_eq!(error, Error::Upstream);
        assert!(handle.is_dropped());
        assert!(!handle.is_clean());
        assert_eq!(metrics.ttft().count(), 0);
        drop(timer);
    });
}

#[test]
fn sse_prime_upstream_error_before_data_returns_upstream_error() {
    run_bounded(|| async {
        let metrics = Recorded::new();
        let mut parts = sse_parts();
        let (upstream, handle) = FakeUpstream::new([FakeStep::Ready(FakeItem::Error)]);
        let (guards, engine) = slot_guards(&metrics, &test_pool());
        let held = start_sse_guarded(
            &mut parts,
            upstream,
            Duration::from_secs(10),
            Duration::from_secs(5),
            guards,
        );

        let (error, mut timer) = prime_err(held).await;
        assert_eq!(error, Error::Upstream);
        assert!(handle.is_dropped());
        assert!(!handle.is_clean());
        assert_eq!(engine.in_flight(), 0);
        assert_eq!(metrics.requests(Outcome::UpstreamError), 0);
        timer.mark(Outcome::UpstreamError);
        drop(timer);
        assert_eq!(metrics.requests(Outcome::UpstreamError), 1);
    });
}

#[test]
fn sse_prime_drop_mid_hold_resets_upstream_and_records_client_aborted() {
    run_bounded(|| async {
        let metrics = Recorded::new();
        let mut parts = sse_parts();
        let (upstream, handle) = FakeUpstream::new([ready_data(b": ping\n\n")]);
        let (guards, engine) = slot_guards(&metrics, &test_pool());
        let held = start_sse_guarded(
            &mut parts,
            upstream,
            Duration::from_secs(10),
            Duration::from_secs(5),
            guards,
        );

        let mut cx = Context::from_waker(Waker::noop());
        let mut priming = Box::pin(held.prime());
        assert!(priming.as_mut().poll(&mut cx).is_pending());
        assert!(!handle.is_dropped());
        assert_eq!(engine.in_flight(), 1);
        assert_eq!(metrics.ttft().count(), 0);
        drop(priming);

        assert!(handle.is_dropped());
        assert!(!handle.is_clean());
        assert_eq!(engine.in_flight(), 0);
        assert_eq!(metrics.ttft().count(), 0);
        assert_eq!(metrics.response_bytes(), 0);
        assert_eq!(metrics.requests(Outcome::ClientAborted), 1);
    });
}

/// What was still held when the upstream dropped: slots, light units and the number of
/// recorded outcomes.
type AtUpstreamDrop = (u32, u32, u64);

/// The upstream goes first, so the slot is held and nothing is recorded yet.
const UPSTREAM_FIRST: Option<AtUpstreamDrop> = Some((1, 0, 0));

/// An SSE hold whose upstream snapshots, from its own `Drop`, what was still held, and whose
/// timer snapshots the slots still held when it records.
struct ProbedHold {
    held: HeldBody<FakeUpstream>,
    handle: FakeHandle,
    metrics: Recorded,
    engine: Arc<Upstream>,
    at_drop: Arc<Mutex<Option<AtUpstreamDrop>>>,
    recorded: Arc<Mutex<Option<HeldAtRecord>>>,
}

fn snapshot_at_drop(at_drop: &Mutex<Option<AtUpstreamDrop>>) -> Option<AtUpstreamDrop> {
    *at_drop.lock().expect("drop snapshot lock is not poisoned")
}

fn recorded_outcomes(metrics: &Recorded) -> u64 {
    Outcome::ALL
        .into_iter()
        .map(|outcome| metrics.requests(outcome))
        .sum()
}

/// The hold owns a `Slot`, as every production SSE hold does: light requests are never SSE.
fn probed_hold(steps: impl IntoIterator<Item = FakeStep>, ttft: Duration) -> ProbedHold {
    let metrics = Recorded::new();
    let (guards, engine) = slot_guards(&metrics, &test_pool());
    let at_drop = Arc::new(Mutex::new(None));

    let hook_metrics = metrics.clone();
    let hook_upstream = Arc::clone(&engine);
    let hook_at_drop = Arc::clone(&at_drop);
    let (upstream, handle) = FakeUpstream::new(steps);
    // A snapshot rather than an assertion: a panic inside `Drop` during an unwind aborts the run.
    let upstream = upstream.with_on_drop(move || {
        let held = (
            hook_upstream.in_flight(),
            hook_upstream.light_in_flight(),
            recorded_outcomes(&hook_metrics),
        );
        *hook_at_drop
            .lock()
            .expect("drop snapshot lock is not poisoned") = Some(held);
    });

    let dispatch_at = Instant::now();
    let held = HeldBody::start(
        &mut sse_parts(),
        upstream,
        sleep_until(dispatch_at + ttft),
        BodyPlan::Standard {
            dispatch_at,
            total: dispatch_at + Duration::from_secs(30),
            idle: Duration::from_secs(5),
        },
        guards,
        crate::stream::tests::stop::never_stop(),
    );
    let recorded = watch_record(&metrics, &engine);
    ProbedHold {
        held,
        handle,
        metrics,
        engine,
        at_drop,
        recorded,
    }
}

#[test]
fn sse_prime_drop_mid_hold_releases_upstream_before_guards_and_timer() {
    run_bounded(|| async {
        let ProbedHold {
            held,
            handle,
            metrics,
            engine,
            at_drop,
            recorded,
        } = probed_hold([ready_data(b": ping\n\n")], Duration::from_secs(10));

        let mut cx = Context::from_waker(Waker::noop());
        let mut priming = Box::pin(held.prime());
        assert!(priming.as_mut().poll(&mut cx).is_pending());
        assert_eq!(snapshot_at_drop(&at_drop), None);
        drop(priming);

        assert_eq!(snapshot_at_drop(&at_drop), UPSTREAM_FIRST);
        assert!(!handle.is_clean());
        assert_eq!(engine.in_flight(), 0);
        assert_eq!(engine.light_in_flight(), 0);
        assert_eq!(metrics.requests(Outcome::ClientAborted), 1);
        assert_eq!(recorded_outcomes(&metrics), 1);
        // `Guards` drops its slots before its timer.
        assert_eq!(held_at_record(&recorded), Some(HeldAtRecord::NONE));
    });
}

/// Fails the hold and checks that the slot is free while the outcome is still the caller's.
async fn assert_failed_hold_release_order(probe: ProbedHold, expected: Error, outcome: Outcome) {
    let ProbedHold {
        held,
        handle,
        metrics,
        engine,
        at_drop,
        recorded,
    } = probe;

    let (error, mut timer) = prime_err(held).await;

    assert_eq!(error, expected);
    assert_eq!(snapshot_at_drop(&at_drop), UPSTREAM_FIRST);
    assert!(!handle.is_clean());
    assert_eq!(engine.in_flight(), 0);
    assert_eq!(engine.light_in_flight(), 0);
    assert_eq!(
        recorded_outcomes(&metrics),
        0,
        "nothing is recorded while the caller holds the timer"
    );
    assert_eq!(held_at_record(&recorded), None);
    timer.mark(outcome);
    drop(timer);
    assert_eq!(metrics.requests(outcome), 1);
    assert_eq!(recorded_outcomes(&metrics), 1);
    assert_eq!(held_at_record(&recorded), Some(HeldAtRecord::NONE));
}

#[test]
fn sse_prime_upstream_error_releases_upstream_before_guards_and_timer() {
    run_bounded(|| async {
        let probe = probed_hold(
            [ready_data(b": ping\n\n"), FakeStep::Ready(FakeItem::Error)],
            Duration::from_secs(10),
        );
        assert_failed_hold_release_order(probe, Error::Upstream, Outcome::UpstreamError).await;
    });
}

#[test]
fn sse_prime_timeout_releases_upstream_before_guards_and_timer() {
    run_bounded(|| async {
        let probe = probed_hold([ready_data(b": ping\n\n")], Duration::from_secs(1));
        assert_failed_hold_release_order(probe, Error::Timeout, Outcome::TtftTimeout).await;
    });
}

#[test]
fn sse_single_chunk_end_stream_yields_first_chunk_and_completes_cleanly() {
    run_bounded(|| async {
        let metrics = Recorded::new();
        let mut parts = sse_parts();
        let (upstream, handle) = FakeUpstream::new([ready_final_data(b"data: only\n\n")]);
        let held = start_sse(
            &mut parts,
            upstream,
            Duration::from_secs(10),
            Duration::from_secs(5),
            &metrics,
        );

        let mut relay = prime_ok(held).await;
        assert!(
            !relay.is_end_stream(),
            "is_end_stream must remain false while the first chunk is stashed"
        );
        assert!(!handle.is_clean());

        assert_data(&mut relay, b"data: only\n\n").await;
        assert!(relay.is_end_stream());
        assert!(handle.is_clean());
        assert!(handle.is_dropped());
        assert_end(&mut relay).await;

        drop(relay);
        assert_eq!(metrics.requests(Outcome::Completed), 1);
        assert_eq!(metrics.response_bytes(), to_u64(b"data: only\n\n".len()));
    });
}

// The cap bounds one poll's work, and a chunk or frame that ends the stream on the cap's last
// iteration must still be judged, not left for a poll the upstream can never answer. The deadline
// is already past so the verdict is `Upstream`, not a TTFT timeout in disguise.
#[test]
fn sse_prime_trailers_at_the_discard_cap_fail_as_upstream_past_the_deadline() {
    run_bounded(|| async {
        let ttft = Duration::from_secs(1);
        let metrics = Recorded::new();
        let mut parts = sse_parts();
        let steps = (1..DISCARD_CAP)
            .map(|_| ready_data(b": ping\n\n"))
            .chain([FakeStep::Ready(FakeItem::Trailers(HeaderMap::new()))]);
        let (upstream, handle) = FakeUpstream::new(steps);
        let held = start_sse(&mut parts, upstream, ttft, Duration::from_secs(5), &metrics);
        tokio::time::advance(2 * ttft).await;

        let (error, timer) = prime_err(held).await;
        assert_eq!(error, Error::Upstream);
        assert_eq!(handle.polls(), DISCARD_CAP);
        drop(timer);
    });
}

#[test]
fn sse_prime_final_ping_at_the_discard_cap_fails_as_upstream_past_the_deadline() {
    run_bounded(|| async {
        let ttft = Duration::from_secs(1);
        let metrics = Recorded::new();
        let mut parts = sse_parts();
        let steps = (1..DISCARD_CAP)
            .map(|_| ready_data(b": ping\n\n"))
            .chain([ready_final_data(b": ping\n\n")]);
        let (upstream, handle) = FakeUpstream::new(steps);
        let held = start_sse(&mut parts, upstream, ttft, Duration::from_secs(5), &metrics);
        tokio::time::advance(2 * ttft).await;

        let (error, timer) = prime_err(held).await;
        assert_eq!(error, Error::Upstream);
        assert_eq!(handle.polls(), DISCARD_CAP);
        drop(timer);
    });
}

// The literal 64 is deliberate: the cap is a fixed number, so a changed constant must fail here.
#[test]
fn sse_prime_discards_at_most_64_chunks_per_poll() {
    run_bounded(|| async {
        let metrics = Recorded::new();
        let mut parts = sse_parts();
        let (upstream, handle) = FakeUpstream::new((0..200).map(|_| ready_data(b": ping\n\n")));
        let held = start_sse(
            &mut parts,
            upstream,
            Duration::from_secs(10),
            Duration::from_secs(5),
            &metrics,
        );
        let mut cx = Context::from_waker(Waker::noop());
        let mut priming = pin!(held.prime());

        assert!(priming.as_mut().poll(&mut cx).is_pending());
        assert_eq!(
            handle.polls(),
            64,
            "the header hold discards at most 64 frames before yielding"
        );
    });
}

// Formatting a primed SSE relay must never expose stashed completion bytes.
#[test]
fn relay_debug_omits_stashed_first_chunk_bytes() {
    run_bounded(|| async {
        let metrics = Recorded::new();
        let mut parts = sse_parts();
        let (upstream, _handle) =
            FakeUpstream::new([ready_data(b"data: TOP-SECRET-COMPLETION\n\n")]);
        let held = start_sse(
            &mut parts,
            upstream,
            Duration::from_secs(10),
            Duration::from_secs(5),
            &metrics,
        );

        let relay = prime_ok(held).await;
        let debug = format!("{relay:?}");
        assert!(
            !debug.contains("TOP-SECRET-COMPLETION"),
            "Relay Debug leaked completion bytes: {debug}"
        );
        assert!(debug.contains("FirstChunk"), "{debug}");
    });
}
