//! A trial that passes: the first progress of its request, and what follows.

use super::*;

#[test]
fn trial_passes_on_first_sse_data_chunk() {
    run_bounded(|| async {
        let fixture = Probation::new().await;
        let metrics = Recorded::new();
        let (upstream, handle) = FakeUpstream::new([
            ready_data(b": ping\n\n"),
            ready_data(b"data: a\n\n"),
            delayed_data(Duration::from_secs(1), b"data: b\n\n"),
        ]);
        let held = start_sse_trial(upstream, fixture.trial_guards(&metrics));

        let mut relay = prime_ok(held).await;

        fixture.assert_passed("the first data chunk passes the trial, at the hold");
        assert!(!handle.is_dropped(), "the stream goes on after the pass");
        assert_data(&mut relay, b"data: a\n\n").await;
        assert_data(&mut relay, b"data: b\n\n").await;
        drop(relay);
        fixture.assert_passed("nothing changes when the body drops");
    });
}

#[test]
fn trial_passes_on_first_non_empty_2xx_chunk() {
    run_bounded(|| async {
        let fixture = Probation::new().await;
        let metrics = Recorded::new();
        let (upstream, _handle) = FakeUpstream::new([
            ready_data(b""),
            ready_data(b"{\"id\":"),
            delayed_data(Duration::from_secs(1), b"1}"),
        ]);
        let held = start_status(
            StatusCode::OK,
            upstream,
            TOTAL,
            fixture.trial_guards(&metrics),
        );

        let mut relay = prime_ok(held).await;
        assert_eq!(
            fixture.target.state(),
            Health::Probation,
            "a non-SSE head with a body to come is no progress yet"
        );
        assert_data(&mut relay, b"").await;
        assert_eq!(
            fixture.target.state(),
            Health::Probation,
            "an empty chunk is no progress"
        );
        assert_data(&mut relay, b"{\"id\":").await;
        fixture.assert_passed("the first non-empty chunk of a 2xx passes the trial");
        drop(relay);
        fixture.assert_passed("nothing changes when the body drops");
    });
}

// The token is given up at the verdict, not at the end of the stream; before the pass no other
// request can take the target, from the pass on it can, with the trial's body still open.
#[test]
fn trial_token_is_released_at_the_pass() {
    run_bounded(|| async {
        let fixture = Probation::new().await;
        let metrics = Recorded::new();
        let (upstream, handle) = FakeUpstream::new([
            ready_data(b"{\"id\":"),
            FakeStep::Delay(
                Duration::from_secs(1),
                FakeItem::Data {
                    bytes: Bytes::from_static(b"1}"),
                    end_stream: true,
                },
            ),
        ]);
        let held = start_status(
            StatusCode::OK,
            upstream,
            TOTAL,
            fixture.trial_guards(&metrics),
        );
        let mut relay = prime_ok(held).await;
        assert!(
            !fixture.trial_is_free(),
            "before the pass the token is held"
        );

        assert_data(&mut relay, b"{\"id\":").await;

        assert!(!handle.is_dropped(), "the trial's body is still open");
        fixture.assert_passed("the pass");
        let other = try_take(&fixture.pool).expect("from the pass on the target takes requests");
        assert!(Arc::ptr_eq(other.upstream(), &fixture.target));
        assert_eq!(fixture.target.in_flight(), 2);
        drop(other);

        assert_data(&mut relay, b"1}").await;
        drop(relay);
        fixture.assert_passed("the end of the body changes nothing");
        assert_eq!(fixture.target.in_flight(), 0);
    });
}

// The trial is spent by the pass: after it, a failure of the same stream is no second verdict on
// the trial (it is an ordinary failure, and 3 s of silence are far off).
#[test]
fn trial_pass_followed_by_mid_stream_failure_does_not_reeject() {
    run_bounded(|| async {
        let fixture = Probation::new().await;
        let metrics = Recorded::new();
        let (upstream, _handle) =
            FakeUpstream::new([ready_data(b"data: a\n\n"), FakeStep::Ready(FakeItem::Error)]);
        let held = start_sse_trial(upstream, fixture.trial_guards(&metrics));
        let mut relay = prime_ok(held).await;
        fixture.assert_passed("SSE: passed at the first data chunk");
        assert_data(&mut relay, b"data: a\n\n").await;
        assert_data(&mut relay, SseError::UpstreamError.frame()).await;
        drop(relay);
        fixture.assert_passed("SSE: the later failure is no verdict");

        let fixture = Probation::new().await;
        let (upstream, _handle) =
            FakeUpstream::new([ready_data(b"{\"id\":"), FakeStep::Ready(FakeItem::Error)]);
        let held = start_status(
            StatusCode::OK,
            upstream,
            TOTAL,
            fixture.trial_guards(&metrics),
        );
        let mut relay = prime_ok(held).await;
        assert_data(&mut relay, b"{\"id\":").await;
        fixture.assert_passed("non-SSE: passed at the first non-empty chunk");
        assert_eq!(expect_err(&mut relay).await, Error::Upstream);
        drop(relay);
        fixture.assert_passed("non-SSE: the later failure is no verdict");
    });
}

// Progress from another request of the fail-static pool restores the upstream while its trial still
// runs; the trial's failure then belongs to a round that is over and must not eject a Healthy
// upstream.
#[test]
fn trial_verdict_after_progress_elsewhere_does_not_eject() {
    run_bounded(|| async {
        let pool = no_queue_pool("\"http://127.0.0.1:8001\"", 4);
        let only = Arc::clone(&pool.upstreams()[0]);
        eject_through_slots(&pool, &only);
        tokio::time::advance(COOLDOWN).await;
        let metrics = Recorded::new();
        // Fail-static: the first pick takes the trial, the second serves without one.
        let (trial, _) = slot_guards(&metrics, &pool);
        assert_eq!(only.state(), Health::Probation);
        let (elsewhere, _) = slot_guards(&metrics, &pool);
        assert_eq!(only.in_flight(), 2);

        let (upstream, _handle) = FakeUpstream::new([ready_final_data(b"{\"id\":1}")]);
        let mut relay = prime_ok(start_status(StatusCode::OK, upstream, TOTAL, elsewhere)).await;
        assert_data(&mut relay, b"{\"id\":1}").await;
        drop(relay);
        assert_eq!(
            only.state(),
            Health::Healthy,
            "the other request's progress restores the upstream"
        );
        assert!(!pool.state().fail_static());

        let (upstream, _handle) = FakeUpstream::new([ready_final_data(b"{}")]);
        let held = start_status(StatusCode::BAD_GATEWAY, upstream, TOTAL, trial);
        let mut relay = prime_ok(held).await;
        assert_data(&mut relay, b"{}").await;
        drop(relay);

        assert_eq!(
            only.state(),
            Health::Healthy,
            "a stale trial verdict leaves a Healthy upstream alone"
        );
        assert_eq!(only.ejections(Reason::Trial), 0);
        assert!(!pool.state().fail_static());
    });
}
