//! A trial that fails, at the head or in the body, and the order of reset, verdict and slot.

use super::*;

// A `5xx` head fails the trial at the head, with the upstream still open, because its body is
// relayed verbatim; the body is no progress.
#[test]
fn trial_fails_on_5xx_head() {
    run_bounded(|| async {
        let fixture = Probation::new().await;
        let metrics = Recorded::new();
        let (upstream, handle) = FakeUpstream::new([
            ready_data(b"{\"error\":"),
            ready_final_data(b"\"loading\"}"),
        ]);
        let held = start_status(
            StatusCode::SERVICE_UNAVAILABLE,
            upstream,
            TOTAL,
            fixture.trial_guards(&metrics),
        );

        fixture.assert_failed("the verdict comes with the head");
        assert!(!handle.is_dropped(), "the 5xx body is still to be relayed");
        let mut relay = prime_ok(held).await;
        assert_data(&mut relay, b"{\"error\":").await;
        assert_data(&mut relay, b"\"loading\"}").await;
        fixture.assert_failed("the body of a 5xx is no progress");
        drop(relay);
        fixture.assert_failed("one verdict");
    });
}

#[test]
fn trial_fails_on_ttft_timeout() {
    run_bounded(|| async {
        let fixture = Probation::new().await;
        let metrics = Recorded::new();
        let (upstream, handle) = FakeUpstream::new([
            ready_data(b": ping\n\n"),
            delayed_data(Duration::from_secs(2), b"data: late\n\n"),
        ]);
        let held = start_sse_trial(upstream, fixture.trial_guards(&metrics));

        let (error, timer) = prime_err(held).await;

        assert_eq!(error, Error::Timeout);
        assert!(handle.is_dropped());
        fixture.assert_failed("the header hold expired");
        assert_eq!(fixture.target.in_flight(), 0, "the slot is free");
        drop(timer);
        fixture.assert_failed("one verdict");
    });
}

// The first `Failed` site of `poll_relaying`, the upstream erroring; a non-SSE body, because an
// SSE one would have passed at its first data chunk.
#[test]
fn trial_fails_on_upstream_close_mid_body() {
    run_bounded(|| async {
        let fixture = Probation::new().await;
        let metrics = Recorded::new();
        let (upstream, handle) =
            FakeUpstream::new([ready_data(b""), FakeStep::Ready(FakeItem::Error)]);
        let held = start_status(
            StatusCode::OK,
            upstream,
            TOTAL,
            fixture.trial_guards(&metrics),
        );

        let mut relay = prime_ok(held).await;
        assert_data(&mut relay, b"").await;
        assert_eq!(fixture.target.state(), Health::Probation);
        assert_eq!(expect_err(&mut relay).await, Error::Upstream);

        assert!(handle.is_dropped() && !handle.is_clean());
        fixture.assert_failed("the verdict comes in the poll that yields the error");
        drop(relay);
        fixture.assert_failed("one verdict");
    });
}

// The second `Failed` site of `poll_relaying`, `request_total` mid-body.
#[test]
fn trial_fails_on_total_timeout_mid_body() {
    run_bounded(|| async {
        let fixture = Probation::new().await;
        let metrics = Recorded::new();
        let (upstream, handle) = FakeUpstream::new([
            ready_data(b""),
            delayed_data(Duration::from_secs(10), b"late"),
        ]);
        let held = start_status(
            StatusCode::OK,
            upstream,
            Duration::from_secs(2),
            fixture.trial_guards(&metrics),
        );

        let mut relay = prime_ok(held).await;
        assert_data(&mut relay, b"").await;
        assert_eq!(expect_err(&mut relay).await, Error::Timeout);

        assert!(handle.is_dropped() && !handle.is_clean());
        fixture.assert_failed("request_total expired mid-body");
        drop(relay);
        assert_eq!(metrics.requests(Outcome::TotalTimeout), 1);
    });
}

// The two `Failed` sites of `poll_streaming`: with `Encoding::Plain` the failure is an error
// frame, with `Encoding::Encoded` the error itself; both are verdicts, after the upstream drops.
#[test]
fn trial_fails_on_sse_upstream_error_before_reporting() {
    run_bounded(|| async {
        for encoding in [Encoding::Plain, Encoding::Encoded] {
            let fixture = Probation::new().await;
            let metrics = Recorded::new();
            let (upstream, handle) = FakeUpstream::new([FakeStep::Ready(FakeItem::Error)]);
            let (upstream, at_drop) = fixture.health_at_drop(upstream);
            let mut relay = streaming_relay(
                upstream,
                encoding,
                Duration::from_secs(5),
                fixture.trial_guards(&metrics),
            );

            let frame = next_frame(&mut relay).await;
            match encoding {
                Encoding::Plain => {
                    assert_eq!(expect_data(frame).as_ref(), SseError::UpstreamError.frame());
                }
                Encoding::Encoded => {
                    assert!(matches!(frame, Some(Err(Error::Upstream))), "{frame:?}");
                }
            }

            assert!(handle.is_dropped(), "{encoding:?}");
            assert_eq!(
                seen(&at_drop),
                Some(Health::Probation),
                "{encoding:?}: the upstream drops before the verdict"
            );
            fixture.assert_failed(&format!("{encoding:?}: upstream error mid-stream"));
            assert_eq!(
                fixture.target.in_flight(),
                1,
                "{encoding:?}: the slot is held"
            );
            drop(relay);
            assert_eq!(fixture.target.in_flight(), 0, "{encoding:?}");
            fixture.assert_failed(&format!("{encoding:?}: one verdict"));
        }
    });
}

#[test]
fn trial_fails_on_sse_idle_timeout_before_reporting() {
    run_bounded(|| async {
        for encoding in [Encoding::Plain, Encoding::Encoded] {
            let fixture = Probation::new().await;
            let metrics = Recorded::new();
            let (upstream, handle) = FakeUpstream::new(std::iter::empty());
            let (upstream, at_drop) = fixture.health_at_drop(upstream);
            let mut relay = streaming_relay(
                upstream,
                encoding,
                Duration::from_secs(5),
                fixture.trial_guards(&metrics),
            );

            let frame = next_frame(&mut relay).await;
            match encoding {
                Encoding::Plain => {
                    assert_eq!(
                        expect_data(frame).as_ref(),
                        SseError::UpstreamTimeout.frame()
                    );
                }
                Encoding::Encoded => {
                    assert!(matches!(frame, Some(Err(Error::Timeout))), "{frame:?}");
                }
            }

            assert!(handle.is_dropped(), "{encoding:?}");
            assert_eq!(
                seen(&at_drop),
                Some(Health::Probation),
                "{encoding:?}: the upstream drops before the verdict"
            );
            fixture.assert_failed(&format!("{encoding:?}: inter_token_idle expired"));
            drop(relay);
            assert_eq!(metrics.requests(Outcome::IdleTimeout), 1);
        }
    });
}

// The upstream is dropped (reset) first, then the verdict is given, and only then is the slot
// freed; before the head (the hold) and after it (the relay) alike.
#[test]
fn failed_trial_resets_the_upstream_before_the_verdict() {
    run_bounded(|| async {
        let fixture = Probation::new().await;
        let metrics = Recorded::new();
        let (upstream, _handle) =
            FakeUpstream::new([ready_data(b""), FakeStep::Ready(FakeItem::Error)]);
        let (upstream, at_drop) = fixture.health_at_drop(upstream);
        let held = start_status(
            StatusCode::OK,
            upstream,
            TOTAL,
            fixture.trial_guards(&metrics),
        );
        let mut relay = prime_ok(held).await;
        assert_data(&mut relay, b"").await;
        assert_eq!(expect_err(&mut relay).await, Error::Upstream);
        assert_eq!(
            seen(&at_drop),
            Some(Health::Probation),
            "relay: no verdict before the upstream is gone"
        );
        fixture.assert_failed("relay: the verdict follows in the same poll");
        drop(relay);

        let fixture = Probation::new().await;
        let (upstream, _handle) = FakeUpstream::new([FakeStep::Ready(FakeItem::Error)]);
        let (upstream, at_drop) = fixture.health_at_drop(upstream);
        let held = start_sse_trial(upstream, fixture.trial_guards(&metrics));
        let (error, timer) = prime_err(held).await;
        assert_eq!(error, Error::Upstream);
        assert_eq!(
            seen(&at_drop),
            Some(Health::Probation),
            "hold: no verdict before the upstream is gone"
        );
        fixture.assert_failed("hold: the verdict precedes the error reply");
        assert_eq!(
            fixture.target.in_flight(),
            0,
            "hold: the slot is freed last"
        );
        drop(timer);
    });
}

// After a failure past the head the slot stays in the body until hyper drops it, which it does in
// the same poll; the timer records last, with the slot already free.
#[test]
fn failed_trial_holds_its_slot_until_the_body_drops() {
    run_bounded(|| async {
        // A non-SSE body yields the error itself.
        let fixture = Probation::new().await;
        let metrics = Recorded::new();
        let record = watch_record(&metrics, &fixture.target);
        let (upstream, _handle) = FakeUpstream::new([FakeStep::Ready(FakeItem::Error)]);
        let held = start_status(
            StatusCode::OK,
            upstream,
            TOTAL,
            fixture.trial_guards(&metrics),
        );
        let mut relay = prime_ok(held).await;
        assert_eq!(expect_err(&mut relay).await, Error::Upstream);
        fixture.assert_failed("relay error");
        assert_eq!(fixture.target.in_flight(), 1, "held until the body drops");
        assert_eq!(held_at_record(&record), None, "not recorded yet");
        drop(relay);
        assert_eq!(fixture.target.in_flight(), 0);
        assert_eq!(held_at_record(&record), Some(HeldAtRecord::NONE));

        // An SSE body yields the error frame, which already ends it.
        let fixture = Probation::new().await;
        let metrics = Recorded::new();
        let record = watch_record(&metrics, &fixture.target);
        let (upstream, _handle) = FakeUpstream::new(std::iter::empty());
        let mut relay = streaming_relay(
            upstream,
            Encoding::Plain,
            Duration::from_secs(5),
            fixture.trial_guards(&metrics),
        );
        assert_data(&mut relay, SseError::UpstreamTimeout.frame()).await;
        assert!(relay.is_end_stream(), "the error frame is the last");
        fixture.assert_failed("SSE error frame");
        assert_eq!(fixture.target.in_flight(), 1, "held until the body drops");
        assert_eq!(held_at_record(&record), None, "not recorded yet");
        drop(relay);
        assert_eq!(fixture.target.in_flight(), 0);
        assert_eq!(held_at_record(&record), Some(HeldAtRecord::NONE));
    });
}
