//! Requests that leave the probation as it was: an empty 2xx, keep-alives, a `4xx`, a client that
//! leaves, a light request, a `501`.

use super::*;

// A 2xx that ends cleanly with no body bytes is no evidence of generation: the trial gets no
// verdict, its token goes back, and the upstream stays in probation.
#[test]
fn trial_gets_no_verdict_on_clean_end_of_empty_2xx() {
    run_bounded(|| async {
        for status in [StatusCode::OK, StatusCode::NO_CONTENT] {
            let fixture = Probation::new().await;
            let metrics = Recorded::new();
            let (upstream, handle) = FakeUpstream::empty();
            let held = start_status(status, upstream, TOTAL, fixture.trial_guards(&metrics));

            // hyper never polls a body already at its end, so the end is seen at the head.
            assert!(handle.is_clean() && handle.is_dropped(), "{status}");
            assert_eq!(
                fixture.target.state(),
                Health::Probation,
                "{status}: an empty body is no progress"
            );
            let relay = prime_ok(held).await;
            drop(relay);
            fixture.assert_probation_intact(&format!("{status} empty at the head"));
        }
    });
}

#[test]
fn trial_gets_no_verdict_on_empty_chunked_2xx() {
    run_bounded(|| async {
        // Chunked with no data: the end comes as `Ready(None)`, or as one empty final frame.
        let endings: [(&str, FakeStep); 2] = [
            ("end of stream", FakeStep::Ready(FakeItem::Eof)),
            ("empty final frame", ready_final_data(b"")),
        ];
        for (what, ending) in endings {
            let fixture = Probation::new().await;
            let metrics = Recorded::new();
            let (upstream, handle) = FakeUpstream::new([ending]);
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
                "{what}: not ended at the head, no verdict yet"
            );
            match next_frame(&mut relay).await {
                None => {}
                Some(Ok(frame)) => assert_eq!(
                    frame.into_data().expect("a data frame").as_ref(),
                    b"",
                    "{what}"
                ),
                Some(Err(error)) => panic!("{what}: a clean end, got {error:?}"),
            }
            assert!(handle.is_clean(), "{what}: a clean end");
            assert_eq!(
                fixture.target.state(),
                Health::Probation,
                "{what}: no body byte, no progress"
            );
            drop(relay);
            fixture.assert_probation_intact(what);
        }
    });
}

// Keep-alive comments come from the HTTP thread, not from generation.
#[test]
fn keep_alive_chunk_is_not_progress() {
    run_bounded(|| async {
        let fixture = Probation::new().await;
        let metrics = Recorded::new();
        let (upstream, _handle) = FakeUpstream::new([
            ready_data(b": ping\n\n"),
            ready_data(b":"),
            ready_data(b"\n\n"),
            delayed_data(Duration::from_millis(500), b"data: a\n\n"),
        ]);
        let held = start_sse_trial(upstream, fixture.trial_guards(&metrics));

        let mut priming = pin!(held.prime());
        assert!(
            poll_once(priming.as_mut()).is_pending(),
            "only keep-alive chunks so far"
        );
        assert_eq!(
            fixture.target.state(),
            Health::Probation,
            "discarded keep-alive chunks are no progress"
        );
        assert!(!fixture.trial_is_free(), "the trial is still running");

        let relay = tokio::time::timeout(AWAIT_BOUND, priming)
            .await
            .expect("the hold ends on the data chunk")
            .expect("the data chunk releases the hold");
        fixture.assert_passed("the data chunk after the pings passes");
        drop(relay);
    });
}

// An engine answering every request with a `4xx` is no evidence either way.
#[test]
fn trial_4xx_leaves_probation_intact() {
    run_bounded(|| async {
        let fixture = Probation::new().await;
        let metrics = Recorded::new();
        let (upstream, handle) =
            FakeUpstream::new([ready_final_data(b"{\"error\":{\"code\":\"not_found\"}}")]);
        let held = start_status(
            StatusCode::NOT_FOUND,
            upstream,
            TOTAL,
            fixture.trial_guards(&metrics),
        );

        let mut relay = prime_ok(held).await;
        assert_data(&mut relay, b"{\"error\":{\"code\":\"not_found\"}}").await;
        assert!(handle.is_clean() && handle.is_dropped());
        assert_eq!(
            fixture.target.state(),
            Health::Probation,
            "the body of a 4xx is no progress"
        );
        drop(relay);
        fixture.assert_probation_intact("a completed 4xx gives no verdict");
    });
}

// A client that leaves gives no verdict; the token goes back and the upstream stays in probation,
// in the header hold and mid-body alike.
#[test]
fn client_drop_leaves_probation_intact() {
    run_bounded(|| async {
        let fixture = Probation::new().await;
        let metrics = Recorded::new();
        let (upstream, handle) = FakeUpstream::new([ready_data(b": ping\n\n")]);
        let held = start_sse_trial(upstream, fixture.trial_guards(&metrics));
        let mut priming = Box::pin(held.prime());
        assert!(poll_once(priming.as_mut()).is_pending());
        drop(priming);
        assert!(handle.is_dropped());
        fixture.assert_probation_intact("a client gone during the header hold");

        let fixture = Probation::new().await;
        let (upstream, handle) = FakeUpstream::new(std::iter::empty());
        let held = start_status(
            StatusCode::OK,
            upstream,
            TOTAL,
            fixture.trial_guards(&metrics),
        );
        let mut relay = prime_ok(held).await;
        assert!(poll_once_relay(&mut relay).is_pending());
        drop(relay);
        assert!(handle.is_dropped());
        fixture.assert_probation_intact("a client gone before the first chunk of a 2xx");
    });
}

// Light requests never report, whatever their response, even on an upstream in probation (a
// single-upstream pool is fail-static, so a light request can land on it).
#[test]
fn light_claim_never_reports() {
    run_bounded(|| async {
        let pool = no_queue_pool("\"http://127.0.0.1:8001\"", 4);
        let only = Arc::clone(&pool.upstreams()[0]);
        eject_through_slots(&pool, &only);
        tokio::time::advance(COOLDOWN).await;
        let metrics = Recorded::new();

        let (guards, engine) = light_guards(&metrics, &pool);
        assert!(Arc::ptr_eq(&engine, &only));
        assert_eq!(only.state(), Health::Probation, "the light pick promotes");
        let (upstream, _handle) = FakeUpstream::new([ready_final_data(b"{\"data\":[]}")]);
        let mut relay = prime_ok(start_unary_light(upstream, guards)).await;
        assert_data(&mut relay, b"{\"data\":[]}").await;
        drop(relay);
        assert_eq!(
            only.state(),
            Health::Probation,
            "a light 2xx is no progress"
        );

        let (guards, _) = light_guards(&metrics, &pool);
        let (upstream, _handle) = FakeUpstream::new([FakeStep::Ready(FakeItem::Error)]);
        let mut relay = prime_ok(start_unary_light(upstream, guards)).await;
        assert_eq!(expect_err(&mut relay).await, Error::Upstream);
        drop(relay);

        let (guards, _) = light_guards(&metrics, &pool);
        let mut parts = parts_with(StatusCode::SERVICE_UNAVAILABLE, &[b"application/json"]);
        let (upstream, _handle) = FakeUpstream::new([ready_final_data(b"{}")]);
        let total = Instant::now() + Duration::from_secs(10);
        let held = HeldBody::start(
            &mut parts,
            upstream,
            sleep_until(total),
            BodyPlan::Unary { total },
            guards,
            crate::stream::tests::stop::never_stop(),
        );
        let mut relay = prime_ok(held).await;
        assert_data(&mut relay, b"{}").await;
        drop(relay);

        assert_eq!(
            only.state(),
            Health::Probation,
            "a light failure is no verdict"
        );
        assert_eq!(only.ejections(Reason::Trial), 0);
        assert_eq!(only.light_in_flight(), 0);
    });
}

// A 501 says the engine does not offer the API. On a trial it is no verdict, its body is no
// progress, and on a Healthy upstream it is no failure however often it comes.
#[test]
fn a_501_is_neither_progress_nor_a_failure() {
    run_bounded(|| async {
        let metrics = Recorded::new();

        // A trial: no verdict at the head, none at the end, and the token goes back.
        let fixture = Probation::new().await;
        let (upstream, _handle) = FakeUpstream::new([
            ready_data(b"{\"error\":"),
            ready_final_data(b"\"unsupported\"}"),
        ]);
        let held = start_status(
            StatusCode::NOT_IMPLEMENTED,
            upstream,
            TOTAL,
            fixture.trial_guards(&metrics),
        );
        assert_eq!(
            fixture.target.state(),
            Health::Probation,
            "no verdict at the head"
        );
        let mut relay = prime_ok(held).await;
        assert_data(&mut relay, b"{\"error\":").await;
        assert_data(&mut relay, b"\"unsupported\"}").await;
        assert_eq!(
            fixture.target.state(),
            Health::Probation,
            "the body of a 501 is no progress"
        );
        drop(relay);
        fixture.assert_probation_intact("a 501 gives the trial no verdict");

        // Healthy, no progress ever: three failures would eject, five 501s must not.
        let pool = no_queue_pool("\"http://127.0.0.1:8001\"", 4);
        let only = Arc::clone(&pool.upstreams()[0]);
        for _ in 0..5 {
            let (guards, _) = slot_guards(&metrics, &pool);
            relay_whole(StatusCode::NOT_IMPLEMENTED, b"{}", guards).await;
        }
        assert_eq!(only.state(), Health::Healthy, "a 501 is no failure");
        assert_eq!(only.ejections(Reason::NoProgress), 0);
        // The control: a 500 on the same upstream is one.
        for _ in 0..3 {
            let (guards, _) = slot_guards(&metrics, &pool);
            relay_whole(StatusCode::INTERNAL_SERVER_ERROR, b"{}", guards).await;
        }
        assert_eq!(
            only.state(),
            Health::Ejected,
            "three 500s with no progress eject"
        );
        assert_eq!(only.ejections(Reason::NoProgress), 1);

        // Not progress: an Ejected upstream stays so under a 501, and a 200 restores it.
        let (guards, _) = slot_guards(&metrics, &pool);
        relay_whole(StatusCode::NOT_IMPLEMENTED, b"{\"error\":1}", guards).await;
        assert_eq!(
            only.state(),
            Health::Ejected,
            "the 501 body restores nothing"
        );
        let (guards, _) = slot_guards(&metrics, &pool);
        relay_whole(StatusCode::OK, b"{\"id\":1}", guards).await;
        assert_eq!(only.state(), Health::Healthy, "a 200 body does");
    });
}

// A 2xx with no body byte, at the head or at a clean chunked end, is no evidence that the engine
// generates, for any slot and not only for a trial.
#[test]
fn an_empty_2xx_is_not_progress() {
    run_bounded(|| async {
        let metrics = Recorded::new();
        let pool = no_queue_pool("\"http://127.0.0.1:8001\"", 4);
        let only = Arc::clone(&pool.upstreams()[0]);
        eject_through_slots(&pool, &only);

        for status in [StatusCode::OK, StatusCode::NO_CONTENT] {
            let (guards, _) = slot_guards(&metrics, &pool);
            let (upstream, handle) = FakeUpstream::empty();
            let held = start_status(status, upstream, TOTAL, guards);
            assert!(handle.is_clean(), "{status}: ends at the head");
            drop(prime_ok(held).await);
            assert_eq!(only.state(), Health::Ejected, "{status}: empty at the head");
        }
        let endings: [(&str, FakeStep); 2] = [
            ("end of stream", FakeStep::Ready(FakeItem::Eof)),
            ("empty final frame", ready_final_data(b"")),
        ];
        for (what, ending) in endings {
            let (guards, _) = slot_guards(&metrics, &pool);
            let (upstream, _handle) = FakeUpstream::new([ending]);
            let mut relay = prime_ok(start_status(StatusCode::OK, upstream, TOTAL, guards)).await;
            let _ = next_frame(&mut relay).await;
            drop(relay);
            assert_eq!(
                only.state(),
                Health::Ejected,
                "{what}: an empty chunked 2xx"
            );
        }

        let (guards, _) = slot_guards(&metrics, &pool);
        relay_whole(StatusCode::OK, b"{\"id\":1}", guards).await;
        assert_eq!(
            only.state(),
            Health::Healthy,
            "the first body byte is progress"
        );
    });
}

// A `4xx` trial whose next chunk is ready past `request_total` is cut with no verdict:
// the cap is the client being behind, not the engine failing, so the token goes back and the
// upstream stays in probation.
#[test]
fn a_4xx_trial_cut_by_the_total_cap_keeps_its_probation() {
    run_bounded(|| async {
        let fixture = Probation::new().await;
        let metrics = Recorded::new();
        let (upstream, handle) =
            FakeUpstream::new([ready_data(b"{\"error\":"), ready_data(b"\"not found\"}")]);
        let held = start_status(
            StatusCode::NOT_FOUND,
            upstream,
            Duration::from_secs(2),
            fixture.trial_guards(&metrics),
        );

        let mut relay = prime_ok(held).await;
        assert_data(&mut relay, b"{\"error\":").await;
        tokio::time::advance(Duration::from_secs(5)).await;
        assert_eq!(expect_err(&mut relay).await, Error::Timeout);

        assert!(handle.is_dropped() && !handle.is_clean());
        assert_eq!(
            fixture.target.state(),
            Health::Probation,
            "the cut gives no verdict in its poll"
        );
        drop(relay);
        fixture.assert_probation_intact("a 4xx cut by the total cap gives no verdict");
        assert_eq!(metrics.requests(Outcome::TotalTimeout), 1);
    });
}

// The same holds for a `2xx` trial whose first chunk is already past the deadline when it
// is ready: the chunk is discarded before it can count as progress, so the trial neither passes
// nor fails.
#[test]
fn a_2xx_trial_whose_first_chunk_is_past_the_total_cap_keeps_its_probation() {
    run_bounded(|| async {
        let fixture = Probation::new().await;
        let metrics = Recorded::new();
        let (upstream, handle) = FakeUpstream::new([ready_data(b"{\"id\":1")]);
        let held = start_status(
            StatusCode::OK,
            upstream,
            Duration::from_secs(2),
            fixture.trial_guards(&metrics),
        );

        let mut relay = prime_ok(held).await;
        tokio::time::advance(Duration::from_secs(5)).await;
        assert_eq!(expect_err(&mut relay).await, Error::Timeout);

        assert!(handle.is_dropped() && !handle.is_clean());
        drop(relay);
        fixture.assert_probation_intact("a late first chunk is no progress");
        assert_eq!(metrics.response_bytes(), 0, "the late chunk is not counted");
    });
}

// Three cuts by the total cap on a Healthy upstream that has never made progress
// eject nothing, since the cap is no upstream failure. Control: the same three requests with an
// upstream that has no chunk ready at the deadline are failures and do eject.
#[test]
fn total_cap_on_a_ready_chunk_records_no_failure() {
    run_bounded(|| async {
        let metrics = Recorded::new();
        let pool = no_queue_pool("\"http://127.0.0.1:8001\"", 4);
        let only = Arc::clone(&pool.upstreams()[0]);
        for round in 0..3 {
            let (guards, _) = slot_guards(&metrics, &pool);
            let (upstream, _handle) = FakeUpstream::new([ready_data(b"late")]);
            let mut relay = prime_ok(start_status(
                StatusCode::OK,
                upstream,
                Duration::from_secs(1),
                guards,
            ))
            .await;
            // Past the deadline and past the 3 s of silence an ejection asks for.
            tokio::time::advance(Duration::from_secs(3)).await;
            assert_eq!(
                expect_err(&mut relay).await,
                Error::Timeout,
                "round {round}"
            );
            drop(relay);
        }
        assert_eq!(only.state(), Health::Healthy, "three cuts eject nothing");
        assert_eq!(only.ejections(Reason::NoProgress), 0);
        assert_eq!(metrics.requests(Outcome::TotalTimeout), 3);

        let pool = no_queue_pool("\"http://127.0.0.1:8001\"", 4);
        let only = Arc::clone(&pool.upstreams()[0]);
        for _ in 0..3 {
            let (guards, _) = slot_guards(&metrics, &pool);
            let (upstream, _handle) = FakeUpstream::new(std::iter::empty());
            let mut relay = prime_ok(start_status(
                StatusCode::OK,
                upstream,
                Duration::from_secs(1),
                guards,
            ))
            .await;
            assert_eq!(expect_err(&mut relay).await, Error::Timeout);
            drop(relay);
        }
        assert_eq!(
            only.state(),
            Health::Ejected,
            "control: an expiry with no chunk ready is a failure"
        );
        assert_eq!(only.ejections(Reason::NoProgress), 1);
    });
}

/// A non-SSE `200` under a 30 s total, with the caller's guards and stop.
fn start_ok_with_stop(
    upstream: FakeUpstream,
    guards: Guards,
    stop: crate::state::Stop,
) -> HeldBody<FakeUpstream> {
    let dispatch_at = Instant::now();
    HeldBody::start(
        &mut parts_with(StatusCode::OK, &[b"application/json"]),
        upstream,
        sleep_until(dispatch_at + TOTAL),
        BodyPlan::Standard {
            dispatch_at,
            total: dispatch_at + TOTAL,
            idle: Duration::from_secs(1),
        },
        guards,
        stop,
    )
}

// The forced stop of the drain gives no verdict. A trial cut in its body or in
// the SSE hold gives its token back and stays in probation, and a Healthy upstream that has never
// made progress is not ejected however many requests the stop cuts.
#[test]
fn forced_stop_records_no_failure_and_releases_trial() {
    run_bounded(|| async {
        let metrics = Recorded::new();

        // A non-SSE trial, cut in its body.
        let fixture = Probation::new().await;
        let (shared, stop) = crate::stream::tests::stop::stop_pair();
        let (upstream, handle) = FakeUpstream::new(std::iter::empty());
        let held = start_ok_with_stop(upstream, fixture.trial_guards(&metrics), stop);
        let mut relay = prime_ok(held).await;
        assert!(poll_once_relay(&mut relay).is_pending());
        shared.announce_stopping();
        assert_eq!(expect_err(&mut relay).await, Error::Shutdown);
        assert!(handle.is_dropped() && !handle.is_clean());
        assert_eq!(
            fixture.target.state(),
            Health::Probation,
            "the stop gives no verdict in its poll"
        );
        drop(relay);
        fixture.assert_probation_intact("a trial cut by the forced stop");

        // An SSE trial, cut in the header hold.
        let fixture = Probation::new().await;
        let (shared, stop) = crate::stream::tests::stop::stop_pair();
        let (upstream, handle) = FakeUpstream::new([ready_data(b": ping\n\n")]);
        let held = HeldBody::start(
            &mut sse_parts(),
            upstream,
            sleep_until(Instant::now() + Duration::from_secs(10)),
            BodyPlan::Standard {
                dispatch_at: Instant::now(),
                total: Instant::now() + TOTAL,
                idle: Duration::from_secs(5),
            },
            fixture.trial_guards(&metrics),
            stop,
        );
        let mut priming = pin!(held.prime());
        assert!(poll_once(priming.as_mut()).is_pending());
        shared.announce_stopping();
        let (error, timer) = tokio::time::timeout(AWAIT_BOUND, priming)
            .await
            .expect("the hold ends at the stop")
            .expect_err("a stopped hold gives no body");
        assert_eq!(error, Error::Shutdown);
        assert!(handle.is_dropped() && !handle.is_clean());
        assert_eq!(fixture.target.in_flight(), 0, "the slot is free");
        drop(timer);
        fixture.assert_probation_intact("a trial cut in the hold by the forced stop");

        // A Healthy upstream with no progress ever: five cuts, past the 3 s of silence.
        let pool = no_queue_pool("\"http://127.0.0.1:8001\"", 4);
        let only = Arc::clone(&pool.upstreams()[0]);
        for round in 0..5 {
            let (guards, _) = slot_guards(&metrics, &pool);
            let (shared, stop) = crate::stream::tests::stop::stop_pair();
            let (upstream, _handle) = FakeUpstream::new(std::iter::empty());
            let mut relay = prime_ok(start_ok_with_stop(upstream, guards, stop)).await;
            tokio::time::advance(Duration::from_secs(3)).await;
            shared.announce_stopping();
            assert_eq!(
                expect_err(&mut relay).await,
                Error::Shutdown,
                "round {round}"
            );
            drop(relay);
        }
        assert_eq!(only.state(), Health::Healthy, "the stop is no failure");
        assert_eq!(only.ejections(Reason::NoProgress), 0);
        assert_eq!(only.in_flight(), 0);
    });
}
