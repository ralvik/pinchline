//! Non-SSE and unary relays: total deadline, size hint and release order on drop.

use http_body::Body as _;

use super::*;
use crate::stream::ProxyBody;

#[test]
fn non_sse_forwards_size_hint_and_resets_sleep_to_total_deadline() {
    run_bounded(|| async {
        let metrics = Recorded::new();
        let (upstream, handle) = FakeUpstream::new([ready_data(b"part1")]);
        let upstream = upstream.with_size_hint(SizeHint::with_exact(42));
        // `head` (1 s) differs from `total` (5 s): `start` must reset the sleep to `total`.
        let held = start_json(
            upstream,
            Duration::from_secs(1),
            Duration::from_secs(5),
            &metrics,
        );

        let mut relay = prime_ok(held).await;
        assert_eq!(relay.size_hint().exact(), Some(42));
        tokio::time::advance(Duration::from_secs(2)).await;
        assert_data(&mut relay, b"part1").await;
        assert_eq!(expect_err(&mut relay).await, Error::Timeout);
        assert!(handle.is_dropped());
        assert!(!handle.is_clean());
        assert!(relay.is_end_stream());
        assert_eq!(relay.size_hint().exact(), Some(0));
        assert_end(&mut relay).await;

        drop(relay);
        assert_eq!(metrics.requests(Outcome::TotalTimeout), 1);
        assert_eq!(metrics.response_bytes(), 5);
    });
}

/// A non-SSE `200` under `total`, relayed on the caller's guards.
fn start_json_guarded(
    upstream: FakeUpstream,
    total: Duration,
    guards: Guards,
) -> HeldBody<FakeUpstream> {
    let dispatch_at = Instant::now();
    HeldBody::start(
        &mut json_parts(),
        upstream,
        sleep_until(dispatch_at + total),
        BodyPlan::Standard {
            dispatch_at,
            total: dispatch_at + total,
            idle: Duration::from_secs(1),
        },
        guards,
        crate::stream::tests::stop::never_stop(),
    )
}

// A chunk that is not the last frame and is ready at or after the absolute deadline
// is discarded, and the response is aborted as `total_timeout`: the late chunk is neither relayed
// nor counted, the upstream is reset in the same poll, the slot is free once the body drops, and
// the engine, which was not slow, gets no failure.
#[test]
fn non_sse_ready_chunk_past_total_deadline_stops_without_verdict() {
    run_bounded(|| async {
        let metrics = Recorded::new();
        let pool = test_pool();
        let (guards, engine) = slot_guards(&metrics, &pool);
        let (upstream, handle) =
            FakeUpstream::new([ready_data(b"c1"), ready_data(b"c2"), ready_data(b"c3")]);
        let held = start_json_guarded(upstream, Duration::from_secs(2), guards);

        let mut relay = prime_ok(held).await;
        assert_data(&mut relay, b"c1").await;
        // One millisecond before the deadline a ready chunk is still relayed.
        tokio::time::advance(Duration::from_millis(1_999)).await;
        assert_data(&mut relay, b"c2").await;
        // Exactly at the deadline it is not.
        tokio::time::advance(Duration::from_millis(1)).await;
        assert_eq!(expect_err(&mut relay).await, Error::Timeout);
        assert!(handle.is_dropped(), "the upstream is reset in that poll");
        assert!(!handle.is_clean());
        assert!(relay.is_end_stream());
        assert_end(&mut relay).await;

        let seen = watch_record(&metrics, &engine);
        drop(relay);
        assert_eq!(held_at_record(&seen), Some(HeldAtRecord::NONE));
        assert_eq!(engine.in_flight(), 0);
        assert_eq!(metrics.requests(Outcome::TotalTimeout), 1);
        assert_eq!(metrics.requests(Outcome::Completed), 0);
        assert_eq!(
            metrics.response_bytes(),
            4,
            "c1 and c2 are counted, the discarded c3 is not"
        );
    });
}

// A light request is cut the same way at its 10 s limit: the unit is free once the body
// drops, and the outcome is `total_timeout` with the late chunk neither relayed nor counted.
#[test]
fn light_ready_chunk_past_light_limit_stops_and_frees_the_unit() {
    run_bounded(|| async {
        let metrics = Recorded::new();
        let pool = test_pool();
        let (guards, engine) = light_guards(&metrics, &pool);
        let (upstream, handle) = FakeUpstream::new([ready_data(b"c1"), ready_data(b"c2")]);
        let held = start_unary_light(upstream, guards);

        let mut relay = prime_ok(held).await;
        assert_data(&mut relay, b"c1").await;
        assert_eq!(engine.light_in_flight(), 1);
        tokio::time::advance(Duration::from_secs(11)).await;
        assert_eq!(expect_err(&mut relay).await, Error::Timeout);
        assert!(handle.is_dropped(), "the upstream is reset in that poll");
        assert!(!handle.is_clean());
        assert_end(&mut relay).await;

        let seen = watch_record(&metrics, &engine);
        drop(relay);
        assert_eq!(held_at_record(&seen), Some(HeldAtRecord::NONE));
        assert_eq!(engine.light_in_flight(), 0, "the light unit is free");
        assert_eq!(engine.in_flight(), 0);
        assert_eq!(metrics.requests(Outcome::TotalTimeout), 1);
        assert_eq!(metrics.response_bytes(), 2, "only c1 is counted");
    });
}

#[test]
fn non_sse_final_chunk_completes_cleanly_past_total_deadline() {
    run_bounded(|| async {
        let metrics = Recorded::new();
        let (upstream, handle) = FakeUpstream::new([ready_final_data(b"final")]);
        let held = start_json(
            upstream,
            Duration::from_secs(2),
            Duration::from_secs(2),
            &metrics,
        );

        let mut relay = prime_ok(held).await;
        tokio::time::advance(Duration::from_secs(5)).await;
        assert_data(&mut relay, b"final").await;
        assert!(handle.is_clean());
        assert!(handle.is_dropped());
        assert!(relay.is_end_stream());

        drop(relay);
        assert_eq!(metrics.requests(Outcome::Completed), 1);
        assert_eq!(metrics.response_bytes(), 5);
    });
}

#[test]
fn non_sse_empty_stream_completes_cleanly_on_start() {
    run_bounded(|| async {
        let metrics = Recorded::new();
        let (upstream, handle) = FakeUpstream::empty();
        let held = start_json(
            upstream,
            Duration::from_secs(5),
            Duration::from_secs(5),
            &metrics,
        );

        assert!(handle.is_clean());
        assert!(handle.is_dropped());
        let mut relay = prime_ok(held).await;
        assert!(relay.is_end_stream());
        assert_end(&mut relay).await;

        drop(relay);
        assert_eq!(metrics.requests(Outcome::Completed), 1);
        assert_eq!(metrics.response_bytes(), 0);
    });
}

#[test]
fn unary_plan_treats_sse_head_as_non_sse() {
    run_bounded(|| async {
        let metrics = Recorded::new();
        let pool = test_pool();
        let (guards, engine) = light_guards(&metrics, &pool);
        assert_eq!(engine.light_in_flight(), 1);

        let mut parts = sse_parts_with(CONTENT_LENGTH, "123");
        let (upstream, handle) =
            FakeUpstream::new([ready_data(b": ping\n\n"), FakeStep::Ready(FakeItem::Error)]);
        let total = Instant::now() + Duration::from_secs(10);
        let held = HeldBody::start(
            &mut parts,
            upstream,
            sleep_until(total),
            BodyPlan::Unary { total },
            guards,
            crate::stream::tests::stop::never_stop(),
        );

        assert_eq!(
            parts.headers.get(CONTENT_LENGTH),
            Some(&HeaderValue::from_static("123")),
            "unary plan must preserve Content-Length"
        );
        let mut relay = prime_ok(held).await;
        assert_eq!(handle.polls(), 0, "prime must be a no-op for unary plans");
        assert_eq!(metrics.ttft().count(), 0);

        assert_data(&mut relay, b": ping\n\n").await;
        assert_eq!(expect_err(&mut relay).await, Error::Upstream);
        assert!(handle.is_dropped());
        assert!(!handle.is_clean());
        assert_eq!(
            engine.light_in_flight(),
            1,
            "light guard stays held until the body drops"
        );

        drop(relay);
        assert_eq!(engine.light_in_flight(), 0);
        assert_eq!(engine.in_flight(), 0, "a light request never holds a slot");
        assert_eq!(metrics.requests(Outcome::UpstreamError), 1);
        assert_eq!(metrics.ttft().count(), 0);
        assert_eq!(metrics.response_bytes(), to_u64(b": ping\n\n".len()));
    });
}

#[test]
fn drop_flushes_response_bytes_once_and_respects_release_order() {
    run_bounded(|| async {
        let metrics = Recorded::new();
        let pool = test_pool();
        let hook_ran = Arc::new(AtomicBool::new(false));
        let (guards, engine) = light_guards(&metrics, &pool);

        let hook_metrics = metrics.clone();
        let hook_upstream = Arc::clone(&engine);
        let hook_flag = Arc::clone(&hook_ran);
        let (upstream, _handle) = FakeUpstream::new([ready_data(b"hello "), ready_data(b"world")]);
        let upstream = upstream.with_on_drop(move || {
            // Upstream drops first while the light unit remains held and bytes have not flushed.
            assert_eq!(hook_upstream.light_in_flight(), 1);
            assert_eq!(hook_metrics.response_bytes(), 0);
            assert_eq!(hook_metrics.requests(Outcome::ClientAborted), 0);
            hook_flag.store(true, Ordering::SeqCst);
        });

        let held = start_unary_light(upstream, guards);
        let mut relay = prime_ok(held).await;
        assert_data(&mut relay, b"hello ").await;
        assert_data(&mut relay, b"world").await;
        assert_eq!(
            metrics.response_bytes(),
            0,
            "response bytes must not flush during streaming"
        );

        drop(relay);
        assert!(hook_ran.load(Ordering::SeqCst));
        assert_eq!(engine.light_in_flight(), 0);
        assert_eq!(metrics.response_bytes(), 11);
        assert_eq!(metrics.requests(Outcome::ClientAborted), 1);
    });
}

// The guards drop the claim before the timer, so the outcome is recorded with every slot already
// free. Fails if `timer` moves above `claim` in `Guards`.
#[test]
fn relay_drop_records_the_outcome_after_every_slot_is_free() {
    run_bounded(|| async {
        let metrics = Recorded::new();
        let pool = test_pool();
        let (guards, engine) = light_guards(&metrics, &pool);
        let (upstream, handle) = FakeUpstream::new([ready_data(b"hello "), ready_data(b"world")]);
        let held = start_unary_light(upstream, guards);
        let mut relay = prime_ok(held).await;
        assert_data(&mut relay, b"hello ").await;
        let seen = watch_record(&metrics, &engine);

        drop(relay);

        assert!(handle.is_dropped());
        assert_eq!(held_at_record(&seen), Some(HeldAtRecord::NONE));
        assert_eq!(metrics.requests(Outcome::ClientAborted), 1);
    });
}

// The same release order with a `Slot`, the claim of every routed request: the slot is free, and
// its waiter woken, before the timer records.
#[test]
fn relay_drop_records_the_outcome_after_the_slot_is_free() {
    run_bounded(|| async {
        let metrics = Recorded::new();
        let pool = test_pool();
        let (guards, engine) = slot_guards(&metrics, &pool);
        let (upstream, handle) = FakeUpstream::new([ready_data(b"hello "), ready_data(b"world")]);
        let dispatch_at = Instant::now();
        let held = HeldBody::start(
            &mut json_parts(),
            upstream,
            sleep_until(dispatch_at + Duration::from_secs(5)),
            BodyPlan::Standard {
                dispatch_at,
                total: dispatch_at + Duration::from_secs(5),
                idle: Duration::from_secs(1),
            },
            guards,
            crate::stream::tests::stop::never_stop(),
        );
        let mut relay = prime_ok(held).await;
        assert_data(&mut relay, b"hello ").await;
        assert_eq!(engine.in_flight(), 1, "the slot is held while the body is");
        let seen = watch_record(&metrics, &engine);

        drop(relay);

        assert!(handle.is_dropped());
        assert_eq!(held_at_record(&seen), Some(HeldAtRecord::NONE));
        assert_eq!(engine.in_flight(), 0);
        assert_eq!(metrics.requests(Outcome::ClientAborted), 1);
    });
}

// The clean end drops the upstream in the poll that reports it, so the slot and the connection are
// released before the body is dropped by the server.
#[test]
fn non_sse_eof_drops_clean_upstream_in_the_same_poll() {
    run_bounded(|| async {
        let metrics = Recorded::new();
        let (upstream, handle) =
            FakeUpstream::new([ready_data(b"part"), FakeStep::Ready(FakeItem::Eof)]);
        let held = start_json(
            upstream,
            Duration::from_secs(5),
            Duration::from_secs(5),
            &metrics,
        );

        let mut relay = prime_ok(held).await;
        assert_data(&mut relay, b"part").await;
        assert!(!handle.is_dropped());
        assert_end(&mut relay).await;
        assert!(handle.is_clean());
        assert!(handle.is_dropped());
        assert!(relay.is_end_stream());
        drop(relay);
        assert_eq!(metrics.requests(Outcome::Completed), 1);
    });
}

#[test]
fn non_sse_chunked_trailers_complete_without_end_stream() {
    run_bounded(|| async {
        let metrics = Recorded::new();
        let mut trailers = HeaderMap::new();
        trailers.insert("x-checksum", HeaderValue::from_static("abc"));
        let (upstream, handle) = FakeUpstream::new([
            ready_data(b"body"),
            FakeStep::Ready(FakeItem::ChunkedTrailers(trailers.clone())),
        ]);
        let held = start_json(
            upstream,
            Duration::from_secs(1),
            Duration::from_secs(5),
            &metrics,
        );

        let mut relay = prime_ok(held).await;
        assert_data(&mut relay, b"body").await;
        assert!(!handle.is_dropped());

        let frame = next_frame(&mut relay)
            .await
            .expect("trailers frame is relayed")
            .expect("trailers frame is not an error");
        assert_eq!(frame.trailers_ref(), Some(&trailers));
        assert!(handle.is_clean());
        assert!(handle.is_dropped());
        assert!(relay.is_end_stream());

        drop(relay);
        assert_eq!(metrics.requests(Outcome::Completed), 1);
        assert_eq!(metrics.response_bytes(), 4);
    });
}

// A reply of the proxy is one data frame and then the end. hyper stops reading at the
// `Content-Length` and would never notice a body that repeats itself; another reader of the
// `http_body` contract would read it forever.
#[test]
fn a_fixed_reply_is_one_frame_then_the_end() {
    run_bounded(|| async {
        let metrics = Metrics::new();
        let timer = RequestTimer::start(&metrics, &StallMark::new());
        let mut body = pin!(ProxyBody::fixed(Bytes::from_static(b"reply"), timer));
        assert_eq!(body.size_hint().exact(), Some(5));
        assert!(!body.is_end_stream());

        let first = poll_fn(|cx| body.as_mut().poll_frame(cx))
            .await
            .expect("one data frame")
            .expect("a fixed reply never fails");
        assert_eq!(first.data_ref().map(Bytes::as_ref), Some(&b"reply"[..]));
        assert!(body.is_end_stream());
        assert!(poll_fn(|cx| body.as_mut().poll_frame(cx)).await.is_none());
    });
}
