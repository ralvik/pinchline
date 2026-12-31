//! SSE streaming through `poll_frame`: idle clock, error frames, and encoded responses.

use super::*;

#[test]
fn sse_streaming_forwards_paced_pings_without_resetting_idle_clock() {
    run_bounded(|| async {
        let metrics = Recorded::new();
        let mut parts = sse_parts();
        let (upstream, handle) = FakeUpstream::new([
            ready_data(b"data: first\n\n"),
            delayed_data(Duration::from_millis(400), b": ping 1\n\n"),
            delayed_data(Duration::from_millis(400), b": ping 2\n\n"),
            delayed_data(Duration::from_millis(400), b": ping 3\n\n"),
        ]);
        let held = start_sse(
            &mut parts,
            upstream,
            Duration::from_secs(10),
            Duration::from_secs(1),
            &metrics,
        );

        let mut relay = prime_ok(held).await;
        assert_data(&mut relay, b"data: first\n\n").await;
        assert_data(&mut relay, b": ping 1\n\n").await;
        assert_data(&mut relay, b": ping 2\n\n").await;
        assert_data(&mut relay, SseError::UpstreamTimeout.frame()).await;
        assert_end(&mut relay).await;
        assert!(handle.is_dropped());
        assert!(!handle.is_clean());

        drop(relay);
        assert_eq!(metrics.requests(Outcome::IdleTimeout), 1);
        assert_eq!(
            metrics.response_bytes(),
            to_u64(
                b"data: first\n\n".len()
                    + b": ping 1\n\n".len()
                    + b": ping 2\n\n".len()
                    + SseError::UpstreamTimeout.frame().len()
            )
        );
    });
}

// A ping split between its `:` and its terminator stays a ping across chunks after the hold, so
// neither half resets the idle clock.
#[test]
fn sse_streaming_split_ping_does_not_reset_idle_clock() {
    run_bounded(|| async {
        let metrics = Recorded::new();
        let mut parts = sse_parts();
        let (upstream, handle) = FakeUpstream::new([
            ready_data(b"data: first\n\n"),
            delayed_data(Duration::from_millis(400), b": pi"),
            delayed_data(Duration::from_millis(400), b"ng\n\n"),
            delayed_data(Duration::from_millis(400), b"data: late\n\n"),
        ]);
        let held = start_sse(
            &mut parts,
            upstream,
            Duration::from_secs(10),
            Duration::from_secs(1),
            &metrics,
        );

        let mut relay = prime_ok(held).await;
        assert_data(&mut relay, b"data: first\n\n").await;
        assert_data(&mut relay, b": pi").await;
        assert_data(&mut relay, b"ng\n\n").await;
        // `late` would arrive at 1200 ms, after the clock that still counts from `first` expired.
        assert_data(&mut relay, SseError::UpstreamTimeout.frame()).await;
        assert_end(&mut relay).await;
        assert!(handle.is_dropped());
        assert!(!handle.is_clean());

        drop(relay);
        assert_eq!(metrics.requests(Outcome::IdleTimeout), 1);
    });
}

// A chunk that continues a data line is data even when it starts with `:`, so it resets the idle
// clock.
#[test]
fn sse_streaming_data_line_continued_by_a_colon_chunk_resets_idle_clock() {
    run_bounded(|| async {
        let metrics = Recorded::new();
        let mut parts = sse_parts();
        let (upstream, handle) = FakeUpstream::new([
            ready_data(b"data: a"),
            delayed_data(Duration::from_millis(700), b":b\n\n"),
            delayed_data(Duration::from_millis(700), b"data: c\n\n"),
            FakeStep::Delay(Duration::from_millis(100), FakeItem::Eof),
        ]);
        let held = start_sse(
            &mut parts,
            upstream,
            Duration::from_secs(10),
            Duration::from_secs(1),
            &metrics,
        );

        let mut relay = prime_ok(held).await;
        assert_data(&mut relay, b"data: a").await;
        // Without the reset at 700 ms the clock would expire at 1000 ms, before `c` at 1400 ms.
        assert_data(&mut relay, b":b\n\n").await;
        assert_data(&mut relay, b"data: c\n\n").await;
        assert_end(&mut relay).await;
        assert!(handle.is_clean());

        drop(relay);
        assert_eq!(metrics.requests(Outcome::Completed), 1);
        assert_eq!(metrics.requests(Outcome::IdleTimeout), 0);
    });
}

// A client that stops reading must never make the proxy accuse the upstream when a ready ping sits
// ahead of ready data in the buffer.
#[test]
fn a_stalled_client_does_not_make_the_proxy_accuse_the_upstream() {
    run_bounded(|| async {
        let head = Duration::from_secs(10);
        let idle = Duration::from_secs(1);
        let metrics = Recorded::new();
        let mut parts = sse_parts();
        let (upstream, _handle) = FakeUpstream::new([
            ready_data(b"data: first\n\n"),
            ready_data(b": ping\n\n"),
            ready_data(b"data: second\n\n"),
        ]);
        let body = start_sse(&mut parts, upstream, head, idle, &metrics);
        let mut relay = prime_ok(body).await;
        assert_data(&mut relay, b"data: first\n\n").await;
        // The client is not reading: nothing polls the body for two idle periods.
        tokio::time::advance(Duration::from_secs(2)).await;
        assert_data(&mut relay, b": ping\n\n").await;
        assert_data(&mut relay, b"data: second\n\n").await;
    });
}

#[test]
fn sse_streaming_discards_empty_chunks_and_yields_past_discard_cap() {
    run_bounded(|| async {
        let first = b"data: hello\n\n";
        let metrics = Recorded::new();
        let mut parts = sse_parts();

        let mut steps = Vec::with_capacity(DISCARD_CAP + 12);
        steps.push(ready_data(first));
        for _ in 0..(DISCARD_CAP + 10) {
            steps.push(ready_data(b""));
        }
        steps.push(ready_final_data(b""));

        let (upstream, handle) = FakeUpstream::new(steps);
        let held = start_sse(
            &mut parts,
            upstream,
            Duration::from_secs(10),
            Duration::from_secs(5),
            &metrics,
        );

        let mut relay = prime_ok(held).await;
        assert_data(&mut relay, first).await;

        let (tally, waker) = WakeCount::waker();
        let mut cx = Context::from_waker(&waker);
        assert!(relay.poll_frame(&mut cx).is_pending());
        assert!(
            tally.get() >= 1,
            "hitting DISCARD_CAP on empty chunks must self-wake"
        );
        assert!(!handle.is_dropped());

        assert_end(&mut relay).await;
        assert!(relay.is_end_stream());
        assert!(handle.is_clean());
        assert!(handle.is_dropped());

        drop(relay);
        assert_eq!(metrics.requests(Outcome::Completed), 1);
        assert_eq!(metrics.response_bytes(), to_u64(first.len()));
    });
}

#[test]
fn sse_streaming_lazy_idle_rearm_survives_many_chunks_past_initial_deadline() {
    run_bounded(|| async {
        let metrics = Recorded::new();
        let dispatch_at = Instant::now();
        let idle = Duration::from_secs(1);
        // 400 ms spacing does not divide 1000 ms, so the initial and re-armed idle timers fire
        // while waiting in `Pending` and must lazily re-arm without false expiry.
        let step = Duration::from_millis(400);
        let count = 13_usize;

        let mut steps = Vec::with_capacity(count + 2);
        steps.push(ready_data(b"data: 0\n\n"));
        for _ in 1..=count {
            steps.push(delayed_data(step, b"data: tick\n\n"));
        }
        steps.push(FakeStep::Ready(FakeItem::Eof));

        let mut parts = sse_parts();
        let (upstream, handle) = FakeUpstream::new(steps);
        let plan = BodyPlan::Standard {
            dispatch_at,
            // Deliberately shorter than `count * step` (5.2 s): SSE is not capped by `request_total`.
            total: dispatch_at + Duration::from_secs(2),
            idle,
        };
        let held = HeldBody::start(
            &mut parts,
            upstream,
            sleep_until(dispatch_at + Duration::from_secs(10)),
            plan,
            make_guards(&metrics),
            crate::stream::tests::stop::never_stop(),
        );

        let mut relay = prime_ok(held).await;
        assert_data(&mut relay, b"data: 0\n\n").await;
        for _ in 1..=count {
            assert_data(&mut relay, b"data: tick\n\n").await;
        }
        assert_end(&mut relay).await;
        assert!(Instant::now().duration_since(dispatch_at) >= idle * 5);
        assert!(handle.is_clean());
        assert!(handle.is_dropped());

        drop(relay);
        assert_eq!(metrics.requests(Outcome::Completed), 1);
    });
}

#[test]
fn sse_streaming_ready_data_chunk_wins_over_expired_idle_timer() {
    run_bounded(|| async {
        let metrics = Recorded::new();
        let mut parts = sse_parts();
        let (upstream, handle) = FakeUpstream::new([
            ready_data(b"data: first\n\n"),
            ready_data(b"data: second\n\n"),
        ]);
        let held = start_sse(
            &mut parts,
            upstream,
            Duration::from_secs(10),
            Duration::from_secs(1),
            &metrics,
        );

        let mut relay = prime_ok(held).await;
        assert_data(&mut relay, b"data: first\n\n").await;

        // Advance well past `idle` while the second data chunk is already ready.
        tokio::time::advance(Duration::from_secs(5)).await;
        assert_data(&mut relay, b"data: second\n\n").await;

        // Verify `last_data` was updated to `t = 5 s`: a third chunk 600 ms later succeeds cleanly.
        handle.push(delayed_data(Duration::from_millis(600), b"data: third\n\n"));
        handle.push(FakeStep::Ready(FakeItem::Eof));
        assert_data(&mut relay, b"data: third\n\n").await;
        assert_end(&mut relay).await;
        assert!(handle.is_clean());

        drop(relay);
        assert_eq!(metrics.requests(Outcome::Completed), 1);
    });
}

#[test]
fn sse_streaming_idle_timeout_drops_upstream_before_yielding_error_frame() {
    run_bounded(|| async {
        let metrics = Recorded::new();
        let mut parts = sse_parts();
        let (upstream, handle) = FakeUpstream::new([ready_data(b"data: first\n\n")]);
        let held = start_sse(
            &mut parts,
            upstream,
            Duration::from_secs(10),
            Duration::from_secs(1),
            &metrics,
        );

        let mut relay = prime_ok(held).await;
        assert_data(&mut relay, b"data: first\n\n").await;
        assert!(!handle.is_dropped());

        let error_frame = expect_data(next_frame(&mut relay).await);
        assert_eq!(error_frame.as_ref(), SseError::UpstreamTimeout.frame());
        assert!(
            !error_frame
                .windows(b"[DONE]".len())
                .any(|window| window == b"[DONE]"),
            "error frame must never emit [DONE]"
        );
        // Upstream must already have dropped unmarked in the same poll that yielded the error frame.
        assert!(handle.is_dropped());
        assert!(!handle.is_clean());
        assert!(relay.is_end_stream());

        assert_end(&mut relay).await;
        drop(relay);
        assert_eq!(metrics.requests(Outcome::IdleTimeout), 1);
        assert_eq!(
            metrics.response_bytes(),
            to_u64(b"data: first\n\n".len() + SseError::UpstreamTimeout.frame().len())
        );
    });
}

#[test]
fn sse_streaming_upstream_error_yields_error_frame_and_ends() {
    run_bounded(|| async {
        let metrics = Recorded::new();
        let mut parts = sse_parts();
        let (upstream, handle) = FakeUpstream::new([
            ready_data(b"data: partial"),
            FakeStep::Ready(FakeItem::Error),
        ]);
        let held = start_sse(
            &mut parts,
            upstream,
            Duration::from_secs(10),
            Duration::from_secs(5),
            &metrics,
        );

        let mut relay = prime_ok(held).await;
        assert_data(&mut relay, b"data: partial").await;
        assert!(!handle.is_dropped());

        assert_data(&mut relay, SseError::UpstreamError.frame()).await;
        assert!(handle.is_dropped());
        assert!(!handle.is_clean());
        assert!(relay.is_end_stream());

        assert_end(&mut relay).await;
        drop(relay);
        assert_eq!(metrics.requests(Outcome::UpstreamError), 1);
        assert_eq!(
            metrics.response_bytes(),
            to_u64(b"data: partial".len() + SseError::UpstreamError.frame().len())
        );
    });
}

// hyper may never poll again after the final frame, so the clean mark and the upstream drop belong
// to the poll that yields it.
#[test]
fn sse_streaming_final_data_chunk_drops_clean_upstream_in_the_same_poll() {
    run_bounded(|| async {
        let first = b"data: first\n\n";
        let last = b"data: last\n\n";
        let metrics = Recorded::new();
        let mut parts = sse_parts();
        let (upstream, handle) = FakeUpstream::new([ready_data(first), ready_final_data(last)]);
        let held = start_sse(
            &mut parts,
            upstream,
            Duration::from_secs(10),
            Duration::from_secs(1),
            &metrics,
        );

        let mut relay = prime_ok(held).await;
        assert_data(&mut relay, first).await;
        assert!(!handle.is_dropped());
        assert!(!handle.is_clean());

        assert_data(&mut relay, last).await;
        assert!(handle.is_clean());
        assert!(handle.is_dropped());
        assert!(relay.is_end_stream());

        drop(relay);
        assert_eq!(metrics.requests(Outcome::Completed), 1);
        assert_eq!(metrics.response_bytes(), to_u64(first.len() + last.len()));
    });
}

#[test]
fn sse_streaming_trailers_drop_clean_upstream_in_the_same_poll() {
    run_bounded(|| async {
        let first = b"data: first\n\n";
        let metrics = Recorded::new();
        let mut parts = sse_parts();
        let mut trailers = HeaderMap::new();
        trailers.insert("x-checksum", HeaderValue::from_static("abc"));
        let (upstream, handle) = FakeUpstream::new([
            ready_data(first),
            FakeStep::Ready(FakeItem::Trailers(trailers.clone())),
        ]);
        let held = start_sse(
            &mut parts,
            upstream,
            Duration::from_secs(10),
            Duration::from_secs(1),
            &metrics,
        );

        let mut relay = prime_ok(held).await;
        assert_data(&mut relay, first).await;
        assert!(!handle.is_dropped());
        assert!(!handle.is_clean());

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
        assert_eq!(metrics.response_bytes(), to_u64(first.len()));
    });
}

// A chunked body never reports `is_end_stream()`, and hyper's server stops polling after the
// trailers, so the trailers frame alone completes the response.
#[test]
fn sse_streaming_chunked_trailers_complete_without_end_stream() {
    run_bounded(|| async {
        let first = b"data: first\n\n";
        let metrics = Recorded::new();
        let mut parts = sse_parts();
        let mut trailers = HeaderMap::new();
        trailers.insert("x-checksum", HeaderValue::from_static("abc"));
        let (upstream, handle) = FakeUpstream::new([
            ready_data(first),
            FakeStep::Ready(FakeItem::ChunkedTrailers(trailers.clone())),
        ]);
        let held = start_sse(
            &mut parts,
            upstream,
            Duration::from_secs(10),
            Duration::from_secs(1),
            &metrics,
        );

        let mut relay = prime_ok(held).await;
        assert_data(&mut relay, first).await;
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
        assert_eq!(metrics.response_bytes(), to_u64(first.len()));
    });
}

// ---------------------------------------------------------------- Content-Encoding on SSE

#[test]
fn sse_encoded_response_treats_leading_colon_as_data_and_aborts_on_error() {
    run_bounded(|| async {
        let metrics = Recorded::new();
        let mut parts = sse_parts_with(CONTENT_ENCODING, "gzip");
        let (upstream, handle) = FakeUpstream::new([
            ready_data(b": gzip-bytes"),
            FakeStep::Ready(FakeItem::Error),
        ]);
        let held = start_sse(
            &mut parts,
            upstream,
            Duration::from_secs(10),
            Duration::from_secs(1),
            &metrics,
        );

        let mut relay = prime_ok(held).await;
        assert_eq!(metrics.ttft().count(), 1);
        assert_data(&mut relay, b": gzip-bytes").await;
        assert_eq!(expect_err(&mut relay).await, Error::Upstream);
        assert!(handle.is_dropped());
        assert!(!handle.is_clean());
        assert_end(&mut relay).await;
        drop(relay);
        assert_eq!(metrics.requests(Outcome::UpstreamError), 1);
    });
}

#[test]
fn sse_encoded_response_aborts_with_timeout_on_idle_expiry() {
    run_bounded(|| async {
        let metrics = Recorded::new();
        let mut parts = sse_parts_with(CONTENT_ENCODING, "gzip");
        let (upstream, handle) = FakeUpstream::new([ready_data(b": gzip-chunk")]);
        let held = start_sse(
            &mut parts,
            upstream,
            Duration::from_secs(10),
            Duration::from_secs(1),
            &metrics,
        );

        let mut relay = prime_ok(held).await;
        assert_data(&mut relay, b": gzip-chunk").await;
        assert_eq!(expect_err(&mut relay).await, Error::Timeout);
        assert!(handle.is_dropped());
        assert!(!handle.is_clean());
        drop(relay);
        assert_eq!(metrics.requests(Outcome::IdleTimeout), 1);
    });
}

#[test]
fn sse_identity_content_encoding_uses_plaintext_rules() {
    run_bounded(|| async {
        let metrics = Recorded::new();
        let mut parts = sse_parts_with(CONTENT_ENCODING, "Identity");
        let (upstream, handle) = FakeUpstream::new([
            ready_data(b": ping\n\n"),
            ready_data(b"data: plain\n\n"),
            FakeStep::Ready(FakeItem::Error),
        ]);
        let held = start_sse(
            &mut parts,
            upstream,
            Duration::from_secs(10),
            Duration::from_secs(1),
            &metrics,
        );

        let mut relay = prime_ok(held).await;
        assert_data(&mut relay, b"data: plain\n\n").await;
        assert_data(&mut relay, SseError::UpstreamError.frame()).await;
        assert!(handle.is_dropped());
        assert!(!handle.is_clean());
        assert_end(&mut relay).await;
        drop(relay);
        assert_eq!(metrics.requests(Outcome::UpstreamError), 1);
    });
}

// An empty chunk is discarded, but one that ends the stream on the cap's last iteration must end it
// in the same poll; no later poll would come, the upstream has nothing to wake with.
#[test]
fn sse_streaming_final_empty_chunk_at_the_discard_cap_ends_in_the_same_poll() {
    run_bounded(|| async {
        let first = b"data: hello\n\n";
        let metrics = Recorded::new();
        let mut parts = sse_parts();
        let mut steps = vec![ready_data(first)];
        steps.extend((1..DISCARD_CAP).map(|_| ready_data(b"")));
        steps.push(ready_final_data(b""));
        let (upstream, handle) = FakeUpstream::new(steps);
        let held = start_sse(
            &mut parts,
            upstream,
            Duration::from_secs(10),
            Duration::from_secs(5),
            &metrics,
        );

        let mut relay = prime_ok(held).await;
        assert_data(&mut relay, first).await;
        let mut cx = Context::from_waker(Waker::noop());
        assert!(matches!(relay.poll_frame(&mut cx), Poll::Ready(None)));
        assert!(handle.is_clean());
        assert!(handle.is_dropped());
    });
}

// An encoded body cannot be parsed for pings, so even a chunk that looks like one is data and
// resets the idle clock. Each gap is under the idle limit; their sum is not.
#[test]
fn sse_encoded_chunks_starting_with_a_colon_reset_the_idle_clock() {
    run_bounded(|| async {
        let metrics = Recorded::new();
        let mut parts = sse_parts_with(CONTENT_ENCODING, "gzip");
        let (upstream, handle) = FakeUpstream::new([
            ready_data(b"gz-0"),
            delayed_data(Duration::from_millis(700), b": gz-1\n\n"),
            delayed_data(Duration::from_millis(700), b": gz-2\n\n"),
            FakeStep::Delay(Duration::from_millis(100), FakeItem::Eof),
        ]);
        let held = start_sse(
            &mut parts,
            upstream,
            Duration::from_secs(10),
            Duration::from_secs(1),
            &metrics,
        );

        let mut relay = prime_ok(held).await;
        assert_data(&mut relay, b"gz-0").await;
        assert_data(&mut relay, b": gz-1\n\n").await;
        assert_data(&mut relay, b": gz-2\n\n").await;
        assert_end(&mut relay).await;
        assert!(handle.is_clean());
        drop(relay);
        assert_eq!(metrics.requests(Outcome::Completed), 1);
        assert_eq!(metrics.requests(Outcome::IdleTimeout), 0);
    });
}

// The expiry must return from the poll that observes it. A boundary slip there re-polls the
// timer in a loop that never yields, which only a real-time bound can report.
#[test]
fn sse_idle_expiry_ends_the_poll_instead_of_spinning() {
    run_bounded(|| async {
        let metrics = Recorded::new();
        let mut parts = sse_parts();
        let (upstream, _handle) = FakeUpstream::new([ready_data(b"data: first\n\n")]);
        let held = start_sse(
            &mut parts,
            upstream,
            Duration::from_secs(10),
            Duration::from_secs(1),
            &metrics,
        );
        let mut relay = prime_ok(held).await;
        assert_data(&mut relay, b"data: first\n\n").await;
        assert_data(&mut relay, SseError::UpstreamTimeout.frame()).await;
    });
}
