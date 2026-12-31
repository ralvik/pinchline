//! `active_streams` of an upstream: SSE responses that produced at least one data chunk and have
//! not ended. The count is half of what makes an upstream suspect, so a stream that leaks (counted
//! and never given back) would make a healthy upstream suspect for ever.
//!
//! Every exit of a stream is checked, with the upstream's own counter, through the test-only
//! `Upstream::active_streams`: the end of the response, an upstream that fails, the idle limit,
//! the client that goes away at each point after the first chunk, and the holds that never reach
//! it.

use std::sync::atomic::AtomicU32;

use super::*;

/// A `FakeUpstream` that records, as it drops, how many streams its upstream counts: the socket
/// must be gone while the stream is still counted, because the reset comes first.
fn watched(
    steps: impl IntoIterator<Item = FakeStep>,
    upstream: &Arc<Upstream>,
) -> (FakeUpstream, Arc<AtomicU32>) {
    let at_socket_drop = Arc::new(AtomicU32::new(u32::MAX));
    let (fake, _handle) = FakeUpstream::new(steps);
    let fake = fake.with_on_drop({
        let upstream = Arc::clone(upstream);
        let seen = Arc::clone(&at_socket_drop);
        move || seen.store(upstream.active_streams(), Ordering::SeqCst)
    });
    (fake, at_socket_drop)
}

/// An SSE stream with `steps` on a fresh slot of `pool`, past its hold; counts one stream more
/// than before.
async fn open(
    pool: &Pool,
    metrics: &Recorded,
    steps: impl IntoIterator<Item = FakeStep>,
    idle: Duration,
) -> (Relay<FakeUpstream>, Arc<Upstream>, Arc<AtomicU32>) {
    let (guards, upstream) = slot_guards(metrics, pool);
    let (fake, at_socket_drop) = watched(steps, &upstream);
    let others = upstream.active_streams();
    let held = start_sse_guarded(&mut sse_parts(), fake, Duration::from_secs(1), idle, guards);
    assert_eq!(
        upstream.active_streams(),
        others,
        "nothing is counted before the first data chunk"
    );
    let relay = prime_ok(held).await;
    assert_eq!(
        upstream.active_streams(),
        others + 1,
        "the first data chunk opens the stream"
    );
    (relay, upstream, at_socket_drop)
}

const IDLE: Duration = Duration::from_secs(5);

// The end of the response. The last frame moves the relay to `Done`, which gives the stream back
// with the socket, before hyper asks for anything more.
#[test]
fn active_streams_returns_to_zero_on_every_exit() {
    run_bounded(|| async {
        let metrics = Recorded::new();
        let pool = test_pool();

        // The response ends: the final data chunk completes it in the same poll.
        let (mut relay, up, at_socket_drop) = open(
            &pool,
            &metrics,
            [ready_data(b"data: a\n\n"), ready_final_data(b"data: b\n\n")],
            IDLE,
        )
        .await;
        assert_data(&mut relay, b"data: a\n\n").await;
        assert_eq!(up.active_streams(), 1, "a stream going on is counted");
        assert_data(&mut relay, b"data: b\n\n").await;
        assert_eq!(
            up.active_streams(),
            0,
            "completed: back with the last frame"
        );
        assert_eq!(
            at_socket_drop.load(Ordering::SeqCst),
            1,
            "the socket falls first, while the stream is still counted"
        );
        drop(relay);
        assert_eq!(up.active_streams(), 0);

        // The end by `Ready(None)`, with a body that did not say it was over.
        let (mut relay, up, _) = open(
            &pool,
            &metrics,
            [ready_data(b"data: a\n\n"), FakeStep::Ready(FakeItem::Eof)],
            IDLE,
        )
        .await;
        assert_data(&mut relay, b"data: a\n\n").await;
        assert_end(&mut relay).await;
        assert_eq!(up.active_streams(), 0, "a clean end");
        drop(relay);

        // The upstream breaks: the error frame is the last one, and the stream is gone with it.
        let (mut relay, up, at_socket_drop) = open(
            &pool,
            &metrics,
            [ready_data(b"data: a\n\n"), FakeStep::Ready(FakeItem::Error)],
            IDLE,
        )
        .await;
        assert_data(&mut relay, b"data: a\n\n").await;
        assert_data(&mut relay, SseError::UpstreamError.frame()).await;
        assert_eq!(
            up.active_streams(),
            0,
            "failed: given back before the verdict"
        );
        assert_eq!(at_socket_drop.load(Ordering::SeqCst), 1);
        drop(relay);
        assert_eq!(up.active_streams(), 0);

        // The idle limit.
        let (mut relay, up, at_socket_drop) = open(
            &pool,
            &metrics,
            [ready_data(b"data: a\n\n")],
            Duration::from_secs(1),
        )
        .await;
        assert_data(&mut relay, b"data: a\n\n").await;
        assert_data(&mut relay, SseError::UpstreamTimeout.frame()).await;
        assert_eq!(
            up.active_streams(),
            0,
            "idle: given back with the error frame"
        );
        assert_eq!(at_socket_drop.load(Ordering::SeqCst), 1);
        drop(relay);
        assert_eq!(up.active_streams(), 0);

        // The client goes away in the middle of the stream.
        let (mut relay, up, at_socket_drop) = open(
            &pool,
            &metrics,
            [
                ready_data(b"data: a\n\n"),
                delayed_data(Duration::from_secs(60), b"data: late\n\n"),
            ],
            Duration::from_secs(120),
        )
        .await;
        assert_data(&mut relay, b"data: a\n\n").await;
        assert_eq!(up.active_streams(), 1);
        drop(relay);
        assert_eq!(up.active_streams(), 0, "dropped by the client mid-stream");
        assert_eq!(at_socket_drop.load(Ordering::SeqCst), 1);

        // The client goes away before it polled even the first chunk.
        let (relay, up, _) = open(
            &pool,
            &metrics,
            [ready_data(b"data: a\n\n"), ready_data(b"data: b\n\n")],
            IDLE,
        )
        .await;
        drop(relay);
        assert_eq!(
            up.active_streams(),
            0,
            "dropped with the first chunk unread"
        );

        assert_eq!(up.in_flight(), 0, "and every slot is back");
    });
}

// The count is per stream and the guard gives back one stream each: two streams of one upstream
// count two, and each exit takes one.
#[test]
fn streams_of_one_upstream_are_counted_each_and_given_back_each() {
    run_bounded(|| async {
        let metrics = Recorded::new();
        let pool = test_pool();
        let (mut first, up, _) = open(
            &pool,
            &metrics,
            [ready_data(b"data: a\n\n"), ready_final_data(b"data: b\n\n")],
            IDLE,
        )
        .await;
        let (second, same, _) = open(
            &pool,
            &metrics,
            [ready_data(b"data: c\n\n"), ready_data(b"data: d\n\n")],
            IDLE,
        )
        .await;
        assert!(Arc::ptr_eq(&up, &same), "one upstream in this pool");
        assert_eq!(
            up.active_streams(),
            2,
            "a second stream on the same upstream"
        );

        assert_data(&mut first, b"data: a\n\n").await;
        assert_data(&mut first, b"data: b\n\n").await;
        assert_eq!(up.active_streams(), 1, "the first stream ended");
        drop(first);
        assert_eq!(
            up.active_streams(),
            1,
            "dropping an ended one changes nothing"
        );
        drop(second);
        assert_eq!(up.active_streams(), 0);
    });
}

// Only an SSE response that produced a data chunk is a stream. A hold that fails, a response that
// is not SSE and a light request are never counted.
#[test]
fn what_is_not_a_started_stream_is_never_counted() {
    run_bounded(|| async {
        let metrics = Recorded::new();
        let pool = test_pool();

        // The hold expires with no data chunk: only keep-alives came.
        let (guards, up) = slot_guards(&metrics, &pool);
        let (fake, _) = watched([ready_data(b": ping\n\n")], &up);
        let held = start_sse_guarded(&mut sse_parts(), fake, Duration::from_secs(1), IDLE, guards);
        let (error, timer) = prime_err(held).await;
        assert_eq!(error, Error::Timeout);
        assert_eq!(up.active_streams(), 0, "a hold that expired");
        drop(timer);

        // The upstream breaks during the hold.
        let (guards, up) = slot_guards(&metrics, &pool);
        let (fake, _) = watched([FakeStep::Ready(FakeItem::Error)], &up);
        let held = start_sse_guarded(&mut sse_parts(), fake, Duration::from_secs(1), IDLE, guards);
        let (error, timer) = prime_err(held).await;
        assert_eq!(error, Error::Upstream);
        assert_eq!(up.active_streams(), 0, "a hold that failed");
        drop(timer);

        // A response of another kind, relayed whole.
        let (fake, _) = FakeUpstream::new([ready_data(b"{}"), ready_final_data(b"")]);
        let mut relay = prime_ok(start_json(
            fake,
            Duration::from_secs(1),
            Duration::from_secs(30),
            &metrics,
        ))
        .await;
        assert_data(&mut relay, b"{}").await;
        drop(relay);

        // A light request: no slot, so no stream.
        let (guards, light_up) = light_guards(&metrics, &pool);
        let (fake, _) = FakeUpstream::new([ready_final_data(b"{}")]);
        let mut relay = prime_ok(start_unary_light(fake, guards)).await;
        assert_eq!(light_up.active_streams(), 0);
        assert_data(&mut relay, b"{}").await;
        drop(relay);
        assert_eq!(up.active_streams(), 0);
        assert_eq!(up.in_flight(), 0);
        assert_eq!(up.light_in_flight(), 0);
    });
}
