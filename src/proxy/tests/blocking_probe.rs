// A probe above the threshold runs on the blocking pool, and only with a permit: the permit is
// what keeps probes from queueing up ahead of the cores (`Shared::body_permits`).

use std::num::NonZeroUsize;
use std::pin::pin;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use bytes::Bytes;
use tokio::sync::Semaphore;

use super::{bounded, bounded_io};
use crate::config::ByteLimit;
use crate::proxy::{Error, Media, PROBE_THRESHOLD, route_body};
use crate::state::{BodyBudget, Registry, Shared, Snapshot};
use crate::test_support::{TestResult, minimal_config, run_bounded};

fn snapshot() -> Arc<Snapshot> {
    let config = minimal_config(&["m"], &["http://127.0.0.1:1"], "");
    Arc::new(Snapshot::build(&config, &mut Registry::default()))
}

// One permit per core: fewer would queue probes and long copies that the cores could run side by
// side. A single-core host cannot tell the two apart.
#[test]
fn there_is_one_body_permit_per_core() {
    let config = minimal_config(&["m"], &["http://127.0.0.1:1"], "");
    let shared = Shared::new(&config);
    let cores = std::thread::available_parallelism().map_or(1, NonZeroUsize::get);

    assert_eq!(shared.body_permits.available_permits(), cores);
}

/// A JSON body of `len` bytes that names the model `m`.
fn body(len: usize) -> Bytes {
    let head = "{\"model\":\"m\",\"pad\":\"";
    let tail = "\"}";
    let pad = len.saturating_sub(head.len() + tail.len());
    Bytes::from(format!("{head}{}{tail}", "x".repeat(pad)))
}

// `route_body` must hold the probe back until it has a permit. A bare "still pending" proves
// nothing: the `JoinHandle` of `spawn_blocking` is pending too. What does prove it is that the
// blocking pool has room (a sentinel job sent after the probe runs to the end) while the
// probe's own result, which a trivial job would deliver within microseconds, never arrives.
#[test]
fn a_blocking_probe_waits_for_a_permit() -> TestResult {
    bounded_io(|| async {
        let snapshot = snapshot();
        let permits = Arc::new(Semaphore::new(1));
        let held = Arc::clone(&permits).try_acquire_owned()?;
        let bytes = body(PROBE_THRESHOLD + 1);
        let budget = BodyBudget::new(ByteLimit::new(1 << 30));
        let size = u64::try_from(bytes.len())?;
        let reservation = budget.try_reserve(size).ok_or("the budget has room")?;
        let mut probe = pin!(route_body(
            bytes,
            reservation,
            Media::Json,
            &snapshot,
            &permits
        ));

        let mut cx = Context::from_waker(Waker::noop());
        assert!(probe.as_mut().poll(&mut cx).is_pending());

        // The sentinel is queued after the probe would have been, and it finishes.
        let sentinel = tokio::task::spawn_blocking(|| 7).await?;
        assert_eq!(sentinel, 7, "the blocking pool is free");

        for round in 0..10_000 {
            tokio::task::yield_now().await;
            assert!(
                probe.as_mut().poll(&mut cx).is_pending(),
                "round {round}: the probe finished, or took a thread, without a permit"
            );
        }
        assert_eq!(
            budget.used(),
            size,
            "the waiting probe holds its reservation"
        );

        drop(held);
        let (bytes, reservation, routed) = probe.await?;

        assert_eq!(routed.pool, 0);
        assert!(!routed.stream);
        assert_eq!(bytes.len(), PROBE_THRESHOLD + 1);
        assert_eq!(
            reservation.held(),
            size,
            "the reservation comes back with the bytes"
        );
        assert_eq!(permits.available_permits(), 1, "the permit is returned");
        Ok(())
    })
}

// A semaphore that is closed is a programming error, not a shutdown: nothing closes it.
#[test]
#[should_panic(expected = "the body permits are never closed")]
fn a_closed_body_semaphore_is_a_bug_and_panics() {
    run_bounded(|| async {
        let snapshot = snapshot();
        let permits = Arc::new(Semaphore::new(1));
        permits.close();
        let budget = BodyBudget::new(ByteLimit::new(1 << 30));
        let reservation = budget.try_reserve(0).expect("the budget has room");

        drop(
            route_body(
                body(PROBE_THRESHOLD + 1),
                reservation,
                Media::Json,
                &snapshot,
                &permits,
            )
            .await,
        );
    });
}

// The permit is held for the whole blocking probe, not only until the closure has started:
// at every point where the probe is still pending, none is available. The body is big enough
// for the probe to last through many polls. The permit is back once the probe is over.
#[test]
fn the_permit_is_held_until_the_blocking_probe_is_over() -> TestResult {
    bounded_io(|| async {
        let snapshot = snapshot();
        let permits = Arc::new(Semaphore::new(1));
        let bytes = body(8 * 1024 * 1024);
        let budget = BodyBudget::new(ByteLimit::new(1 << 30));
        let size = u64::try_from(bytes.len())?;
        let reservation = budget.try_reserve(size).ok_or("the budget has room")?;
        let mut probe = pin!(route_body(
            bytes,
            reservation,
            Media::Json,
            &snapshot,
            &permits
        ));

        let mut cx = Context::from_waker(Waker::noop());
        let mut pending = 0_u32;
        let (_bytes, _reservation, routed) = loop {
            match probe.as_mut().poll(&mut cx) {
                Poll::Ready(done) => break done?,
                Poll::Pending => {
                    pending += 1;
                    assert_eq!(
                        permits.available_permits(),
                        0,
                        "pending poll {pending}: the permit must be held until the probe returns"
                    );
                    tokio::task::yield_now().await;
                }
            }
        };

        assert!(pending > 0, "the probe was observed while it ran");
        assert_eq!(routed.pool, 0);
        assert!(!routed.stream);
        assert_eq!(permits.available_permits(), 1, "the permit is returned");
        Ok(())
    })
}

// With no permit to give, the first poll must already be ready: a probe at the threshold that
// waited for a permit would otherwise show only when the watchdog gives up.
#[test]
fn a_probe_at_the_threshold_runs_inline_without_a_permit() -> TestResult {
    bounded(|| async {
        let snapshot = snapshot();
        let permits = Arc::new(Semaphore::new(0));
        let budget = BodyBudget::new(ByteLimit::new(1 << 30));
        let reservation = budget.try_reserve(0).ok_or("the budget has room")?;
        let mut routing = pin!(route_body(
            body(PROBE_THRESHOLD),
            reservation,
            Media::Json,
            &snapshot,
            &permits
        ));

        let mut cx = Context::from_waker(Waker::noop());
        let Poll::Ready(done) = routing.as_mut().poll(&mut cx) else {
            return Err("a probe at the threshold waited for a permit or the blocking pool".into());
        };
        let (_bytes, _reservation, routed) = done?;

        assert_eq!(routed.pool, 0);
        assert!(!routed.stream);
        assert_eq!(permits.available_permits(), 0, "no permit was taken");
        Ok(())
    })
}

// A multipart body is never probed, so it needs neither a permit nor the blocking pool: with
// no permit to give, the first poll must already be ready. The test snapshot has no default
// pool, so "not probed" shows as `NoRoute`.
#[test]
fn a_large_multipart_body_is_routed_inline_without_a_permit() -> TestResult {
    bounded(|| async {
        let snapshot = snapshot();
        let permits = Arc::new(Semaphore::new(0));
        let budget = BodyBudget::new(ByteLimit::new(1 << 30));
        let reservation = budget.try_reserve(0).ok_or("the budget has room")?;
        let bytes = Bytes::from(vec![b'x'; PROBE_THRESHOLD * 4]);
        let mut routing = pin!(route_body(
            bytes,
            reservation,
            Media::Multipart,
            &snapshot,
            &permits
        ));

        let mut cx = Context::from_waker(Waker::noop());
        let Poll::Ready(done) = routing.as_mut().poll(&mut cx) else {
            return Err("a multipart body waited for a permit or the blocking pool".into());
        };

        assert_eq!(
            done.err(),
            Some(Error::NoRoute),
            "no model was looked up, and there is no default pool"
        );
        assert_eq!(permits.available_permits(), 0, "no permit was taken");
        Ok(())
    })
}

/// A JSON body of `len` bytes that names the model `m` with `"stream": true`.
fn streaming_body(len: usize) -> Bytes {
    let head = "{\"model\":\"m\",\"stream\":true,\"pad\":\"";
    let tail = "\"}";
    let pad = len.saturating_sub(head.len() + tail.len());
    Bytes::from(format!("{head}{}{tail}", "x".repeat(pad)))
}

// `stream: true` extracted on the blocking pool survives `spawn_blocking` intact.
#[test]
fn a_blocking_probe_preserves_stream_true() -> TestResult {
    bounded_io(|| async {
        let snapshot = snapshot();
        let permits = Arc::new(Semaphore::new(1));
        let held = Arc::clone(&permits).try_acquire_owned()?;
        let bytes = streaming_body(PROBE_THRESHOLD + 1);
        let budget = BodyBudget::new(ByteLimit::new(1 << 30));
        let size = u64::try_from(bytes.len())?;
        let reservation = budget.try_reserve(size).ok_or("the budget has room")?;
        let mut probe = pin!(route_body(
            bytes,
            reservation,
            Media::Json,
            &snapshot,
            &permits
        ));

        // Holding the sole permit proves the probe takes the blocking path rather than running inline.
        let mut cx = Context::from_waker(Waker::noop());
        assert!(probe.as_mut().poll(&mut cx).is_pending());

        drop(held);
        let (bytes, reservation, routed) = probe.await?;

        assert_eq!(routed.pool, 0);
        assert!(routed.stream, "stream: true must survive spawn_blocking");
        assert_eq!(bytes.len(), PROBE_THRESHOLD + 1);
        assert_eq!(reservation.held(), size);
        assert_eq!(permits.available_permits(), 1, "the permit is returned");
        Ok(())
    })
}
