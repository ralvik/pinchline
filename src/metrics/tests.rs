//! Unit tests of what only the crate can see: the private indexing behind the labeled counters,
//! the classes of an upstream status, and where a request timer records.

use std::sync::Arc;
use std::time::Duration;

use http::StatusCode;

use super::{AcceptKind, Outcome, RequestMode, RequestTimer, StatusClass, TTFT_BUCKETS};
use crate::config::Config;
use crate::io::StallMark;
use crate::pool::{Claim, Pool, Upstream};
use crate::state::{Shared, Snapshot};
use crate::stream::Guards;
use crate::test_support::{TestResult, bounded};

// Each variant has its own counter slot, the one at its position in `ALL`. A repeated index would
// silently add two labels into one counter, and `index` is not public, so no contract test sees it.
#[test]
fn index_is_the_position_in_all() {
    for (position, outcome) in Outcome::ALL.into_iter().enumerate() {
        assert_eq!(outcome.index(), position, "{outcome:?}");
    }
    for (position, kind) in AcceptKind::ALL.into_iter().enumerate() {
        assert_eq!(kind.index(), position, "{kind:?}");
    }
    for (position, mode) in RequestMode::ALL.into_iter().enumerate() {
        assert_eq!(mode.index(), position, "{mode:?}");
    }
    for (position, class) in StatusClass::ALL.into_iter().enumerate() {
        assert_eq!(class.index(), position, "{class:?}");
    }
    assert_eq!(
        RequestMode::ALL.map(RequestMode::label),
        ["stream", "unary"]
    );
}

// Every status hyper can hand over has one class. The three hundreds that have a class of their own
// are named; everything else, informational and redirect statuses included, is `other`.
#[test]
fn status_class_maps_every_http_range() -> TestResult {
    assert_eq!(
        StatusClass::ALL.map(StatusClass::label),
        ["2xx", "4xx", "5xx", "other"]
    );
    for code in 100..=999_u16 {
        let expected = match code {
            200..=299 => "2xx",
            400..=499 => "4xx",
            500..=599 => "5xx",
            _ => "other",
        };
        let class = StatusClass::from_status(StatusCode::from_u16(code)?);
        assert_eq!(class.label(), expected, "status {code}");
    }
    Ok(())
}

/// Two pools, `main` with two upstreams and `other` with one. Nothing ever connects to them.
fn two_pools() -> TestResult<Shared> {
    let text = "listen_addr = \"127.0.0.1:0\"\ndefault_pool = \"main\"\n\n\
                [pools.main]\nmodels = [\"m\"]\nmax_in_flight = 4\n\
                upstreams = [\"http://127.0.0.1:1\", \"http://127.0.0.1:2\"]\n\n\
                [pools.other]\nmodels = [\"o\"]\nmax_in_flight = 4\nupstreams = [\"http://127.0.0.1:3\"]\n\n\
                [health_check]\nmode = \"off\"\n";
    Ok(Shared::new(&Config::parse(text, &|_| None)?))
}

fn pool_named<'a>(snapshot: &'a Snapshot, name: &str) -> TestResult<&'a Pool> {
    Ok(snapshot
        .pools
        .iter()
        .find(|pool| pool.state().name().as_str() == name)
        .ok_or("no pool of that name")?)
}

/// Position of each mode in the per-mode arrays.
const STREAM: usize = 0;
const UNARY: usize = 1;

/// The request series of one pool.
#[derive(Debug, Default, PartialEq, Eq)]
struct PoolTally {
    requests: [u64; Outcome::ALL.len()],
    durations: [u64; 2],
    bytes: u64,
}

/// Every series a request timer can write, over the pools of [`two_pools`].
#[derive(Debug, Default, PartialEq, Eq)]
struct Tally {
    unrouted: [u64; Outcome::ALL.len()],
    unrouted_durations: u64,
    /// `main`, then `other`.
    pools: [PoolTally; 2],
    /// The two upstreams of `main`, then the one of `other`.
    ttft: [u64; 3],
}

impl Tally {
    fn read(shared: &Shared) -> TestResult<Self> {
        let snapshot = shared.snapshot.load_full();
        let main = pool_named(&snapshot, "main")?;
        let other = pool_named(&snapshot, "other")?;
        let pool = |found: &Pool| PoolTally {
            requests: Outcome::ALL.map(|outcome| found.state().requests(outcome)),
            durations: RequestMode::ALL.map(|mode| found.state().request_duration(mode).count()),
            bytes: found.state().response_bytes(),
        };
        let ttft = |upstream: &Arc<Upstream>| upstream.ttft().count();
        Ok(Self {
            unrouted: Outcome::ALL.map(|outcome| shared.metrics.unrouted_requests(outcome)),
            unrouted_durations: shared.metrics.unrouted_duration().count(),
            pools: [pool(main), pool(other)],
            ttft: [
                ttft(&main.upstreams()[0]),
                ttft(&main.upstreams()[1]),
                ttft(&other.upstreams()[0]),
            ],
        })
    }

    /// One request that ended as `outcome` in the pool at `pool`, in `mode`, having sent `bytes`.
    fn count_in_pool(&mut self, pool: usize, outcome: Outcome, mode: usize, bytes: u64) {
        self.pools[pool].requests[outcome.index()] += 1;
        self.pools[pool].durations[mode] += 1;
        self.pools[pool].bytes += bytes;
    }
}

fn timer(shared: &Shared) -> RequestTimer {
    RequestTimer::start(&shared.metrics, &StallMark::new())
}

// A request is counted in exactly one place: with no pool in the process-wide series, with a pool
// in that pool's, and with an upstream in the pool of that upstream, plus the upstream's TTFT when
// there was one. Only a recorded TTFT makes a request a stream.
#[test]
fn request_timer_records_on_its_route_only() -> TestResult {
    let shared = two_pools()?;
    let snapshot = shared.snapshot.load_full();
    let other = pool_named(&snapshot, "other")?;
    let upstream = &other.upstreams()[0];
    let mut expected = Tally::default();
    assert_eq!(Tally::read(&shared)?, expected, "before any request");

    let mut unrouted = timer(&shared);
    unrouted.mark(Outcome::Rejected);
    drop(unrouted);
    expected.unrouted[Outcome::Rejected.index()] += 1;
    expected.unrouted_durations += 1;
    assert_eq!(Tally::read(&shared)?, expected, "no route");

    let mut pooled = timer(&shared);
    pooled.set_pool(other.shared_state());
    pooled.mark(Outcome::ShedQueueFull);
    drop(pooled);
    expected.count_in_pool(1, Outcome::ShedQueueFull, UNARY, 0);
    assert_eq!(Tally::read(&shared)?, expected, "a pool and no upstream");

    let mut unary = timer(&shared);
    unary.set_pool(other.shared_state());
    unary.set_upstream(upstream);
    unary.add_bytes(7);
    unary.mark(Outcome::Completed);
    drop(unary);
    expected.count_in_pool(1, Outcome::Completed, UNARY, 7);
    assert_eq!(Tally::read(&shared)?, expected, "an upstream, no TTFT");

    let mut stream = timer(&shared);
    stream.set_pool(other.shared_state());
    stream.set_upstream(upstream);
    stream.observe_ttft(Duration::from_millis(250));
    stream.add_bytes(5);
    stream.mark(Outcome::IdleTimeout);
    drop(stream);
    expected.count_in_pool(1, Outcome::IdleTimeout, STREAM, 5);
    expected.ttft[2] += 1;
    assert_eq!(Tally::read(&shared)?, expected, "an upstream and a TTFT");
    Ok(())
}

// The claim names the upstream, so it names the pool too: a timer that was never told its pool
// records in the one of the claim it was paired with, slot or light unit, however it then ends.
#[test]
fn a_timer_takes_its_pool_from_the_claim() -> TestResult {
    bounded(|| async {
        let shared = two_pools()?;
        let snapshot = shared.snapshot.load_full();
        let other = pool_named(&snapshot, "other")?;
        let mut expected = Tally::default();

        let guards = Guards::new(Claim::Slot(other.admit_slot().await?), timer(&shared));
        drop(guards);
        expected.count_in_pool(1, Outcome::ClientAborted, UNARY, 0);
        assert_eq!(Tally::read(&shared)?, expected, "a slot, dropped");

        let guards = Guards::new(Claim::Light(other.pick_light()?), timer(&shared));
        let mut reply = guards.into_timer();
        reply.mark(Outcome::Completed);
        reply.add_bytes(3);
        drop(reply);
        expected.count_in_pool(1, Outcome::Completed, UNARY, 3);
        assert_eq!(Tally::read(&shared)?, expected, "a light unit, released");
        Ok(())
    })
}

// A retry swaps the claim. What the request records afterwards, its TTFT included, belongs to the
// upstream that serves it, and nothing is left behind on the one it gave up.
#[test]
fn a_replaced_claim_moves_the_record_to_the_new_upstream() -> TestResult {
    bounded(|| async {
        let shared = two_pools()?;
        let snapshot = shared.snapshot.load_full();
        let main = pool_named(&snapshot, "main")?;
        let first = main.admit_slot().await?;
        let tried = Arc::clone(first.upstream());
        let retry = main.try_pick_excluding(&tried)?;
        let serving = main
            .upstreams()
            .iter()
            .position(|upstream| Arc::ptr_eq(upstream, retry.upstream()))
            .ok_or("the retry is on an upstream of the pool")?;

        let mut guards = Guards::new(Claim::Slot(first), timer(&shared));
        drop(guards.replace_claim(Claim::Slot(retry)));
        let mut served = guards.into_timer();
        served.observe_ttft(Duration::from_millis(250));
        served.mark(Outcome::Completed);
        drop(served);

        let mut expected = Tally::default();
        expected.count_in_pool(0, Outcome::Completed, STREAM, 0);
        expected.ttft[serving] += 1;
        assert_eq!(Tally::read(&shared)?, expected);
        Ok(())
    })
}

#[test]
fn metrics_ttft_uses_ttft_buckets_and_response_bytes_starts_at_zero() -> TestResult {
    let shared = two_pools()?;
    let snapshot = shared.snapshot.load_full();
    let pool = pool_named(&snapshot, "main")?;
    assert_eq!(pool.state().response_bytes(), 0);

    let ttft = pool.upstreams()[0].ttft();
    assert_eq!(ttft.count(), 0);
    assert_eq!(ttft.bucket_counts(), vec![0; TTFT_BUCKETS.len() + 1]);

    // First bound is inclusive; anything past the last bound lands in `+Inf`.
    ttft.observe(TTFT_BUCKETS[0]);
    ttft.observe(TTFT_BUCKETS[TTFT_BUCKETS.len() - 1] * 2.0);
    let mut expected = vec![0_u64; TTFT_BUCKETS.len() + 1];
    expected[0] = 1;
    expected[TTFT_BUCKETS.len()] = 1;
    assert_eq!(ttft.count(), 2);
    assert_eq!(ttft.bucket_counts(), expected);
    Ok(())
}

#[test]
fn request_timer_observe_ttft_records_elapsed_in_ttft_histogram() -> TestResult {
    let shared = two_pools()?;
    let snapshot = shared.snapshot.load_full();
    let upstream = &pool_named(&snapshot, "main")?.upstreams()[0];
    let mut timer = timer(&shared);
    timer.set_upstream(upstream);

    // Observed immediately (not deferred to drop) against `TTFT_BUCKETS`.
    timer.observe_ttft(Duration::from_millis(250));
    let ttft = upstream.ttft();
    assert_eq!(ttft.count(), 1);
    assert!(
        (ttft.sum() - 0.25).abs() < f64::EPSILON,
        "ttft sum in seconds: {}",
        ttft.sum()
    );
    let slot = TTFT_BUCKETS
        .iter()
        .position(|bound| (*bound - 0.25).abs() < f64::EPSILON)
        .expect("TTFT_BUCKETS contains 0.25 s");
    let mut expected = vec![0_u64; TTFT_BUCKETS.len() + 1];
    expected[slot] = 1;
    assert_eq!(ttft.bucket_counts(), expected);

    // A second observation accumulates and dropping the timer does not add another TTFT sample.
    timer.observe_ttft(Duration::from_millis(750));
    assert_eq!(ttft.count(), 2);
    assert!(
        (ttft.sum() - 1.0).abs() < f64::EPSILON,
        "ttft sum in seconds: {}",
        ttft.sum()
    );
    drop(timer);
    assert_eq!(upstream.ttft().count(), 2);
    Ok(())
}

#[test]
fn request_timer_add_bytes_flushes_once_on_drop() -> TestResult {
    let shared = two_pools()?;
    let snapshot = shared.snapshot.load_full();
    let pool = pool_named(&snapshot, "main")?;
    let mut timer = timer(&shared);
    timer.set_upstream(&pool.upstreams()[0]);

    timer.add_bytes(10);
    timer.add_bytes(25);
    assert_eq!(
        pool.state().response_bytes(),
        0,
        "bytes stay local until the timer drops"
    );

    drop(timer);
    assert_eq!(pool.state().response_bytes(), 35);
    Ok(())
}
