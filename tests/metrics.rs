//! Contract of the metrics primitives and RAII guards.
//!
//! The label and bucket tables are written out here by hand, not taken from the code under test, so
//! code that departs from them fails here.

use std::collections::HashSet;
use std::time::Duration;

use pinchline::io::StallMark;
use pinchline::metrics::{
    AcceptKind, Counter, DURATION_BUCKETS, Gauge, Histogram, InFlightGuard, Metrics, Outcome,
    QUEUE_BUCKETS, RequestTimer, TTFT_BUCKETS,
};

/// Label of each outcome. Exhaustive without a wildcard.
fn design_label(o: Outcome) -> &'static str {
    match o {
        Outcome::Completed => "completed",
        Outcome::ClientAborted => "client_aborted",
        Outcome::SlowReader => "slow_reader",
        Outcome::Rejected => "rejected",
        Outcome::ShedQueueFull => "shed_queue_full",
        Outcome::ShedQueueTimeout => "shed_queue_timeout",
        Outcome::ShedBodyBudget => "shed_body_budget",
        Outcome::ShedLightCap => "shed_light_cap",
        Outcome::UpstreamConnectFailed => "upstream_connect_failed",
        Outcome::UpstreamEjected => "upstream_ejected",
        Outcome::UpstreamError => "upstream_error",
        Outcome::TtftTimeout => "ttft_timeout",
        Outcome::IdleTimeout => "idle_timeout",
        Outcome::TotalTimeout => "total_timeout",
        Outcome::Shutdown => "shutdown",
    }
}

/// A distinct index per variant, to check that `Outcome::ALL` repeats none. A new variant stops
/// this exhaustive match from compiling but is not thereby forced into `ALL`: given the next
/// free index here and left out of `ALL`, it still passes.
fn variant_index(o: Outcome) -> usize {
    match o {
        Outcome::Completed => 0,
        Outcome::ClientAborted => 1,
        Outcome::SlowReader => 2,
        Outcome::Rejected => 3,
        Outcome::ShedQueueFull => 4,
        Outcome::ShedQueueTimeout => 5,
        Outcome::ShedBodyBudget => 6,
        Outcome::ShedLightCap => 7,
        Outcome::UpstreamConnectFailed => 8,
        Outcome::UpstreamEjected => 9,
        Outcome::UpstreamError => 10,
        Outcome::TtftTimeout => 11,
        Outcome::IdleTimeout => 12,
        Outcome::TotalTimeout => 13,
        Outcome::Shutdown => 14,
    }
}

/// A distinct index per variant, to check that `AcceptKind::ALL` repeats none. A new variant
/// stops this exhaustive match from compiling but is not thereby forced into `ALL`: given the
/// next free index here and left out of `ALL`, it still passes.
fn accept_variant_index(k: AcceptKind) -> usize {
    match k {
        AcceptKind::Resource => 0,
        AcceptKind::Other => 1,
    }
}

/// Label of each accept-error kind. Exhaustive without a wildcard.
fn design_accept_label(k: AcceptKind) -> &'static str {
    match k {
        AcceptKind::Resource => "resource",
        AcceptKind::Other => "other",
    }
}

// A request dropped without a mark was abandoned: it is recorded as client_aborted.
#[test]
fn request_timer_defaults_to_client_aborted() {
    let metrics = Metrics::new();
    drop(RequestTimer::start(&metrics, &StallMark::new()));

    for o in Outcome::ALL {
        let expected = u64::from(o == Outcome::ClientAborted);
        assert_eq!(metrics.unrouted_requests(o), expected, "{o:?}");
    }
    assert_eq!(metrics.unrouted_duration().count(), 1);
}

/// Asserts that `metrics` counted exactly one request, with `outcome`.
fn assert_only(metrics: &Metrics, outcome: Outcome, context: &str) {
    for o in Outcome::ALL {
        let expected = u64::from(o == outcome);
        assert_eq!(metrics.unrouted_requests(o), expected, "{context}: {o:?}");
    }
}

// A request dropped unmarked on a connection whose `StallMark` is set was evicted, so it is
// recorded `slow_reader`, not `client_aborted`.
#[test]
fn an_unmarked_timer_on_an_evicted_connection_records_slow_reader() {
    let metrics = Metrics::new();
    let stall_mark = StallMark::new();
    let timer = RequestTimer::start(&metrics, &stall_mark);

    // Set through the connection's copy, as the transport wrapper does.
    stall_mark.clone().mark();
    drop(timer);

    assert_only(&metrics, Outcome::SlowReader, "evicted, unmarked");
    assert_eq!(metrics.unrouted_duration().count(), 1);
}

// Regression guard: the explicit `client_aborted` of a cut request body (`src/body.rs`) is an
// outcome like any other and survives an eviction. Fails if an explicit `ClientAborted` is treated
// as no mark at all.
#[test]
fn an_explicit_client_aborted_mark_survives_eviction() {
    let metrics = Metrics::new();
    let stall_mark = StallMark::new();
    let mut timer = RequestTimer::start(&metrics, &stall_mark);

    timer.mark(Outcome::ClientAborted);
    stall_mark.mark();
    drop(timer);

    assert_only(&metrics, Outcome::ClientAborted, "marked client_aborted");
}

// Regression guard: whatever the request already recorded wins over the eviction, e.g. a response
// whose end was handed to hyper (`completed`) or a reply the proxy generated (`rejected`). Fails if
// the drop looks at the mark before the marked outcome.
#[test]
fn a_marked_outcome_survives_eviction() {
    for outcome in Outcome::ALL {
        let metrics = Metrics::new();
        let stall_mark = StallMark::new();
        let mut timer = RequestTimer::start(&metrics, &stall_mark);

        timer.mark(outcome);
        stall_mark.mark();
        drop(timer);

        assert_only(&metrics, outcome, "marked, then evicted");
    }
}

// Regression guard: without an eviction of its own connection the default stays `client_aborted`,
// even while another connection is evicted. Fails if the drop defaults to `SlowReader` without
// reading the mark, or if marks are shared beyond one connection and its clones.
#[test]
fn an_unmarked_timer_without_eviction_records_client_aborted() {
    let metrics = Metrics::new();
    let stall_mark = StallMark::new();
    let other_connection = StallMark::new();
    other_connection.mark();
    drop(RequestTimer::start(&metrics, &stall_mark));

    assert_only(&metrics, Outcome::ClientAborted, "not evicted, unmarked");
    assert!(!stall_mark.is_set(), "the timer never sets the mark itself");
}

// The guard gives back exactly what it took, in any drop order.
#[test]
fn in_flight_guard_decrements_on_drop() {
    let gauge = Gauge::new();
    assert_eq!(gauge.get(), 0);

    let first = InFlightGuard::new(&gauge);
    assert_eq!(gauge.get(), 1, "incremented in new()");
    let second = InFlightGuard::new(&gauge);
    assert_eq!(gauge.get(), 2);

    drop(first);
    assert_eq!(gauge.get(), 1);
    drop(second);
    assert_eq!(gauge.get(), 0);
}

// `ALL` lists fifteen distinct outcomes; their labels are distinct, snake-case and the expected
// ones.
#[test]
fn outcome_labels_are_a_closed_set() {
    assert_eq!(
        Outcome::ALL.len(),
        15,
        "a request ends in one of fifteen outcomes"
    );

    let indices: HashSet<usize> = Outcome::ALL.iter().map(|o| variant_index(*o)).collect();
    assert_eq!(
        indices,
        (0..Outcome::ALL.len()).collect(),
        "ALL holds the variants indexed 0..len, each once"
    );

    let labels: HashSet<&str> = Outcome::ALL.iter().map(|o| o.label()).collect();
    assert_eq!(labels.len(), Outcome::ALL.len(), "labels are distinct");
    for o in Outcome::ALL {
        assert_eq!(o.label(), design_label(o), "{o:?}");
        assert!(
            o.label()
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b == b'_'),
            "{o:?}: a snake-case label value"
        );
    }
}

// `kind="resource" | "other"` of pinchline_accept_errors_total: `ALL` lists two distinct kinds;
// their labels are distinct, snake-case and the expected ones.
#[test]
fn accept_kind_labels() {
    assert_eq!(
        AcceptKind::ALL.len(),
        2,
        "accept errors are counted under two kinds"
    );

    let indices: HashSet<usize> = AcceptKind::ALL
        .iter()
        .map(|k| accept_variant_index(*k))
        .collect();
    assert_eq!(
        indices,
        (0..AcceptKind::ALL.len()).collect(),
        "ALL holds the variants indexed 0..len, each once"
    );

    let labels: HashSet<&str> = AcceptKind::ALL.iter().map(|k| k.label()).collect();
    assert_eq!(labels.len(), AcceptKind::ALL.len(), "labels are distinct");
    for k in AcceptKind::ALL {
        assert_eq!(k.label(), design_accept_label(k), "{k:?}");
        assert!(
            k.label()
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b == b'_'),
            "{k:?}: a snake-case label value"
        );
    }
}

/// Three explicit bounds, so the expected placement below is readable.
static BOUNDS: [f64; 3] = [1.0, 2.0, 5.0];

// Bucket edges are inclusive, anything above the last bound is +Inf, count and sum add up.
#[test]
fn histogram_counts_land_in_the_right_bucket() {
    let histogram = Histogram::new(&BOUNDS);
    assert_eq!(histogram.count(), 0);
    assert_eq!(histogram.bucket_counts(), vec![0; BOUNDS.len() + 1]);

    // Upper bounds are inclusive (Prometheus `le`): a value equal to a bound belongs to it.
    // The values are exactly representable, so the sum is exact.
    let observed = [0.5, 1.0, 1.5, 2.0, 5.0, 5.5, 100.0];
    for v in observed {
        histogram.observe(v);
    }

    assert_eq!(
        histogram.bucket_counts(),
        vec![2, 2, 1, 2],
        "not cumulative: one slot per bound, then +Inf above the last bound"
    );
    assert_eq!(
        histogram.count(),
        u64::try_from(observed.len()).expect("small length")
    );
    assert!((histogram.sum() - observed.iter().sum::<f64>()).abs() < f64::EPSILON);
}

// The same rule on one of the real bucket tables: one slot per bound plus +Inf.
#[test]
fn histogram_of_a_design_table_has_a_slot_per_bound_plus_inf() {
    let histogram = Histogram::new(&QUEUE_BUCKETS);
    assert_eq!(histogram.bucket_counts().len(), QUEUE_BUCKETS.len() + 1);

    let last = QUEUE_BUCKETS[QUEUE_BUCKETS.len() - 1];
    histogram.observe(last * 2.0);
    let counts = histogram.bucket_counts();
    assert_eq!(counts[counts.len() - 1], 1, "above every bound is +Inf");
    assert_eq!(counts.iter().sum::<u64>(), 1);
}

// A histogram needs sorted, distinct, positive bounds, matching the three bucket tables.
#[test]
fn bucket_constants_are_the_published_tables() {
    const EXPECTED_QUEUE: &[f64] = &[0.001, 0.005, 0.01, 0.05, 0.1, 0.25, 0.5, 1.0, 2.0];
    const EXPECTED_TTFT: &[f64] = &[0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 20.0, 30.0, 60.0];
    const EXPECTED_DURATION: &[f64] = &[
        0.1, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0, 120.0, 300.0, 600.0,
    ];

    for (name, bounds, expected) in [
        ("queue_wait", &QUEUE_BUCKETS[..], EXPECTED_QUEUE),
        ("ttft", &TTFT_BUCKETS[..], EXPECTED_TTFT),
        ("request_duration", &DURATION_BUCKETS[..], EXPECTED_DURATION),
    ] {
        assert_eq!(
            bounds, expected,
            "{name}: bounds differ from the published bucket layout"
        );
        assert!(
            bounds.iter().all(|b| b.is_finite() && *b > 0.0),
            "{name}: bounds are positive and finite"
        );
        assert!(
            bounds.windows(2).all(|w| w[0] < w[1]),
            "{name}: strictly increasing: {bounds:?}"
        );
    }
}

#[test]
fn histogram_ignores_negative_observations() {
    static NEGATIVE_BOUNDS: [f64; 2] = [1.0, 2.0];
    let histogram = Histogram::new(&NEGATIVE_BOUNDS);
    for v in [-1.0, -f64::MIN_POSITIVE, f64::MIN] {
        histogram.observe(v);
    }
    assert_eq!(histogram.count(), 0);
    assert_eq!(histogram.sum(), 0.0);
    assert!(histogram.bucket_counts().iter().all(|&c| c == 0));

    // A zero duration is legitimate and lands in the first bucket.
    histogram.observe(0.0);
    assert_eq!(histogram.count(), 1);
    assert_eq!(histogram.sum(), 0.0);
    assert_eq!(histogram.bucket_counts()[0], 1);
}

// The fast path of admission observes a queue wait of 0: it counts once and the sum stays where it
// was. Adding zero never changes the sum, so this passes whether or not `observe` skips the add; it
// pins that a zero is still counted.
#[test]
fn observe_zero_counts_once_and_leaves_the_sum_at_zero() {
    let histogram = Histogram::new(&QUEUE_BUCKETS);

    histogram.observe(0.0);
    assert_eq!(histogram.count(), 1);
    assert_eq!(
        histogram.bucket_counts()[0],
        1,
        "zero is in the first bucket"
    );
    assert_eq!(
        histogram.sum().to_bits(),
        0.0_f64.to_bits(),
        "a positive zero"
    );

    histogram.observe(-0.0);
    assert_eq!(
        histogram.count(),
        2,
        "a negative zero is a zero, not a negative"
    );
    assert_eq!(histogram.bucket_counts()[0], 2);
    assert_eq!(histogram.sum().to_bits(), 0.0_f64.to_bits());

    histogram.observe(0.25);
    histogram.observe(0.0);
    assert_eq!(histogram.count(), 4);
    assert_eq!(
        histogram.sum().to_bits(),
        0.25_f64.to_bits(),
        "zero adds nothing"
    );
}

#[test]
fn histogram_ignores_non_finite_observations() {
    static NON_FINITE_BOUNDS: [f64; 2] = [1.0, 2.0];
    let histogram = Histogram::new(&NON_FINITE_BOUNDS);
    for v in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
        histogram.observe(v);
    }
    assert_eq!(histogram.count(), 0);
    assert_eq!(histogram.sum(), 0.0);
    assert!(histogram.bucket_counts().iter().all(|&c| c == 0));

    histogram.observe(1.0);
    assert_eq!(histogram.count(), 1);
    assert_eq!(histogram.sum(), 1.0);
}

#[test]
fn clones_of_a_counter_share_its_value() {
    let counter = Counter::new();
    let alias = counter.clone();
    assert_eq!(counter.get(), 0);

    counter.inc();
    alias.inc();
    assert_eq!((counter.get(), alias.get()), (2, 2));
}

// The recorded duration is the time the clock moved between `start` and the drop, in seconds,
// and it lands in the bucket whose bound is the first one at or above it. Paused clock is
// scoped to this test only.
#[tokio::test(start_paused = true)]
async fn request_timer_records_marked_outcome_and_duration()
-> Result<(), Box<dyn std::error::Error>> {
    let metrics = Metrics::new();
    let mut timer = RequestTimer::start(&metrics, &StallMark::new());
    timer.mark(Outcome::Completed);

    tokio::time::advance(Duration::from_millis(1500)).await;
    drop(timer);

    for o in Outcome::ALL {
        let expected = u64::from(o == Outcome::Completed);
        assert_eq!(metrics.unrouted_requests(o), expected, "{o:?}");
    }
    let duration = metrics.unrouted_duration();
    assert_eq!(duration.count(), 1);
    assert!(
        (duration.sum() - 1.5).abs() < 0.01,
        "duration in seconds: {}",
        duration.sum()
    );
    // 1 s < 1.5 s <= 2.5 s.
    let slot = DURATION_BUCKETS
        .iter()
        .position(|bound| (*bound - 2.5).abs() < f64::EPSILON)
        .ok_or("DURATION_BUCKETS has no 2.5 s bound")?;
    let mut expected = vec![0_u64; DURATION_BUCKETS.len() + 1];
    expected[slot] = 1;
    assert_eq!(duration.bucket_counts(), expected);
    Ok(())
}
