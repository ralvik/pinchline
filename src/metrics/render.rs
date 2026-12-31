//! The Prometheus text exposition (format 0.0.4) that `GET /metrics` answers.
//!
//! Nothing here is on the data path: a scrape reads the counters that requests and checks
//! already keep. Every figure is read on its own, so the text is not a point-in-time snapshot.

use std::fmt::{Display, Write as _};
use std::sync::Arc;
use std::time::Duration;

use tokio::time::Instant;

use super::{AcceptKind, Histogram, Metrics, Outcome, ReloadResult, RequestMode, StatusClass};
use crate::pool::{CheckResult, Pool, PoolState, Reason, State, Upstream};
use crate::state::{Phase, Shared};

/// The `pool` label of the requests that ended before they had a pool.
///
/// The configuration refuses a pool of this name.
pub(super) const NO_POOL: &str = "-";

/// Bytes written between two pauses.
///
/// About 25 us of work on a 2.1 GHz Xeon, and under 80 us at the 99th percentile. Without the
/// pauses, a text for 10 pools and 50 upstreams (190 KiB) would hold its thread for 0.3 to 0.5 ms.
const PIECE: usize = 16 * 1024;

/// Renders every metric family of `shared`, ending with a newline.
///
/// Pools and upstreams that a reload removed are included for as long as something holds them,
/// except in the two capacity gauges, which describe the serving configuration. `unix_now` is the
/// wall clock since the Unix epoch, against which the age of the last progress becomes a
/// timestamp.
///
/// The text is written in pieces, and the future yields between them, so a scrape never holds its
/// thread for the whole text. Dropping the future discards the text.
pub(crate) async fn render(shared: &Shared, unix_now: Duration) -> String {
    // Read next to `unix_now`, not after a pause: their distance is an error in every timestamp.
    let now = Instant::now();
    let snapshot = shared.snapshot.load_full();
    // Collected once: an entry held here stays in every family of this text, whereas a second
    // walk could find a draining one dropped and leave some of its series out. The sorts are
    // stable, so the upstreams of a pool keep the order of the configuration.
    let mut pools: Vec<Arc<PoolState>> = snapshot.live_pools().collect();
    pools.sort_by(|a, b| a.name().cmp(b.name()));
    let mut upstreams: Vec<Arc<Upstream>> = snapshot.live_upstreams().collect();
    upstreams.sort_by(|a, b| a.pool_name().cmp(b.pool_name()));

    let mut text = Text::default();
    connection_families(&mut text, &shared.metrics);
    outcome_family(&mut text, &shared.metrics, &pools).await;
    load_families(&mut text, &snapshot.pools, &pools, &upstreams).await;
    response_families(&mut text, &shared.metrics, &pools, &upstreams).await;
    upstream_counter_families(&mut text, &upstreams).await;
    health_families(&mut text, &pools, &upstreams, now, unix_now).await;
    process_families(&mut text, shared);
    text.out
}

/// The build and the data listener.
fn connection_families(text: &mut Text, metrics: &Metrics) {
    text.family(
        "pinchline_build_info",
        "gauge",
        "Version of the running proxy.",
    );
    text.sample(
        "pinchline_build_info",
        &[("version", env!("CARGO_PKG_VERSION"))],
        1,
    );
    text.scalar(
        "pinchline_connections_active",
        "gauge",
        "Data connections open.",
        metrics.connections_active(),
    );
    text.scalar(
        "pinchline_connections_accepted_total",
        "counter",
        "Data connections accepted.",
        metrics.connections_accepted(),
    );
    let name = "pinchline_accept_errors_total";
    text.family(name, "counter", "Errors on the data listener.");
    for kind in AcceptKind::ALL {
        text.sample(name, &[("kind", kind.label())], metrics.accept_errors(kind));
    }
}

/// How requests ended, those that never had a pool first.
async fn outcome_family(text: &mut Text, metrics: &Metrics, pools: &[Arc<PoolState>]) {
    let name = "pinchline_requests_total";
    text.family(name, "counter", "Requests ended.");
    for outcome in Outcome::ALL {
        let labels = [("pool", NO_POOL), ("outcome", outcome.label())];
        text.sample(name, &labels, metrics.unrouted_requests(outcome));
    }
    text.each(pools, |text, pool| {
        for outcome in Outcome::ALL {
            let labels = [("pool", pool.name().as_str()), ("outcome", outcome.label())];
            text.sample(name, &labels, pool.requests(outcome));
        }
    })
    .await;
}

/// How full the upstreams and the queues are, and how long requests waited.
async fn load_families(
    text: &mut Text,
    active: &[Pool],
    pools: &[Arc<PoolState>],
    upstreams: &[Arc<Upstream>],
) {
    text.per_upstream(
        "pinchline_requests_in_flight",
        "gauge",
        "Slots held.",
        upstreams,
        Upstream::in_flight,
    )
    .await;
    let name = "pinchline_upstream_max_in_flight";
    text.family(name, "gauge", "Slots configured per upstream.");
    for pool in active {
        text.each(pool.upstreams(), |text, upstream| {
            text.sample(name, &upstream_labels(upstream), pool.max_in_flight());
        })
        .await;
    }
    text.per_pool(
        "pinchline_queue_depth",
        "gauge",
        "Requests waiting in the pool queue.",
        pools,
        PoolState::queued,
    )
    .await;
    let name = "pinchline_queue_max_depth";
    text.family(name, "gauge", "Places configured in the pool queue.");
    text.each(active, |text, pool| {
        let labels = [("pool", pool.state().name().as_str())];
        text.sample(name, &labels, pool.max_queue_depth());
    })
    .await;
    let name = "pinchline_queue_wait_seconds";
    text.family(name, "histogram", "Time admitted requests spent queued.");
    text.each(pools, |text, pool| {
        text.histogram(name, &[("pool", pool.name().as_str())], pool.queue_wait());
    })
    .await;
}

/// How long the engines and the requests took, and what was relayed.
async fn response_families(
    text: &mut Text,
    metrics: &Metrics,
    pools: &[Arc<PoolState>],
    upstreams: &[Arc<Upstream>],
) {
    let name = "pinchline_ttft_seconds";
    text.family(name, "histogram", "Time to the first data chunk.");
    text.each(upstreams, |text, upstream| {
        text.histogram(name, &upstream_labels(upstream), upstream.ttft());
    })
    .await;
    let name = "pinchline_request_duration_seconds";
    text.family(name, "histogram", "Duration of ended requests.");
    let unary = [("pool", NO_POOL), ("mode", RequestMode::Unary.label())];
    text.histogram(name, &unary, metrics.unrouted_duration());
    text.each(pools, |text, pool| {
        for mode in RequestMode::ALL {
            let labels = [("pool", pool.name().as_str()), ("mode", mode.label())];
            text.histogram(name, &labels, pool.request_duration(mode));
        }
    })
    .await;
    text.per_pool(
        "pinchline_response_bytes_total",
        "counter",
        "Response body bytes relayed.",
        pools,
        PoolState::response_bytes,
    )
    .await;
    let name = "pinchline_upstream_responses_total";
    text.family(name, "counter", "Response heads of client requests.");
    text.each(upstreams, |text, upstream| {
        let [pool, id] = upstream_labels(upstream);
        for class in StatusClass::ALL {
            let labels = [pool, id, ("class", class.label())];
            text.sample(name, &labels, upstream.responses(class));
        }
    })
    .await;
}

/// What has happened to each upstream.
async fn upstream_counter_families(text: &mut Text, upstreams: &[Arc<Upstream>]) {
    text.per_upstream(
        "pinchline_upstream_connect_errors_total",
        "counter",
        "Failed connect attempts.",
        upstreams,
        Upstream::connect_errors,
    )
    .await;
    let name = "pinchline_upstream_ejections_total";
    text.family(name, "counter", "Ejections of the upstream.");
    text.each(upstreams, |text, upstream| {
        let [pool, id] = upstream_labels(upstream);
        for reason in Reason::ALL {
            let labels = [pool, id, ("reason", reason.label())];
            text.sample(name, &labels, upstream.ejections(reason));
        }
    })
    .await;
    let name = "pinchline_upstream_health_checks_total";
    text.family(name, "counter", "Active health checks.");
    text.each(upstreams, |text, upstream| {
        let [pool, id] = upstream_labels(upstream);
        for result in CheckResult::ALL {
            let labels = [pool, id, ("result", result.label())];
            text.sample(name, &labels, upstream.health_checks(result));
        }
    })
    .await;
}

/// The health of each upstream and pool.
async fn health_families(
    text: &mut Text,
    pools: &[Arc<PoolState>],
    upstreams: &[Arc<Upstream>],
    now: Instant,
    unix_now: Duration,
) {
    text.per_upstream(
        "pinchline_upstream_healthy",
        "gauge",
        "Whether the upstream is Healthy.",
        upstreams,
        |upstream| u8::from(upstream.state() == State::Healthy),
    )
    .await;
    text.per_upstream(
        "pinchline_upstream_suspect",
        "gauge",
        "Whether selection takes the upstream last.",
        upstreams,
        |upstream| u8::from(upstream.suspect()),
    )
    .await;
    text.per_upstream(
        "pinchline_upstream_last_progress_timestamp_seconds",
        "gauge",
        "Unix time of the last progress, 0 before the first.",
        upstreams,
        // Derived at each scrape, with no stored wall-clock copy that a clock stepping back
        // would leave in the future.
        |upstream| match upstream.since_last_progress(now) {
            Some(age) => {
                let at = unix_now.saturating_sub(age);
                format!("{}.{:03}", at.as_secs(), at.subsec_millis())
            }
            None => "0".to_owned(),
        },
    )
    .await;
    text.per_pool(
        "pinchline_pool_fail_static",
        "gauge",
        "Whether the pool has no Healthy upstream.",
        pools,
        |pool| u8::from(pool.fail_static()),
    )
    .await;
}

/// What belongs to no pool: the body budget, reloads, the log and the drain.
fn process_families(text: &mut Text, shared: &Shared) {
    let metrics = &shared.metrics;
    text.scalar(
        "pinchline_body_budget_used_bytes",
        "gauge",
        "Bytes reserved for request bodies.",
        shared.body_budget.used(),
    );
    text.scalar(
        "pinchline_body_budget_limit_bytes",
        "gauge",
        "Limit of the request body budget.",
        shared.body_budget.limit().get(),
    );
    let name = "pinchline_config_reloads_total";
    text.family(name, "counter", "Configuration reloads.");
    for result in ReloadResult::ALL {
        let labels = [("result", result.label())];
        text.sample(name, &labels, metrics.config_reloads(result));
    }
    text.scalar(
        "pinchline_config_last_reload_success_timestamp_seconds",
        "gauge",
        "Unix time of the last successful reload, 0 before the first.",
        metrics.config_last_reload_success_seconds(),
    );
    text.scalar(
        "pinchline_log_lines_dropped_total",
        "counter",
        "Log lines dropped because the log queue was full.",
        metrics.log_lines_dropped().get(),
    );
    text.scalar(
        "pinchline_draining",
        "gauge",
        "Whether the proxy is draining.",
        u8::from(shared.phase.get() != Phase::Serving),
    );
}

/// The `pool` and `upstream` labels of a series of `upstream`.
fn upstream_labels(upstream: &Upstream) -> [(&str, &str); 2] {
    [
        ("pool", upstream.pool_name().as_str()),
        ("upstream", upstream.config().identity().as_str()),
    ]
}

/// The exposition being written.
///
/// Label values go out unescaped: pool names are `[a-z0-9_-]`, upstreams are validated
/// `host:port`, and the rest are constants, so none holds a character that needs escaping.
#[derive(Default)]
struct Text {
    out: String,
    /// Length of `out` at the last pause.
    paused_at: usize,
}

impl Text {
    /// Writes each of `items`, letting the other tasks of this thread run after every [`PIECE`].
    ///
    /// Every pool and upstream is written through here, so none can miss the pause.
    async fn each<T>(&mut self, items: &[T], write: impl Fn(&mut Self, &T)) {
        for item in items {
            write(self, item);
            if self.out.len() - self.paused_at >= PIECE {
                self.paused_at = self.out.len();
                tokio::task::yield_now().await;
            }
        }
    }

    /// Opens the block of a family, whose samples must be the ones written next.
    fn family(&mut self, name: &str, kind: &str, help: &str) {
        for part in [
            "# HELP ",
            name,
            " ",
            help,
            "\n# TYPE ",
            name,
            " ",
            kind,
            "\n",
        ] {
            self.out.push_str(part);
        }
    }

    fn sample(&mut self, name: &str, labels: &[(&str, &str)], value: impl Display) {
        self.out.push_str(name);
        if !labels.is_empty() {
            let mut separator = "{";
            for (key, label) in labels {
                for part in [separator, key, "=\"", label, "\""] {
                    self.out.push_str(part);
                }
                separator = ",";
            }
            self.out.push('}');
        }
        // Writing to a `String` cannot fail.
        let _ = writeln!(self.out, " {value}");
    }

    /// A family of one sample without labels.
    fn scalar(&mut self, name: &str, kind: &str, help: &str, value: impl Display) {
        self.family(name, kind, help);
        self.sample(name, &[], value);
    }

    /// A family with one sample for each of `pools`.
    async fn per_pool<V: Display>(
        &mut self,
        name: &str,
        kind: &str,
        help: &str,
        pools: &[Arc<PoolState>],
        value: impl Fn(&PoolState) -> V,
    ) {
        self.family(name, kind, help);
        self.each(pools, |text, pool| {
            text.sample(name, &[("pool", pool.name().as_str())], value(pool));
        })
        .await;
    }

    /// A family with one sample for each of `upstreams`.
    async fn per_upstream<V: Display>(
        &mut self,
        name: &str,
        kind: &str,
        help: &str,
        upstreams: &[Arc<Upstream>],
        value: impl Fn(&Upstream) -> V,
    ) {
        self.family(name, kind, help);
        self.each(upstreams, |text, upstream| {
            text.sample(name, &upstream_labels(upstream), value(upstream));
        })
        .await;
    }

    /// The buckets, sum and count of one histogram, inside the open family `name`.
    fn histogram(&mut self, name: &str, labels: &[(&str, &str)], histogram: &Histogram) {
        let bounds = histogram.bounds().iter().map(ToString::to_string);
        let bucket = format!("{name}_bucket");
        // `_count` is the running total of this one read, so it equals the `+Inf` bucket even
        // while observations are in flight.
        let mut count = 0;
        for (le, in_bucket) in bounds
            .chain(["+Inf".to_owned()])
            .zip(histogram.bucket_counts())
        {
            count += in_bucket;
            let with_le: Vec<(&str, &str)> = labels
                .iter()
                .copied()
                .chain([("le", le.as_str())])
                .collect();
            self.sample(&bucket, &with_le, count);
        }
        self.sample(&format!("{name}_sum"), labels, histogram.sum());
        self.sample(&format!("{name}_count"), labels, count);
    }
}

#[cfg(test)]
mod tests;
