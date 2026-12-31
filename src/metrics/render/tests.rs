//! The Prometheus text exposition, rendered from a `Shared` driven by hand.
//!
//! No socket: connections, reloads and dropped lines are counted directly, and slots, checks,
//! ejections and queue positions come from the pools of the snapshot. Time is paused, so the age
//! of the last progress is exact.

use std::collections::HashSet;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::Poll;
use std::time::Duration;

use http::StatusCode;
use tokio::time::{Instant, advance};

use super::PIECE;
use crate::config::Config;
use crate::io::StallMark;
use crate::metrics::{AcceptKind, Metrics, Outcome, ReloadResult, RequestTimer};
use crate::pool::{CheckOutcome, Failure, Pool, Slot, Upstream};
use crate::state::{Reloader, Shared};
use crate::test_support::{minimal_config, poll_once, run_bounded};
use crate::upstream::ConnectError;

/// Three pools; the upstreams of `alpha` are listed out of numeric order on purpose.
const CONFIG: &str = r#"
listen_addr = "127.0.0.1:0"

[limits]
max_body_bytes = 1024
global_body_budget_bytes = 4096

[pools.gamma]
models = ["g"]
upstreams = ["http://127.0.0.1:9101"]
max_in_flight = 5
max_queue_depth = 0

[pools.alpha]
models = ["a"]
upstreams = ["http://127.0.0.1:8002", "http://127.0.0.1:8001"]
max_in_flight = 2
max_queue_depth = 3
[pools.alpha.health_check]
mode = "http"

[pools.beta]
models = ["b"]
upstreams = ["http://127.0.0.1:9001"]
max_in_flight = 1
max_queue_depth = 4
queue_timeout = "30s"

[health_check]
mode = "off"
"#;

/// The whole exposition of the state that `golden_exposition` builds, help wording removed.
const GOLDEN: &str = r#"# HELP pinchline_build_info
# TYPE pinchline_build_info gauge
pinchline_build_info{version="{version}"} 1
# HELP pinchline_connections_active
# TYPE pinchline_connections_active gauge
pinchline_connections_active 2
# HELP pinchline_connections_accepted_total
# TYPE pinchline_connections_accepted_total counter
pinchline_connections_accepted_total 5
# HELP pinchline_accept_errors_total
# TYPE pinchline_accept_errors_total counter
pinchline_accept_errors_total{kind="resource"} 1
pinchline_accept_errors_total{kind="other"} 3
# HELP pinchline_requests_total
# TYPE pinchline_requests_total counter
pinchline_requests_total{pool="-",outcome="completed"} 0
pinchline_requests_total{pool="-",outcome="client_aborted"} 1
pinchline_requests_total{pool="-",outcome="slow_reader"} 0
pinchline_requests_total{pool="-",outcome="rejected"} 1
pinchline_requests_total{pool="-",outcome="shed_queue_full"} 0
pinchline_requests_total{pool="-",outcome="shed_queue_timeout"} 0
pinchline_requests_total{pool="-",outcome="shed_body_budget"} 0
pinchline_requests_total{pool="-",outcome="shed_light_cap"} 0
pinchline_requests_total{pool="-",outcome="upstream_connect_failed"} 0
pinchline_requests_total{pool="-",outcome="upstream_ejected"} 0
pinchline_requests_total{pool="-",outcome="upstream_error"} 0
pinchline_requests_total{pool="-",outcome="ttft_timeout"} 0
pinchline_requests_total{pool="-",outcome="idle_timeout"} 0
pinchline_requests_total{pool="-",outcome="total_timeout"} 0
pinchline_requests_total{pool="-",outcome="shutdown"} 0
pinchline_requests_total{pool="alpha",outcome="completed"} 2
pinchline_requests_total{pool="alpha",outcome="client_aborted"} 0
pinchline_requests_total{pool="alpha",outcome="slow_reader"} 0
pinchline_requests_total{pool="alpha",outcome="rejected"} 0
pinchline_requests_total{pool="alpha",outcome="shed_queue_full"} 1
pinchline_requests_total{pool="alpha",outcome="shed_queue_timeout"} 0
pinchline_requests_total{pool="alpha",outcome="shed_body_budget"} 0
pinchline_requests_total{pool="alpha",outcome="shed_light_cap"} 0
pinchline_requests_total{pool="alpha",outcome="upstream_connect_failed"} 0
pinchline_requests_total{pool="alpha",outcome="upstream_ejected"} 0
pinchline_requests_total{pool="alpha",outcome="upstream_error"} 1
pinchline_requests_total{pool="alpha",outcome="ttft_timeout"} 0
pinchline_requests_total{pool="alpha",outcome="idle_timeout"} 0
pinchline_requests_total{pool="alpha",outcome="total_timeout"} 0
pinchline_requests_total{pool="alpha",outcome="shutdown"} 0
pinchline_requests_total{pool="beta",outcome="completed"} 0
pinchline_requests_total{pool="beta",outcome="client_aborted"} 0
pinchline_requests_total{pool="beta",outcome="slow_reader"} 0
pinchline_requests_total{pool="beta",outcome="rejected"} 0
pinchline_requests_total{pool="beta",outcome="shed_queue_full"} 0
pinchline_requests_total{pool="beta",outcome="shed_queue_timeout"} 0
pinchline_requests_total{pool="beta",outcome="shed_body_budget"} 0
pinchline_requests_total{pool="beta",outcome="shed_light_cap"} 0
pinchline_requests_total{pool="beta",outcome="upstream_connect_failed"} 0
pinchline_requests_total{pool="beta",outcome="upstream_ejected"} 0
pinchline_requests_total{pool="beta",outcome="upstream_error"} 0
pinchline_requests_total{pool="beta",outcome="ttft_timeout"} 0
pinchline_requests_total{pool="beta",outcome="idle_timeout"} 1
pinchline_requests_total{pool="beta",outcome="total_timeout"} 0
pinchline_requests_total{pool="beta",outcome="shutdown"} 0
pinchline_requests_total{pool="gamma",outcome="completed"} 0
pinchline_requests_total{pool="gamma",outcome="client_aborted"} 0
pinchline_requests_total{pool="gamma",outcome="slow_reader"} 0
pinchline_requests_total{pool="gamma",outcome="rejected"} 0
pinchline_requests_total{pool="gamma",outcome="shed_queue_full"} 0
pinchline_requests_total{pool="gamma",outcome="shed_queue_timeout"} 0
pinchline_requests_total{pool="gamma",outcome="shed_body_budget"} 0
pinchline_requests_total{pool="gamma",outcome="shed_light_cap"} 0
pinchline_requests_total{pool="gamma",outcome="upstream_connect_failed"} 0
pinchline_requests_total{pool="gamma",outcome="upstream_ejected"} 0
pinchline_requests_total{pool="gamma",outcome="upstream_error"} 0
pinchline_requests_total{pool="gamma",outcome="ttft_timeout"} 0
pinchline_requests_total{pool="gamma",outcome="idle_timeout"} 0
pinchline_requests_total{pool="gamma",outcome="total_timeout"} 0
pinchline_requests_total{pool="gamma",outcome="shutdown"} 0
# HELP pinchline_requests_in_flight
# TYPE pinchline_requests_in_flight gauge
pinchline_requests_in_flight{pool="alpha",upstream="127.0.0.1:8002"} 0
pinchline_requests_in_flight{pool="alpha",upstream="127.0.0.1:8001"} 2
pinchline_requests_in_flight{pool="beta",upstream="127.0.0.1:9001"} 1
pinchline_requests_in_flight{pool="gamma",upstream="127.0.0.1:9101"} 0
# HELP pinchline_upstream_max_in_flight
# TYPE pinchline_upstream_max_in_flight gauge
pinchline_upstream_max_in_flight{pool="alpha",upstream="127.0.0.1:8002"} 2
pinchline_upstream_max_in_flight{pool="alpha",upstream="127.0.0.1:8001"} 2
pinchline_upstream_max_in_flight{pool="beta",upstream="127.0.0.1:9001"} 1
pinchline_upstream_max_in_flight{pool="gamma",upstream="127.0.0.1:9101"} 5
# HELP pinchline_queue_depth
# TYPE pinchline_queue_depth gauge
pinchline_queue_depth{pool="alpha"} 0
pinchline_queue_depth{pool="beta"} 1
pinchline_queue_depth{pool="gamma"} 0
# HELP pinchline_queue_max_depth
# TYPE pinchline_queue_max_depth gauge
pinchline_queue_max_depth{pool="alpha"} 3
pinchline_queue_max_depth{pool="beta"} 4
pinchline_queue_max_depth{pool="gamma"} 0
# HELP pinchline_queue_wait_seconds
# TYPE pinchline_queue_wait_seconds histogram
pinchline_queue_wait_seconds_bucket{pool="alpha",le="0.001"} 0
pinchline_queue_wait_seconds_bucket{pool="alpha",le="0.005"} 1
pinchline_queue_wait_seconds_bucket{pool="alpha",le="0.01"} 1
pinchline_queue_wait_seconds_bucket{pool="alpha",le="0.05"} 1
pinchline_queue_wait_seconds_bucket{pool="alpha",le="0.1"} 1
pinchline_queue_wait_seconds_bucket{pool="alpha",le="0.25"} 2
pinchline_queue_wait_seconds_bucket{pool="alpha",le="0.5"} 2
pinchline_queue_wait_seconds_bucket{pool="alpha",le="1"} 3
pinchline_queue_wait_seconds_bucket{pool="alpha",le="2"} 3
pinchline_queue_wait_seconds_bucket{pool="alpha",le="+Inf"} 4
pinchline_queue_wait_seconds_sum{pool="alpha"} 5.001953125
pinchline_queue_wait_seconds_count{pool="alpha"} 4
pinchline_queue_wait_seconds_bucket{pool="beta",le="0.001"} 1
pinchline_queue_wait_seconds_bucket{pool="beta",le="0.005"} 1
pinchline_queue_wait_seconds_bucket{pool="beta",le="0.01"} 1
pinchline_queue_wait_seconds_bucket{pool="beta",le="0.05"} 1
pinchline_queue_wait_seconds_bucket{pool="beta",le="0.1"} 1
pinchline_queue_wait_seconds_bucket{pool="beta",le="0.25"} 1
pinchline_queue_wait_seconds_bucket{pool="beta",le="0.5"} 1
pinchline_queue_wait_seconds_bucket{pool="beta",le="1"} 1
pinchline_queue_wait_seconds_bucket{pool="beta",le="2"} 1
pinchline_queue_wait_seconds_bucket{pool="beta",le="+Inf"} 1
pinchline_queue_wait_seconds_sum{pool="beta"} 0
pinchline_queue_wait_seconds_count{pool="beta"} 1
pinchline_queue_wait_seconds_bucket{pool="gamma",le="0.001"} 3
pinchline_queue_wait_seconds_bucket{pool="gamma",le="0.005"} 3
pinchline_queue_wait_seconds_bucket{pool="gamma",le="0.01"} 3
pinchline_queue_wait_seconds_bucket{pool="gamma",le="0.05"} 3
pinchline_queue_wait_seconds_bucket{pool="gamma",le="0.1"} 3
pinchline_queue_wait_seconds_bucket{pool="gamma",le="0.25"} 3
pinchline_queue_wait_seconds_bucket{pool="gamma",le="0.5"} 3
pinchline_queue_wait_seconds_bucket{pool="gamma",le="1"} 3
pinchline_queue_wait_seconds_bucket{pool="gamma",le="2"} 3
pinchline_queue_wait_seconds_bucket{pool="gamma",le="+Inf"} 3
pinchline_queue_wait_seconds_sum{pool="gamma"} 0
pinchline_queue_wait_seconds_count{pool="gamma"} 3
# HELP pinchline_ttft_seconds
# TYPE pinchline_ttft_seconds histogram
pinchline_ttft_seconds_bucket{pool="alpha",upstream="127.0.0.1:8002",le="0.05"} 0
pinchline_ttft_seconds_bucket{pool="alpha",upstream="127.0.0.1:8002",le="0.1"} 0
pinchline_ttft_seconds_bucket{pool="alpha",upstream="127.0.0.1:8002",le="0.25"} 0
pinchline_ttft_seconds_bucket{pool="alpha",upstream="127.0.0.1:8002",le="0.5"} 0
pinchline_ttft_seconds_bucket{pool="alpha",upstream="127.0.0.1:8002",le="1"} 0
pinchline_ttft_seconds_bucket{pool="alpha",upstream="127.0.0.1:8002",le="2.5"} 0
pinchline_ttft_seconds_bucket{pool="alpha",upstream="127.0.0.1:8002",le="5"} 0
pinchline_ttft_seconds_bucket{pool="alpha",upstream="127.0.0.1:8002",le="10"} 0
pinchline_ttft_seconds_bucket{pool="alpha",upstream="127.0.0.1:8002",le="20"} 0
pinchline_ttft_seconds_bucket{pool="alpha",upstream="127.0.0.1:8002",le="30"} 0
pinchline_ttft_seconds_bucket{pool="alpha",upstream="127.0.0.1:8002",le="60"} 0
pinchline_ttft_seconds_bucket{pool="alpha",upstream="127.0.0.1:8002",le="+Inf"} 0
pinchline_ttft_seconds_sum{pool="alpha",upstream="127.0.0.1:8002"} 0
pinchline_ttft_seconds_count{pool="alpha",upstream="127.0.0.1:8002"} 0
pinchline_ttft_seconds_bucket{pool="alpha",upstream="127.0.0.1:8001",le="0.05"} 0
pinchline_ttft_seconds_bucket{pool="alpha",upstream="127.0.0.1:8001",le="0.1"} 0
pinchline_ttft_seconds_bucket{pool="alpha",upstream="127.0.0.1:8001",le="0.25"} 1
pinchline_ttft_seconds_bucket{pool="alpha",upstream="127.0.0.1:8001",le="0.5"} 1
pinchline_ttft_seconds_bucket{pool="alpha",upstream="127.0.0.1:8001",le="1"} 2
pinchline_ttft_seconds_bucket{pool="alpha",upstream="127.0.0.1:8001",le="2.5"} 2
pinchline_ttft_seconds_bucket{pool="alpha",upstream="127.0.0.1:8001",le="5"} 2
pinchline_ttft_seconds_bucket{pool="alpha",upstream="127.0.0.1:8001",le="10"} 2
pinchline_ttft_seconds_bucket{pool="alpha",upstream="127.0.0.1:8001",le="20"} 2
pinchline_ttft_seconds_bucket{pool="alpha",upstream="127.0.0.1:8001",le="30"} 2
pinchline_ttft_seconds_bucket{pool="alpha",upstream="127.0.0.1:8001",le="60"} 2
pinchline_ttft_seconds_bucket{pool="alpha",upstream="127.0.0.1:8001",le="+Inf"} 2
pinchline_ttft_seconds_sum{pool="alpha",upstream="127.0.0.1:8001"} 1
pinchline_ttft_seconds_count{pool="alpha",upstream="127.0.0.1:8001"} 2
pinchline_ttft_seconds_bucket{pool="beta",upstream="127.0.0.1:9001",le="0.05"} 0
pinchline_ttft_seconds_bucket{pool="beta",upstream="127.0.0.1:9001",le="0.1"} 0
pinchline_ttft_seconds_bucket{pool="beta",upstream="127.0.0.1:9001",le="0.25"} 0
pinchline_ttft_seconds_bucket{pool="beta",upstream="127.0.0.1:9001",le="0.5"} 0
pinchline_ttft_seconds_bucket{pool="beta",upstream="127.0.0.1:9001",le="1"} 0
pinchline_ttft_seconds_bucket{pool="beta",upstream="127.0.0.1:9001",le="2.5"} 0
pinchline_ttft_seconds_bucket{pool="beta",upstream="127.0.0.1:9001",le="5"} 1
pinchline_ttft_seconds_bucket{pool="beta",upstream="127.0.0.1:9001",le="10"} 1
pinchline_ttft_seconds_bucket{pool="beta",upstream="127.0.0.1:9001",le="20"} 1
pinchline_ttft_seconds_bucket{pool="beta",upstream="127.0.0.1:9001",le="30"} 1
pinchline_ttft_seconds_bucket{pool="beta",upstream="127.0.0.1:9001",le="60"} 1
pinchline_ttft_seconds_bucket{pool="beta",upstream="127.0.0.1:9001",le="+Inf"} 1
pinchline_ttft_seconds_sum{pool="beta",upstream="127.0.0.1:9001"} 4
pinchline_ttft_seconds_count{pool="beta",upstream="127.0.0.1:9001"} 1
pinchline_ttft_seconds_bucket{pool="gamma",upstream="127.0.0.1:9101",le="0.05"} 0
pinchline_ttft_seconds_bucket{pool="gamma",upstream="127.0.0.1:9101",le="0.1"} 0
pinchline_ttft_seconds_bucket{pool="gamma",upstream="127.0.0.1:9101",le="0.25"} 0
pinchline_ttft_seconds_bucket{pool="gamma",upstream="127.0.0.1:9101",le="0.5"} 0
pinchline_ttft_seconds_bucket{pool="gamma",upstream="127.0.0.1:9101",le="1"} 0
pinchline_ttft_seconds_bucket{pool="gamma",upstream="127.0.0.1:9101",le="2.5"} 0
pinchline_ttft_seconds_bucket{pool="gamma",upstream="127.0.0.1:9101",le="5"} 0
pinchline_ttft_seconds_bucket{pool="gamma",upstream="127.0.0.1:9101",le="10"} 0
pinchline_ttft_seconds_bucket{pool="gamma",upstream="127.0.0.1:9101",le="20"} 0
pinchline_ttft_seconds_bucket{pool="gamma",upstream="127.0.0.1:9101",le="30"} 0
pinchline_ttft_seconds_bucket{pool="gamma",upstream="127.0.0.1:9101",le="60"} 0
pinchline_ttft_seconds_bucket{pool="gamma",upstream="127.0.0.1:9101",le="+Inf"} 0
pinchline_ttft_seconds_sum{pool="gamma",upstream="127.0.0.1:9101"} 0
pinchline_ttft_seconds_count{pool="gamma",upstream="127.0.0.1:9101"} 0
# HELP pinchline_request_duration_seconds
# TYPE pinchline_request_duration_seconds histogram
pinchline_request_duration_seconds_bucket{pool="-",mode="unary",le="0.1"} 0
pinchline_request_duration_seconds_bucket{pool="-",mode="unary",le="0.5"} 1
pinchline_request_duration_seconds_bucket{pool="-",mode="unary",le="1"} 2
pinchline_request_duration_seconds_bucket{pool="-",mode="unary",le="2.5"} 2
pinchline_request_duration_seconds_bucket{pool="-",mode="unary",le="5"} 2
pinchline_request_duration_seconds_bucket{pool="-",mode="unary",le="10"} 2
pinchline_request_duration_seconds_bucket{pool="-",mode="unary",le="30"} 2
pinchline_request_duration_seconds_bucket{pool="-",mode="unary",le="60"} 2
pinchline_request_duration_seconds_bucket{pool="-",mode="unary",le="120"} 2
pinchline_request_duration_seconds_bucket{pool="-",mode="unary",le="300"} 2
pinchline_request_duration_seconds_bucket{pool="-",mode="unary",le="600"} 2
pinchline_request_duration_seconds_bucket{pool="-",mode="unary",le="+Inf"} 2
pinchline_request_duration_seconds_sum{pool="-",mode="unary"} 1
pinchline_request_duration_seconds_count{pool="-",mode="unary"} 2
pinchline_request_duration_seconds_bucket{pool="alpha",mode="stream",le="0.1"} 0
pinchline_request_duration_seconds_bucket{pool="alpha",mode="stream",le="0.5"} 0
pinchline_request_duration_seconds_bucket{pool="alpha",mode="stream",le="1"} 0
pinchline_request_duration_seconds_bucket{pool="alpha",mode="stream",le="2.5"} 2
pinchline_request_duration_seconds_bucket{pool="alpha",mode="stream",le="5"} 2
pinchline_request_duration_seconds_bucket{pool="alpha",mode="stream",le="10"} 2
pinchline_request_duration_seconds_bucket{pool="alpha",mode="stream",le="30"} 2
pinchline_request_duration_seconds_bucket{pool="alpha",mode="stream",le="60"} 2
pinchline_request_duration_seconds_bucket{pool="alpha",mode="stream",le="120"} 2
pinchline_request_duration_seconds_bucket{pool="alpha",mode="stream",le="300"} 2
pinchline_request_duration_seconds_bucket{pool="alpha",mode="stream",le="600"} 2
pinchline_request_duration_seconds_bucket{pool="alpha",mode="stream",le="+Inf"} 2
pinchline_request_duration_seconds_sum{pool="alpha",mode="stream"} 3
pinchline_request_duration_seconds_count{pool="alpha",mode="stream"} 2
pinchline_request_duration_seconds_bucket{pool="alpha",mode="unary",le="0.1"} 0
pinchline_request_duration_seconds_bucket{pool="alpha",mode="unary",le="0.5"} 1
pinchline_request_duration_seconds_bucket{pool="alpha",mode="unary",le="1"} 2
pinchline_request_duration_seconds_bucket{pool="alpha",mode="unary",le="2.5"} 2
pinchline_request_duration_seconds_bucket{pool="alpha",mode="unary",le="5"} 2
pinchline_request_duration_seconds_bucket{pool="alpha",mode="unary",le="10"} 2
pinchline_request_duration_seconds_bucket{pool="alpha",mode="unary",le="30"} 2
pinchline_request_duration_seconds_bucket{pool="alpha",mode="unary",le="60"} 2
pinchline_request_duration_seconds_bucket{pool="alpha",mode="unary",le="120"} 2
pinchline_request_duration_seconds_bucket{pool="alpha",mode="unary",le="300"} 2
pinchline_request_duration_seconds_bucket{pool="alpha",mode="unary",le="600"} 2
pinchline_request_duration_seconds_bucket{pool="alpha",mode="unary",le="+Inf"} 2
pinchline_request_duration_seconds_sum{pool="alpha",mode="unary"} 1
pinchline_request_duration_seconds_count{pool="alpha",mode="unary"} 2
pinchline_request_duration_seconds_bucket{pool="beta",mode="stream",le="0.1"} 0
pinchline_request_duration_seconds_bucket{pool="beta",mode="stream",le="0.5"} 0
pinchline_request_duration_seconds_bucket{pool="beta",mode="stream",le="1"} 0
pinchline_request_duration_seconds_bucket{pool="beta",mode="stream",le="2.5"} 1
pinchline_request_duration_seconds_bucket{pool="beta",mode="stream",le="5"} 1
pinchline_request_duration_seconds_bucket{pool="beta",mode="stream",le="10"} 1
pinchline_request_duration_seconds_bucket{pool="beta",mode="stream",le="30"} 1
pinchline_request_duration_seconds_bucket{pool="beta",mode="stream",le="60"} 1
pinchline_request_duration_seconds_bucket{pool="beta",mode="stream",le="120"} 1
pinchline_request_duration_seconds_bucket{pool="beta",mode="stream",le="300"} 1
pinchline_request_duration_seconds_bucket{pool="beta",mode="stream",le="600"} 1
pinchline_request_duration_seconds_bucket{pool="beta",mode="stream",le="+Inf"} 1
pinchline_request_duration_seconds_sum{pool="beta",mode="stream"} 1.5
pinchline_request_duration_seconds_count{pool="beta",mode="stream"} 1
pinchline_request_duration_seconds_bucket{pool="beta",mode="unary",le="0.1"} 0
pinchline_request_duration_seconds_bucket{pool="beta",mode="unary",le="0.5"} 0
pinchline_request_duration_seconds_bucket{pool="beta",mode="unary",le="1"} 0
pinchline_request_duration_seconds_bucket{pool="beta",mode="unary",le="2.5"} 0
pinchline_request_duration_seconds_bucket{pool="beta",mode="unary",le="5"} 0
pinchline_request_duration_seconds_bucket{pool="beta",mode="unary",le="10"} 0
pinchline_request_duration_seconds_bucket{pool="beta",mode="unary",le="30"} 0
pinchline_request_duration_seconds_bucket{pool="beta",mode="unary",le="60"} 0
pinchline_request_duration_seconds_bucket{pool="beta",mode="unary",le="120"} 0
pinchline_request_duration_seconds_bucket{pool="beta",mode="unary",le="300"} 0
pinchline_request_duration_seconds_bucket{pool="beta",mode="unary",le="600"} 0
pinchline_request_duration_seconds_bucket{pool="beta",mode="unary",le="+Inf"} 0
pinchline_request_duration_seconds_sum{pool="beta",mode="unary"} 0
pinchline_request_duration_seconds_count{pool="beta",mode="unary"} 0
pinchline_request_duration_seconds_bucket{pool="gamma",mode="stream",le="0.1"} 0
pinchline_request_duration_seconds_bucket{pool="gamma",mode="stream",le="0.5"} 0
pinchline_request_duration_seconds_bucket{pool="gamma",mode="stream",le="1"} 0
pinchline_request_duration_seconds_bucket{pool="gamma",mode="stream",le="2.5"} 0
pinchline_request_duration_seconds_bucket{pool="gamma",mode="stream",le="5"} 0
pinchline_request_duration_seconds_bucket{pool="gamma",mode="stream",le="10"} 0
pinchline_request_duration_seconds_bucket{pool="gamma",mode="stream",le="30"} 0
pinchline_request_duration_seconds_bucket{pool="gamma",mode="stream",le="60"} 0
pinchline_request_duration_seconds_bucket{pool="gamma",mode="stream",le="120"} 0
pinchline_request_duration_seconds_bucket{pool="gamma",mode="stream",le="300"} 0
pinchline_request_duration_seconds_bucket{pool="gamma",mode="stream",le="600"} 0
pinchline_request_duration_seconds_bucket{pool="gamma",mode="stream",le="+Inf"} 0
pinchline_request_duration_seconds_sum{pool="gamma",mode="stream"} 0
pinchline_request_duration_seconds_count{pool="gamma",mode="stream"} 0
pinchline_request_duration_seconds_bucket{pool="gamma",mode="unary",le="0.1"} 0
pinchline_request_duration_seconds_bucket{pool="gamma",mode="unary",le="0.5"} 0
pinchline_request_duration_seconds_bucket{pool="gamma",mode="unary",le="1"} 0
pinchline_request_duration_seconds_bucket{pool="gamma",mode="unary",le="2.5"} 0
pinchline_request_duration_seconds_bucket{pool="gamma",mode="unary",le="5"} 0
pinchline_request_duration_seconds_bucket{pool="gamma",mode="unary",le="10"} 0
pinchline_request_duration_seconds_bucket{pool="gamma",mode="unary",le="30"} 0
pinchline_request_duration_seconds_bucket{pool="gamma",mode="unary",le="60"} 0
pinchline_request_duration_seconds_bucket{pool="gamma",mode="unary",le="120"} 0
pinchline_request_duration_seconds_bucket{pool="gamma",mode="unary",le="300"} 0
pinchline_request_duration_seconds_bucket{pool="gamma",mode="unary",le="600"} 0
pinchline_request_duration_seconds_bucket{pool="gamma",mode="unary",le="+Inf"} 0
pinchline_request_duration_seconds_sum{pool="gamma",mode="unary"} 0
pinchline_request_duration_seconds_count{pool="gamma",mode="unary"} 0
# HELP pinchline_response_bytes_total
# TYPE pinchline_response_bytes_total counter
pinchline_response_bytes_total{pool="alpha"} 121
pinchline_response_bytes_total{pool="beta"} 7
pinchline_response_bytes_total{pool="gamma"} 0
# HELP pinchline_upstream_responses_total
# TYPE pinchline_upstream_responses_total counter
pinchline_upstream_responses_total{pool="alpha",upstream="127.0.0.1:8002",class="2xx"} 0
pinchline_upstream_responses_total{pool="alpha",upstream="127.0.0.1:8002",class="4xx"} 0
pinchline_upstream_responses_total{pool="alpha",upstream="127.0.0.1:8002",class="5xx"} 3
pinchline_upstream_responses_total{pool="alpha",upstream="127.0.0.1:8002",class="other"} 0
pinchline_upstream_responses_total{pool="alpha",upstream="127.0.0.1:8001",class="2xx"} 2
pinchline_upstream_responses_total{pool="alpha",upstream="127.0.0.1:8001",class="4xx"} 1
pinchline_upstream_responses_total{pool="alpha",upstream="127.0.0.1:8001",class="5xx"} 0
pinchline_upstream_responses_total{pool="alpha",upstream="127.0.0.1:8001",class="other"} 1
pinchline_upstream_responses_total{pool="beta",upstream="127.0.0.1:9001",class="2xx"} 1
pinchline_upstream_responses_total{pool="beta",upstream="127.0.0.1:9001",class="4xx"} 0
pinchline_upstream_responses_total{pool="beta",upstream="127.0.0.1:9001",class="5xx"} 0
pinchline_upstream_responses_total{pool="beta",upstream="127.0.0.1:9001",class="other"} 0
pinchline_upstream_responses_total{pool="gamma",upstream="127.0.0.1:9101",class="2xx"} 0
pinchline_upstream_responses_total{pool="gamma",upstream="127.0.0.1:9101",class="4xx"} 0
pinchline_upstream_responses_total{pool="gamma",upstream="127.0.0.1:9101",class="5xx"} 0
pinchline_upstream_responses_total{pool="gamma",upstream="127.0.0.1:9101",class="other"} 0
# HELP pinchline_upstream_connect_errors_total
# TYPE pinchline_upstream_connect_errors_total counter
pinchline_upstream_connect_errors_total{pool="alpha",upstream="127.0.0.1:8002"} 3
pinchline_upstream_connect_errors_total{pool="alpha",upstream="127.0.0.1:8001"} 0
pinchline_upstream_connect_errors_total{pool="beta",upstream="127.0.0.1:9001"} 0
pinchline_upstream_connect_errors_total{pool="gamma",upstream="127.0.0.1:9101"} 0
# HELP pinchline_upstream_ejections_total
# TYPE pinchline_upstream_ejections_total counter
pinchline_upstream_ejections_total{pool="alpha",upstream="127.0.0.1:8002",reason="connect"} 1
pinchline_upstream_ejections_total{pool="alpha",upstream="127.0.0.1:8002",reason="no_progress"} 0
pinchline_upstream_ejections_total{pool="alpha",upstream="127.0.0.1:8002",reason="check"} 0
pinchline_upstream_ejections_total{pool="alpha",upstream="127.0.0.1:8002",reason="trial"} 0
pinchline_upstream_ejections_total{pool="alpha",upstream="127.0.0.1:8001",reason="connect"} 0
pinchline_upstream_ejections_total{pool="alpha",upstream="127.0.0.1:8001",reason="no_progress"} 0
pinchline_upstream_ejections_total{pool="alpha",upstream="127.0.0.1:8001",reason="check"} 0
pinchline_upstream_ejections_total{pool="alpha",upstream="127.0.0.1:8001",reason="trial"} 0
pinchline_upstream_ejections_total{pool="beta",upstream="127.0.0.1:9001",reason="connect"} 0
pinchline_upstream_ejections_total{pool="beta",upstream="127.0.0.1:9001",reason="no_progress"} 0
pinchline_upstream_ejections_total{pool="beta",upstream="127.0.0.1:9001",reason="check"} 0
pinchline_upstream_ejections_total{pool="beta",upstream="127.0.0.1:9001",reason="trial"} 0
pinchline_upstream_ejections_total{pool="gamma",upstream="127.0.0.1:9101",reason="connect"} 0
pinchline_upstream_ejections_total{pool="gamma",upstream="127.0.0.1:9101",reason="no_progress"} 1
pinchline_upstream_ejections_total{pool="gamma",upstream="127.0.0.1:9101",reason="check"} 0
pinchline_upstream_ejections_total{pool="gamma",upstream="127.0.0.1:9101",reason="trial"} 0
# HELP pinchline_upstream_health_checks_total
# TYPE pinchline_upstream_health_checks_total counter
pinchline_upstream_health_checks_total{pool="alpha",upstream="127.0.0.1:8002",result="ok"} 0
pinchline_upstream_health_checks_total{pool="alpha",upstream="127.0.0.1:8002",result="fail"} 0
pinchline_upstream_health_checks_total{pool="alpha",upstream="127.0.0.1:8002",result="inconclusive"} 0
pinchline_upstream_health_checks_total{pool="alpha",upstream="127.0.0.1:8001",result="ok"} 2
pinchline_upstream_health_checks_total{pool="alpha",upstream="127.0.0.1:8001",result="fail"} 1
pinchline_upstream_health_checks_total{pool="alpha",upstream="127.0.0.1:8001",result="inconclusive"} 3
pinchline_upstream_health_checks_total{pool="beta",upstream="127.0.0.1:9001",result="ok"} 0
pinchline_upstream_health_checks_total{pool="beta",upstream="127.0.0.1:9001",result="fail"} 0
pinchline_upstream_health_checks_total{pool="beta",upstream="127.0.0.1:9001",result="inconclusive"} 0
pinchline_upstream_health_checks_total{pool="gamma",upstream="127.0.0.1:9101",result="ok"} 0
pinchline_upstream_health_checks_total{pool="gamma",upstream="127.0.0.1:9101",result="fail"} 0
pinchline_upstream_health_checks_total{pool="gamma",upstream="127.0.0.1:9101",result="inconclusive"} 0
# HELP pinchline_upstream_healthy
# TYPE pinchline_upstream_healthy gauge
pinchline_upstream_healthy{pool="alpha",upstream="127.0.0.1:8002"} 0
pinchline_upstream_healthy{pool="alpha",upstream="127.0.0.1:8001"} 1
pinchline_upstream_healthy{pool="beta",upstream="127.0.0.1:9001"} 1
pinchline_upstream_healthy{pool="gamma",upstream="127.0.0.1:9101"} 0
# HELP pinchline_upstream_suspect
# TYPE pinchline_upstream_suspect gauge
pinchline_upstream_suspect{pool="alpha",upstream="127.0.0.1:8002"} 0
pinchline_upstream_suspect{pool="alpha",upstream="127.0.0.1:8001"} 1
pinchline_upstream_suspect{pool="beta",upstream="127.0.0.1:9001"} 0
pinchline_upstream_suspect{pool="gamma",upstream="127.0.0.1:9101"} 0
# HELP pinchline_upstream_last_progress_timestamp_seconds
# TYPE pinchline_upstream_last_progress_timestamp_seconds gauge
pinchline_upstream_last_progress_timestamp_seconds{pool="alpha",upstream="127.0.0.1:8002"} 0
pinchline_upstream_last_progress_timestamp_seconds{pool="alpha",upstream="127.0.0.1:8001"} 0
pinchline_upstream_last_progress_timestamp_seconds{pool="beta",upstream="127.0.0.1:9001"} 1700000008.750
pinchline_upstream_last_progress_timestamp_seconds{pool="gamma",upstream="127.0.0.1:9101"} 0
# HELP pinchline_pool_fail_static
# TYPE pinchline_pool_fail_static gauge
pinchline_pool_fail_static{pool="alpha"} 0
pinchline_pool_fail_static{pool="beta"} 0
pinchline_pool_fail_static{pool="gamma"} 1
# HELP pinchline_body_budget_used_bytes
# TYPE pinchline_body_budget_used_bytes gauge
pinchline_body_budget_used_bytes 1234
# HELP pinchline_body_budget_limit_bytes
# TYPE pinchline_body_budget_limit_bytes gauge
pinchline_body_budget_limit_bytes 4096
# HELP pinchline_config_reloads_total
# TYPE pinchline_config_reloads_total counter
pinchline_config_reloads_total{result="success"} 0
pinchline_config_reloads_total{result="rejected"} 2
# HELP pinchline_config_last_reload_success_timestamp_seconds
# TYPE pinchline_config_last_reload_success_timestamp_seconds gauge
pinchline_config_last_reload_success_timestamp_seconds 0
# HELP pinchline_log_lines_dropped_total
# TYPE pinchline_log_lines_dropped_total counter
pinchline_log_lines_dropped_total 7
# HELP pinchline_draining
# TYPE pinchline_draining gauge
pinchline_draining 1
"#;

/// A wall-clock reading for `render`, in milliseconds since the Unix epoch.
fn unix_ms(ms: u64) -> Duration {
    Duration::from_millis(ms)
}

/// Polls after which [`rendered`] gives up, far above the pieces of the longest text here.
const MAX_POLLS: usize = 10_000;

/// Renders `shared` to the end, and returns the text and the number of polls it took.
///
/// # Panics
///
/// After [`MAX_POLLS`] polls, so a render that never finishes fails its test instead of hanging it.
fn rendered(shared: &Shared, unix_now: Duration) -> (String, usize) {
    let mut rendering = pin!(super::render(shared, unix_now));
    for polls in 1..=MAX_POLLS {
        if let Poll::Ready(text) = poll_once(rendering.as_mut()) {
            return (text, polls);
        }
    }
    panic!("the render is still pending after {MAX_POLLS} polls: it does not finish");
}

/// The text of [`rendered`].
fn render(shared: &Shared, unix_now: Duration) -> String {
    rendered(shared, unix_now).0
}

/// `text` with the wording of every `# HELP` line removed, which is not a contract.
fn without_help(text: &str) -> String {
    text.split('\n')
        .map(|line| match line.strip_prefix("# HELP ") {
            Some(rest) => format!("# HELP {}", rest.split(' ').next().unwrap_or_default()),
            None => line.to_owned(),
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// The value, as written, of the sample whose name and labels are exactly `series`.
fn sample<'a>(text: &'a str, series: &str) -> &'a str {
    text.lines()
        .find_map(|line| line.strip_prefix(series)?.strip_prefix(' '))
        .unwrap_or_else(|| panic!("no sample `{series}` in:\n{text}"))
}

/// A slot on the upstream of a two-upstream `pool` that is not at index `other`.
fn slot_beside(pool: &Pool, other: usize) -> Slot {
    pool.try_pick_excluding(&pool.upstreams()[other])
        .expect("the other upstream has a free slot")
}

/// Drives the two upstreams of `alpha` and returns the slots left open.
///
/// The first is ejected for `connect`. The second keeps two slots and records two passed, three
/// inconclusive and one failed check.
fn drive_alpha(alpha: &Pool) -> Vec<Slot> {
    for _ in 0..3 {
        slot_beside(alpha, 1).record_connect(Err(&ConnectError::Connect));
    }
    let held = vec![slot_beside(alpha, 0), slot_beside(alpha, 0)];
    let checked = &alpha.upstreams()[1];
    let outcomes = [
        CheckOutcome::Passed,
        CheckOutcome::Passed,
        CheckOutcome::Inconclusive,
        CheckOutcome::Inconclusive,
        CheckOutcome::Inconclusive,
        // Last, so the upstream is left suspect.
        CheckOutcome::Failed,
    ];
    for outcome in outcomes {
        alpha
            .check(checked, Instant::now(), Duration::from_secs(10))
            .expect("an idle Healthy upstream of an `http` pool is checked")
            .finish(outcome);
    }
    // Waits of the queue: an exact binary fraction each, one of them on a bucket bound.
    for wait in [0.001_953_125, 0.25, 0.75, 4.0] {
        alpha.state().queue_wait().observe(wait);
    }
    held
}

/// Ejects the one upstream of `gamma` for `no_progress`, then promotes it to probation.
///
/// It is then neither healthy nor ejected, so the pool stays fail-static.
async fn drive_gamma(gamma: &Pool) {
    for _ in 0..3 {
        gamma
            .admit_slot()
            .await
            .expect("a free slot")
            .record_failure(Failure::Broken);
    }
    gamma.upstreams()[0].promote_for_test(u64::MAX, false);
}

/// Ends requests on every route and counts response heads on the upstreams.
///
/// They end 250 ms, 750 ms and 1.5 s after they all started. `gamma` sees neither.
///
/// Every duration and TTFT is a binary fraction of a second, so the sums are exact.
async fn drive_requests(shared: &Shared, alpha: &Pool, beta: &Pool) {
    let start = || RequestTimer::start(&shared.metrics, &StallMark::new());
    let [second, first] = alpha.upstreams() else {
        panic!("two upstreams, as configured");
    };
    let other = &beta.upstreams()[0];

    // No pool: refused before routing, and left by its client.
    let mut refused = start();
    refused.mark(Outcome::Rejected);
    let abandoned = start();

    // A pool and no upstream: shed before admission.
    let mut shed = start();
    shed.set_pool(alpha.shared_state());
    shed.mark(Outcome::ShedQueueFull);

    let served = |upstream: &Arc<Upstream>, outcome, ttft_ms: Option<u64>, bytes| {
        let mut timer = start();
        timer.set_upstream(upstream);
        if let Some(ms) = ttft_ms {
            timer.observe_ttft(Duration::from_millis(ms));
        }
        timer.add_bytes(bytes);
        timer.mark(outcome);
        timer
    };
    let failed = served(second, Outcome::UpstreamError, None, 20);
    let fast = served(first, Outcome::Completed, Some(250), 100);
    let slow = served(first, Outcome::Completed, Some(750), 1);
    let stalled = served(other, Outcome::IdleTimeout, Some(4_000), 7);

    advance(Duration::from_millis(250)).await;
    drop((refused, shed));
    advance(Duration::from_millis(500)).await;
    drop((abandoned, failed));
    advance(Duration::from_millis(750)).await;
    drop((fast, slow, stalled));

    for (upstream, statuses) in [
        (first, &[200_u16, 201, 404, 302][..]),
        (second, &[500, 502, 503][..]),
        (other, &[200][..]),
    ] {
        for status in statuses {
            upstream.record_response(StatusCode::from_u16(*status).expect("a valid status"));
        }
    }
}

/// Counts what the process counts outside any pool.
fn drive_process(shared: &Shared) {
    let metrics = &shared.metrics;
    metrics.active_gauge().inc();
    metrics.active_gauge().inc();
    (0..5).for_each(|_| metrics.accepted_counter().inc());
    metrics.error_counter(AcceptKind::Resource).inc();
    (0..3).for_each(|_| metrics.error_counter(AcceptKind::Other).inc());
    metrics.record_reload(ReloadResult::Rejected);
    metrics.record_reload(ReloadResult::Rejected);
    (0..7).for_each(|_| metrics.log_lines_dropped().inc());
    // The forced stop, the last phase: it counts as draining too.
    shared.announce_stopping();
}

// Every family of the exposition, byte for byte: names, types, labels and their order, sample
// order (pools by name, upstreams as configured, label values in their canonical order), zeros
// included, and the final newline.
#[test]
fn golden_exposition() {
    run_bounded(|| async {
        let config = Config::parse(CONFIG, &|_| None).expect("a valid configuration");
        let shared = Shared::new(&config);
        let snapshot = shared.snapshot.load_full();
        let [alpha, beta, gamma] = snapshot.pools.as_slice() else {
            panic!("three pools, in name order");
        };

        drive_process(&shared);
        // Before the progress below, whose age the text shows.
        drive_requests(&shared, alpha, beta).await;
        let _reserved = shared
            .body_budget
            .try_reserve(1234)
            .expect("within the budget");
        let _held = drive_alpha(alpha);
        drive_gamma(gamma).await;
        // One slot that made progress 1.5 s ago, and one request queued behind it.
        let mut slot = beta.admit_slot().await.expect("a free slot");
        slot.record_progress();
        let mut waiting = pin!(beta.admit_slot());
        assert!(poll_once(waiting.as_mut()).is_pending(), "queued");
        advance(Duration::from_millis(1_500)).await;

        let text = render(&shared, unix_ms(1_700_000_010_250));

        let actual = without_help(&text);
        let expected = GOLDEN.replace("{version}", env!("CARGO_PKG_VERSION"));
        for (number, (got, want)) in actual.lines().zip(expected.lines()).enumerate() {
            assert_eq!(got, want, "line {} of:\n{text}", number + 1);
        }
        assert_eq!(actual, expected, "the whole text");
    });
}

/// Two pools, of which `pool` comes and goes with its upstream.
///
/// `spare` always holds the upstream on port 8002. The one on port 8001 sits in `pool`, which
/// exists only for as long as it has an upstream.
fn moving_config(pool: &str) -> Config {
    let spare = match pool {
        "spare" => r#""http://127.0.0.1:8002", "http://127.0.0.1:8001""#,
        _ => r#""http://127.0.0.1:8002""#,
    };
    let mut text = format!(
        "listen_addr = \"127.0.0.1:0\"\n\n[health_check]\nmode = \"off\"\n\n\
         [pools.spare]\nmodels = [\"s\"]\nupstreams = [{spare}]\nmax_in_flight = 4\n"
    );
    if pool != "spare" {
        text.push_str(
            "\n[pools.main]\nmodels = [\"m\"]\nupstreams = [\"http://127.0.0.1:8001\"]\n\
             max_in_flight = 4\n",
        );
    }
    Config::parse(text.as_str(), &|_| None).expect("a valid configuration")
}

/// The `pool` label of each sample of `family`, in the order written.
fn pools_of<'a>(text: &'a str, family: &str) -> Vec<&'a str> {
    text.lines()
        .filter_map(|line| line.strip_prefix(family)?.strip_prefix("{pool=\""))
        .filter_map(|rest| rest.split('"').next())
        .collect()
}

/// The series of every sample of `text`: its name and labels.
fn series_of(text: &str) -> Vec<&str> {
    text.lines()
        .filter(|line| !line.starts_with('#'))
        .map(|line| line.rsplit_once(' ').expect("a sample has a value").0)
        .collect()
}

// A request that still holds the snapshot from before a reload can be admitted after it, on the
// instance its upstream had in the pool it has since left. Moving the upstream back must take that
// instance up again: a second one would write every series of the upstream twice.
#[test]
fn a_request_admitted_before_a_move_emits_no_duplicate_series() {
    run_bounded(|| async {
        let reloader = Reloader::new(&moving_config("main"), Metrics::new());
        let before = reloader.shared().snapshot.load_full();
        let main = before
            .pools
            .iter()
            .find(|pool| pool.state().name().as_str() == "main")
            .expect("pool `main`");

        // The upstream is idle, so the move gives it a new instance in `spare`.
        reloader
            .apply(Ok(moving_config("spare")))
            .expect("the reload applies");
        let _admitted = main.admit_slot().await.expect("a free slot");

        let held = r#"pinchline_requests_in_flight{pool="main",upstream="127.0.0.1:8001"}"#;
        let moved = r#"pinchline_requests_in_flight{pool="spare",upstream="127.0.0.1:8001"}"#;
        let text = render(reloader.shared(), unix_ms(0));
        assert_eq!(sample(&text, held), "1", "the pool it left still shows it");
        assert_eq!(sample(&text, moved), "0");
        // The snapshot lists `main` last, as it is draining; the text goes by name.
        assert_eq!(pools_of(&text, "pinchline_queue_depth"), ["main", "spare"]);
        assert_eq!(
            pools_of(&text, "pinchline_requests_in_flight"),
            ["main", "spare", "spare"]
        );

        reloader
            .apply(Ok(moving_config("main")))
            .expect("the reload applies");

        let text = render(reloader.shared(), unix_ms(0));
        let series = series_of(&text);
        let mut seen = HashSet::new();
        for one in &series {
            assert!(seen.insert(*one), "`{one}` is written twice in:\n{text}");
        }
        assert_eq!(sample(&text, held), "1", "the request is still counted");
    });
}

/// The cumulative buckets and the `_count` of the queue-wait histogram of the pool `main`.
fn queue_wait_of(text: &str) -> (Vec<u64>, u64) {
    let number = |value: &str| value.parse::<u64>().expect("a count is an integer");
    let buckets = [
        "0.001", "0.005", "0.01", "0.05", "0.1", "0.25", "0.5", "1", "2", "+Inf",
    ]
    .iter()
    .map(|le| {
        let series = format!(r#"pinchline_queue_wait_seconds_bucket{{pool="main",le="{le}"}}"#);
        number(sample(text, &series))
    })
    .collect();
    let count = sample(text, r#"pinchline_queue_wait_seconds_count{pool="main"}"#);
    (buckets, number(count))
}

/// Sets its flag when dropped, so a failed assertion does not leave a thread spinning.
struct StopOnDrop<'a>(&'a AtomicBool);

impl Drop for StopOnDrop<'_> {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Relaxed);
    }
}

// Bounds are inclusive and buckets cumulative, and `_count` is the `+Inf` bucket of the same read,
// also while another thread observes.
#[test]
fn histogram_buckets_are_cumulative_and_inf_matches_count() {
    let shared = Shared::new(&minimal_config(&["m"], &["http://127.0.0.1:8001"], ""));
    let snapshot = shared.snapshot.load_full();
    let histogram = snapshot.pool(0).state().queue_wait();
    for wait in [0.0, 0.001, 0.0011, 0.005, 1.0, 2.0, 2.5, 600.0] {
        histogram.observe(wait);
    }

    let (buckets, count) = queue_wait_of(&render(&shared, unix_ms(0)));

    assert_eq!(buckets, [2, 4, 4, 4, 4, 4, 4, 5, 6, 8]);
    assert_eq!(count, 8);

    let stop = AtomicBool::new(false);
    std::thread::scope(|scope| {
        let _stop = StopOnDrop(&stop);
        scope.spawn(|| {
            while !stop.load(Ordering::Relaxed) {
                for wait in [0.0, 0.02, 0.3, 3.0] {
                    histogram.observe(wait);
                }
            }
        });
        while histogram.count() == 8 {
            std::thread::yield_now();
        }
        for _ in 0..2_000 {
            let (buckets, count) = queue_wait_of(&render(&shared, unix_ms(0)));
            assert!(buckets.is_sorted(), "cumulative: {buckets:?}");
            assert_eq!(buckets.last(), Some(&count), "`+Inf` is `_count`");
        }
    });
}

// `0` until the first progress; after it, the wall clock given to `render` minus the age of the
// progress, with three decimals. There is no stored wall-clock copy, so a clock that steps back
// moves the value back.
#[test]
fn last_progress_is_zero_until_the_first_and_follows_the_wall_clock() {
    run_bounded(|| async {
        let shared = Shared::new(&minimal_config(&["m"], &["http://127.0.0.1:8001"], ""));
        let snapshot = shared.snapshot.load_full();
        let value = |now: u64| {
            let text = render(&shared, unix_ms(now));
            let series = concat!(
                "pinchline_upstream_last_progress_timestamp_seconds",
                r#"{pool="main",upstream="127.0.0.1:8001"}"#
            );
            sample(&text, series).to_owned()
        };
        assert_eq!(value(1_700_000_000_000), "0", "never");
        advance(Duration::from_secs(10)).await;
        assert_eq!(value(1_700_000_010_000), "0", "still never");

        let mut slot = snapshot.pool(0).admit_slot().await.expect("a free slot");
        slot.record_progress();
        assert_eq!(value(1_700_000_000_000), "1700000000.000");
        assert_eq!(value(1_700_000_000_007), "1700000000.007");

        advance(Duration::from_millis(2_250)).await;
        assert_eq!(value(1_700_000_002_250), "1700000000.000", "it stays put");
        assert_eq!(
            value(1_600_000_000_000),
            "1599999997.750",
            "the clock stepped back"
        );
        assert_eq!(value(1_000), "0.000", "a wall clock behind the age");

        slot.record_progress();
        drop(slot);
        assert_eq!(
            value(1_700_000_005_000),
            "1700000005.000",
            "new progress, still shown once the request has ended"
        );
    });
}

// Every poll is bounded, so a scrape of a large configuration does not hold its thread. The
// allowance over a piece is what one pool or upstream can write before the check.
#[test]
fn a_long_text_is_written_in_bounded_pieces() {
    let urls: Vec<String> = (0..100)
        .map(|index| format!("http://127.0.0.1:{}", 8001 + index))
        .collect();
    let urls: Vec<&str> = urls.iter().map(String::as_str).collect();
    let shared = Shared::new(&minimal_config(&["m"], &urls, ""));

    let (text, polls) = rendered(&shared, unix_ms(0));

    assert!(text.len() > 10 * PIECE, "{} bytes", text.len());
    assert!(
        polls >= text.len() / (PIECE + 4 * 1024),
        "{polls} polls for {} bytes",
        text.len()
    );
}

// The clock is read once, before the first piece: a pause does not age a timestamp, and progress
// made during one has no age instead of a negative one.
#[test]
fn a_pause_does_not_move_last_progress() {
    run_bounded(|| async {
        let urls: Vec<String> = (0..100)
            .map(|index| format!("http://127.0.0.1:{}", 8001 + index))
            .collect();
        let urls: Vec<&str> = urls.iter().map(String::as_str).collect();
        let shared = Shared::new(&minimal_config(&["m"], &urls, ""));
        let snapshot = shared.snapshot.load_full();
        let pool = snapshot.pool(0);
        let mut before = pool.admit_slot().await.expect("a free slot");
        before.record_progress();

        let mut rendering = pin!(super::render(&shared, unix_ms(1_700_000_000_000)));
        assert!(poll_once(rendering.as_mut()).is_pending(), "paused");
        advance(Duration::from_secs(3)).await;
        let mut during = pool.admit_slot().await.expect("a free slot");
        during.record_progress();
        let text = loop {
            if let Poll::Ready(text) = poll_once(rendering.as_mut()) {
                break text;
            }
        };

        for slot in [&before, &during] {
            let series = format!(
                r#"pinchline_upstream_last_progress_timestamp_seconds{{pool="main",upstream="{}"}}"#,
                slot.upstream().config().identity().as_str()
            );
            assert_eq!(sample(&text, &series), "1700000000.000");
        }
        assert!(
            !Arc::ptr_eq(before.upstream(), during.upstream()),
            "two upstreams"
        );
    });
}
