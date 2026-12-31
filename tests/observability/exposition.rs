//! The exposition itself: its content type and families, the series across reloads and while
//! they drain, and the drain, reload and capacity gauges.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use pinchline::config::Config;
use pinchline::metrics::Outcome;
use tokio::sync::Notify;
use tokio::time::timeout;

use crate::common::{
    ConfigBuilder, FIRST, IO_TIMEOUT, Mock, SECOND, Step, TestResult, closed_port, finished,
    read_all_chunks, read_then, streaming_engine,
};
use crate::{
    Proxy, REQUESTS, STREAMING, chat, gated_engine, main_pool, open_stream, sending, series,
    silent_engine,
};

/// Every family of the exposition.
const FAMILIES: [&str; 27] = [
    "pinchline_build_info",
    "pinchline_connections_active",
    "pinchline_connections_accepted_total",
    "pinchline_accept_errors_total",
    "pinchline_requests_total",
    "pinchline_requests_in_flight",
    "pinchline_upstream_max_in_flight",
    "pinchline_queue_depth",
    "pinchline_queue_max_depth",
    "pinchline_queue_wait_seconds",
    "pinchline_ttft_seconds",
    "pinchline_request_duration_seconds",
    "pinchline_response_bytes_total",
    "pinchline_upstream_responses_total",
    "pinchline_upstream_connect_errors_total",
    "pinchline_upstream_ejections_total",
    "pinchline_upstream_health_checks_total",
    "pinchline_upstream_healthy",
    "pinchline_upstream_suspect",
    "pinchline_upstream_last_progress_timestamp_seconds",
    "pinchline_pool_fail_static",
    "pinchline_body_budget_used_bytes",
    "pinchline_body_budget_limit_bytes",
    "pinchline_config_reloads_total",
    "pinchline_config_last_reload_success_timestamp_seconds",
    "pinchline_log_lines_dropped_total",
    "pinchline_draining",
];

fn unix_seconds() -> TestResult<u64> {
    Ok(SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs())
}

// `GET /metrics` answers the text format of Prometheus with every family; any other method gets the
// `404` of an unknown admin path. Admin connections are not counted as data connections.
#[tokio::test]
async fn metrics_endpoint_returns_prometheus_content_type_and_rejects_non_get() -> TestResult {
    let engine = Mock::start(|_| read_then(Step::response(200, &[], b"ok")));
    let proxy = Proxy::start(
        &ConfigBuilder::new()
            .pool("main", &["m"], &[engine.addr()])
            .build(),
    )
    .await?;

    // Status and content type are asserted by `scrape`.
    let scrape = proxy.scrape().await?;

    for family in FAMILIES {
        assert!(
            scrape.families.contains(family),
            "`{family}` is missing from:\n{}",
            scrape.text
        );
    }
    let version = [("version", env!("CARGO_PKG_VERSION"))];
    assert_eq!(scrape.value("pinchline_build_info", &version)?, 1);
    assert_eq!(
        scrape.value("pinchline_connections_accepted_total", &[])?,
        0,
        "admin connections are not counted"
    );
    assert_eq!(scrape.value("pinchline_connections_active", &[])?, 0);

    for method in ["HEAD", "POST", "PUT", "DELETE"] {
        assert_eq!(
            proxy.admin_status(method, "/metrics").await?,
            404,
            "{method} /metrics"
        );
    }
    Ok(())
}

// Upstreams and a pool leave the configuration and come back while requests from before the swap
// are still running, one upstream moving to another pool and back: at no point does a series appear
// twice, and the pools and upstreams that are still busy keep their counts.
#[tokio::test]
async fn move_back_emits_no_duplicate_series() -> TestResult {
    let gates: [Arc<Notify>; 3] = std::array::from_fn(|_| Arc::default());
    let engines = [
        gated_engine(&gates[0]),
        gated_engine(&gates[1]),
        gated_engine(&gates[2]),
    ];
    let [one, two, three] = [engines[0].addr(), engines[1].addr(), engines[2].addr()];
    let before = ConfigBuilder::new()
        .pool("main", &["m"], &[one])
        .pool("extra", &["e"], &[two, three])
        .build();
    let proxy = Proxy::start(&before).await?;
    let mut on_main = open_stream(&proxy, "m").await?;
    let mut on_extra = open_stream(&proxy, "e").await?;
    let busy_two = proxy
        .handle
        .pools()
        .upstream(&two.to_string())
        .ok_or("the upstream is in the view")?
        .in_flight()
        == 1;
    let (busy, idle) = if busy_two { (two, three) } else { (three, two) };
    let (one, busy, idle) = (one.to_string(), busy.to_string(), idle.to_string());
    let in_flight = "pinchline_requests_in_flight";
    let on_one = [("pool", "main"), ("upstream", one.as_str())];
    let on_busy = [("pool", "extra"), ("upstream", busy.as_str())];

    // `main` drops its busy upstream and takes the idle one of `extra`, which goes away.
    let idle_addr: SocketAddr = idle.parse()?;
    proxy.reload(
        &ConfigBuilder::new()
            .pool("main", &["m"], &[idle_addr])
            .build(),
    )?;
    // Each scrape is refused by the parser if a series or a family appears twice.
    let away = proxy.scrape().await?;
    assert_eq!(away.value(in_flight, &on_one)?, 1);
    assert_eq!(away.value(in_flight, &on_busy)?, 1);
    let moved = [("pool", "main"), ("upstream", idle.as_str())];
    assert_eq!(away.value(in_flight, &moved)?, 0);
    assert_eq!(
        away.value("pinchline_queue_depth", &[("pool", "extra")])?,
        0
    );

    proxy.reload(&before)?;
    let back = proxy.scrape().await?;
    assert_eq!(back.value(in_flight, &on_one)?, 1);
    assert_eq!(back.value(in_flight, &on_busy)?, 1);
    let home = [("pool", "extra"), ("upstream", idle.as_str())];
    assert_eq!(back.value(in_flight, &home)?, 0);
    for pool in ["main", "extra"] {
        assert_eq!(
            back.value("pinchline_queue_wait_seconds_count", &[("pool", pool)])?,
            1,
            "`{pool}` kept the count of the request it admitted"
        );
    }

    for gate in &gates {
        gate.notify_one();
    }
    finished(&mut on_main).await?;
    finished(&mut on_extra).await?;
    Ok(())
}

// `pinchline_draining` is `0` while serving and `1` from the start of the drain, during which the
// admin listener keeps answering.
#[tokio::test]
async fn draining_gauge_tracks_phase() -> TestResult {
    let gate = Arc::new(Notify::new());
    let engine = gated_engine(&gate);
    let mut proxy = Proxy::start(
        &ConfigBuilder::new()
            .pool("main", &["m"], &[engine.addr()])
            .build(),
    )
    .await?;
    assert_eq!(proxy.scrape().await?.value("pinchline_draining", &[])?, 0);
    // A request in flight keeps the drain open.
    let mut stream = open_stream(&proxy, "m").await?;

    proxy.handle.start_drain()?;
    timeout(IO_TIMEOUT, async {
        while proxy.admin_status("GET", "/readyz").await? != 503 {
            tokio::task::yield_now().await;
        }
        TestResult::Ok(())
    })
    .await
    .map_err(|_late| "`/readyz` never turned 503")??;

    assert_eq!(proxy.scrape().await?.value("pinchline_draining", &[])?, 1);

    gate.notify_one();
    finished(&mut stream).await?;
    drop(stream);
    proxy.handle.shutdown().await?;
    Ok(())
}

// Reloads are counted by result, and the timestamp is that of the last successful one: `0` before
// it, the load at start not being one, and unmoved by a rejected one.
#[tokio::test]
async fn reload_counter_and_last_success_timestamp_are_exposed() -> TestResult {
    const RELOADS: &str = "pinchline_config_reloads_total";
    const LAST: &str = "pinchline_config_last_reload_success_timestamp_seconds";
    let success = [("result", "success")];
    let rejected = [("result", "rejected")];
    let engine = Mock::start(|_| read_then(Step::response(200, &[], b"ok")));
    let config = ConfigBuilder::new()
        .pool("main", &["m"], &[engine.addr()])
        .build();
    let proxy = Proxy::start(&config).await?;

    let start = proxy.scrape().await?;
    assert_eq!(start.value(RELOADS, &success)?, 0);
    assert_eq!(start.value(RELOADS, &rejected)?, 0);
    assert_eq!(start.value(LAST, &[])?, 0, "never");

    // Before any success, because a timestamp moved within the second of one would not show.
    let refuse = || {
        let unloadable = Config::parse("bogus = 1", &|_| None);
        proxy.handle.reloader().apply(unloadable)
    };
    assert!(refuse().is_err(), "a file that does not load is rejected");
    let refused = proxy.scrape().await?;
    assert_eq!(refused.value(RELOADS, &success)?, 0);
    assert_eq!(refused.value(RELOADS, &rejected)?, 1);
    assert_eq!(refused.value(LAST, &[])?, 0, "still never");

    let before = unix_seconds()?;
    proxy.reload(&config)?;
    let after = unix_seconds()?;
    let applied = proxy.scrape().await?;
    assert_eq!(applied.value(RELOADS, &success)?, 1);
    assert_eq!(applied.value(RELOADS, &rejected)?, 1);
    let stamp = applied.value(LAST, &[])?;
    assert!(
        (before..=after).contains(&stamp),
        "{stamp} is not in {before}..={after}"
    );

    assert!(refuse().is_err(), "rejected again, after a success");
    let refused = proxy.scrape().await?;
    assert_eq!(refused.value(RELOADS, &success)?, 1);
    assert_eq!(refused.value(RELOADS, &rejected)?, 2);
    assert_eq!(refused.value(LAST, &[])?, stamp);
    Ok(())
}

/// The configuration of the capacity test: pools of different caps and queue depths.
fn capacity_toml(chat: &[SocketAddr], cap: u32, depth: u32, embed: Option<SocketAddr>) -> String {
    let chat = chat
        .iter()
        .map(|addr| format!("\"http://{addr}\""))
        .collect::<Vec<_>>()
        .join(", ");
    let embed = embed.map_or_else(String::new, |addr| {
        format!(
            "[pools.embed]\nmodels = [\"e\"]\nupstreams = [\"http://{addr}\"]\n\
             max_in_flight = 7\nmax_queue_depth = 2\n"
        )
    });
    format!(
        "listen_addr = \"127.0.0.1:0\"\n\
         [pools.chat]\nmodels = [\"m\"]\nupstreams = [{chat}]\n\
         max_in_flight = {cap}\nmax_queue_depth = {depth}\n\
         {embed}[health_check]\nmode = \"off\"\n"
    )
}

// The two capacity gauges read the configuration that is serving. An upstream or a pool that a
// reload removed has none while it drains, although its other series are still there.
#[tokio::test]
async fn capacity_gauges_match_config_follow_reload_and_omit_draining() -> TestResult {
    const CAP: &str = "pinchline_upstream_max_in_flight";
    const DEPTH: &str = "pinchline_queue_max_depth";
    let gate = Arc::new(Notify::new());
    let idle = || Mock::start(|_| read_then(Step::response(200, &[], b"ok")));
    let (kept, removed) = (idle(), idle());
    let embed_engine = gated_engine(&gate);
    let embed = embed_engine.addr();
    let proxy = Proxy::start(&capacity_toml(
        &[kept.addr(), removed.addr()],
        3,
        5,
        Some(embed),
    ))
    .await?;
    let (kept_id, removed_id) = (kept.addr().to_string(), removed.addr().to_string());
    let embed_id = embed.to_string();
    let on_kept = [("pool", "chat"), ("upstream", kept_id.as_str())];
    let on_removed = [("pool", "chat"), ("upstream", removed_id.as_str())];
    let on_embed = [("pool", "embed"), ("upstream", embed_id.as_str())];

    let start = proxy.scrape().await?;
    assert_eq!(start.value(CAP, &on_kept)?, 3);
    assert_eq!(start.value(CAP, &on_removed)?, 3);
    assert_eq!(start.value(CAP, &on_embed)?, 7);
    assert_eq!(start.value(DEPTH, &[("pool", "chat")])?, 5);
    assert_eq!(start.value(DEPTH, &[("pool", "embed")])?, 2);

    // A stream keeps the pool `embed` alive once the reload has removed it.
    let mut stream = open_stream(&proxy, "e").await?;
    proxy.reload(&capacity_toml(&[kept.addr()], 4, 9, None))?;

    let reloaded = proxy.scrape().await?;
    assert_eq!(reloaded.value(CAP, &on_kept)?, 4);
    assert_eq!(reloaded.value(DEPTH, &[("pool", "chat")])?, 9);
    assert_eq!(
        reloaded.value("pinchline_requests_in_flight", &on_embed)?,
        1,
        "the draining pool is still observed"
    );
    assert_eq!(
        reloaded.value("pinchline_queue_depth", &[("pool", "embed")])?,
        0
    );
    assert_eq!(
        reloaded.label_sets(CAP),
        [series(CAP, &on_kept).1],
        "no cap for what is draining"
    );
    assert_eq!(
        reloaded.label_sets(DEPTH),
        [series(DEPTH, &[("pool", "chat")]).1],
        "no queue limit for what is draining"
    );

    gate.notify_one();
    finished(&mut stream).await?;
    Ok(())
}

// An upstream that left a pool that stayed, and a pool that left altogether, keep every series but
// the capacity gauges while a request is still on them, and count what ends there. With the last
// request their series go, and the pool that stayed keeps its counts.
#[tokio::test]
async fn draining_removed_upstream_and_pool_outcomes_appear_until_dropped() -> TestResult {
    const CAP: &str = "pinchline_upstream_max_in_flight";
    const DEPTH: &str = "pinchline_queue_max_depth";
    let leaving_gates: [Arc<Notify>; 2] = Default::default();
    let only_gates: [Arc<Notify>; 2] = Default::default();
    let leaving = streaming_engine(&leaving_gates);
    let only = streaming_engine(&only_gates);
    let kept = silent_engine();
    let proxy = Proxy::start(
        &ConfigBuilder::new()
            .pool("main", &["m"], &[leaving.addr()])
            .pool("gone", &["g"], &[only.addr()])
            .build(),
    )
    .await?;
    // One after the other: the `i`-th stream of an engine is on its `i`-th connection.
    let mut on_leaving = [
        open_stream(&proxy, "m").await?,
        open_stream(&proxy, "m").await?,
    ];
    let mut on_gone = [
        open_stream(&proxy, "g").await?,
        open_stream(&proxy, "g").await?,
    ];

    proxy.reload(
        &ConfigBuilder::new()
            .pool("main", &["m"], &[kept.addr()])
            .build(),
    )?;
    leaving_gates[0].notify_one();
    only_gates[0].notify_one();
    finished(&mut on_leaving[0]).await?;
    finished(&mut on_gone[0]).await?;

    let (leaving_id, only_id) = (leaving.addr().to_string(), only.addr().to_string());
    let kept_id = kept.addr().to_string();
    let relayed = u64::try_from(FIRST.len() + SECOND.len())?;
    let draining = proxy
        .scrape_until("one completed request on each draining", |scrape| {
            scrape.counted_as(Outcome::Completed).len() == 2
        })
        .await?;
    for (pool, upstream) in [("main", &leaving_id), ("gone", &only_id)] {
        let of_pool = [("pool", pool)];
        let of_upstream = [("pool", pool), ("upstream", upstream.as_str())];
        let completed = [("pool", pool), ("outcome", "completed")];
        let streamed = [("pool", pool), ("mode", "stream")];
        let accepted = [
            ("pool", pool),
            ("upstream", upstream.as_str()),
            ("class", "2xx"),
        ];
        for (name, labels, expected) in [
            (REQUESTS, &completed[..], 1),
            ("pinchline_request_duration_seconds_count", &streamed[..], 1),
            ("pinchline_response_bytes_total", &of_pool[..], relayed),
            ("pinchline_ttft_seconds_count", &of_upstream[..], 2),
            ("pinchline_upstream_responses_total", &accepted[..], 2),
            ("pinchline_requests_in_flight", &of_upstream[..], 1),
            ("pinchline_pool_fail_static", &of_pool[..], 0),
        ] {
            assert_eq!(draining.value(name, labels)?, expected, "{name} {labels:?}");
        }
    }
    let on_kept = [("pool", "main"), ("upstream", kept_id.as_str())];
    assert_eq!(
        draining.label_sets(CAP),
        [series(CAP, &on_kept).1],
        "no cap for what is draining"
    );
    assert_eq!(
        draining.label_sets(DEPTH),
        [series(DEPTH, &[("pool", "main")]).1],
        "no queue limit for what is draining"
    );

    leaving_gates[1].notify_one();
    only_gates[1].notify_one();
    finished(&mut on_leaving[1]).await?;
    finished(&mut on_gone[1]).await?;

    let drained = proxy
        .scrape_until("no series of what was removed", |scrape| {
            !scrape.has_label("pool", "gone") && !scrape.has_label("upstream", &leaving_id)
        })
        .await?;
    let streamed = [("pool", "main"), ("mode", "stream")];
    assert_eq!(
        drained.value(REQUESTS, &[("pool", "main"), ("outcome", "completed")])?,
        2
    );
    assert_eq!(
        drained.value("pinchline_request_duration_seconds_count", &streamed)?,
        2
    );
    assert_eq!(
        drained.value("pinchline_response_bytes_total", &[("pool", "main")])?,
        2 * relayed
    );
    Ok(())
}

// TTFT belongs to the upstream that sent the first token: after a connect retry the second one,
// and still that one if a reload has removed it before the token arrives.
#[tokio::test]
async fn ttft_recorded_on_serving_upstream_after_retry_and_while_draining() -> TestResult {
    const TTFT: &str = "pinchline_ttft_seconds_count";
    let gate = Arc::new(Notify::new());
    let held_back = Arc::clone(&gate);
    // The first connection stays open after its first token; the second holds its first token back.
    let live = Mock::start(move |idx| {
        read_then(if idx == 0 {
            vec![Step::SseHead, Step::Chunk(FIRST.to_vec()), Step::Hold]
        } else {
            vec![
                Step::SseHead,
                Step::WaitFor(Arc::clone(&held_back)),
                Step::Chunk(FIRST.to_vec()),
                Step::Chunk(SECOND.to_vec()),
                Step::EndChunks,
            ]
        })
    });
    let dead = closed_port()?;
    let spare = silent_engine();
    let proxy = Proxy::start(&main_pool(live.addr()).build()).await?;
    let _busy = open_stream(&proxy, "m").await?;
    // The refusing upstream is idle and `live` is not, so the next request tries it first.
    proxy.reload(
        &ConfigBuilder::new()
            .default_pool("main")
            .pool("main", &["m"], &[live.addr(), dead.addr()])
            .build(),
    )?;
    let mut retried = sending(&proxy, &chat(STREAMING)).await?;
    live.wait_accepted(2, IO_TIMEOUT).await?;

    let (live_id, dead_id) = (live.addr().to_string(), dead.addr().to_string());
    let on_live = [("pool", "main"), ("upstream", live_id.as_str())];
    let on_dead = [("pool", "main"), ("upstream", dead_id.as_str())];
    let waiting = proxy.scrape().await?;
    assert_eq!(
        waiting.value("pinchline_upstream_connect_errors_total", &on_dead)?,
        1,
        "the request was retried"
    );
    assert_eq!(waiting.value(TTFT, &on_live)?, 1, "no token yet");
    assert_eq!(waiting.value(TTFT, &on_dead)?, 0);

    proxy.reload(&main_pool(spare.addr()).build())?;
    gate.notify_one();
    assert_eq!(retried.read_head().await?.status, 200);
    assert_eq!(
        read_all_chunks(&mut retried).await?,
        [FIRST, SECOND].concat()
    );

    let served = proxy.scrape().await?;
    assert_eq!(served.value(TTFT, &on_live)?, 2, "on the draining upstream");
    let spare_id = spare.addr().to_string();
    let on_spare = [("pool", "main"), ("upstream", spare_id.as_str())];
    assert_eq!(served.value(TTFT, &on_spare)?, 0);
    Ok(())
}
