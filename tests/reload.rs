//! Reload on a serving proxy: requests in flight finish on the snapshot they started with, `Pools`
//! counts what still drains, and a new connection reads the reloaded values.
//!
//! The proxy runs in-process on one current-thread runtime, bound to port 0, in front of mock
//! engines whose SSE streams stay open until the test opens their gate. A reload is applied
//! through the `Reloader` of the `Server`, the entry point `SIGHUP` also uses (the signal itself
//! is in `tests/cli/reload_signals.rs`). Time is never paused and nothing sleeps: every wait is an
//! event under the 5 s bound of the harness, which only tells "never" from "late".

mod common;

use std::sync::Arc;
use std::time::Duration;

use common::{
    ConfigBuilder, IO_TIMEOUT, Mock, RawClient, Step, TestResult, eventually, finished, read_then,
    send_stream, start_proxy, started, streaming_engine,
};
use pinchline::metrics::Outcome;
use pinchline::state::Error;
use tokio::sync::Notify;
use tokio::time::timeout;

fn gates(count: usize) -> Vec<Arc<Notify>> {
    (0..count).map(|_| Arc::new(Notify::new())).collect()
}

/// Opens every gate: each connection of a mock waits on its own, and a notification sent before
/// the wait is not lost.
fn release(gates: &[Arc<Notify>]) {
    for gate in gates {
        gate.notify_one();
    }
}

// A reload under load keeps the in-flight requests and drops no stream. The upstream the streams
// run on leaves the configuration; they finish, whole, and new requests go to the new upstream
// meanwhile.
#[tokio::test]
async fn reload_under_load_keeps_in_flight_and_drops_no_stream() -> TestResult {
    const STREAMS: usize = 3;
    let old_gates = gates(STREAMS);
    let old = streaming_engine(&old_gates);
    let new = Mock::start(|_| read_then(Step::response(200, &[("x-engine", "new")], b"new")));
    let proxy = start_proxy(
        &ConfigBuilder::new()
            .pool("chat", &["m"], &[old.addr()])
            .build(),
    )
    .await;
    let mut streams = Vec::new();
    for _ in 0..STREAMS {
        let mut client = send_stream(&proxy, "m").await?;
        started(&mut client).await?;
        streams.push(client);
    }
    assert_eq!(proxy.pools().in_flight(), 3, "three streams hold a slot");

    proxy.reload(
        &ConfigBuilder::new()
            .pool("chat", &["m"], &[new.addr()])
            .build(),
    )?;

    assert_eq!(
        proxy.pools().in_flight(),
        3,
        "the slots on the upstream that left are still counted"
    );
    assert!(
        proxy.pools().upstream(&old.addr().to_string()).is_none(),
        "the view of an upstream reads the active configuration"
    );
    assert!(proxy.pools().upstream(&new.addr().to_string()).is_some());
    let mut fresh = send_stream(&proxy, "m").await?;
    let head = fresh.read_head().await?;
    assert_eq!(head.status, 200);
    assert_eq!(
        head.header("x-engine"),
        Some("new"),
        "a new request routes anew"
    );
    assert_eq!(fresh.read_body_content_length(&head).await?, b"new");

    release(&old_gates);
    for client in &mut streams {
        finished(client).await?;
    }
    eventually("every slot is released", || proxy.pools().in_flight() == 0).await?;
    eventually("the four requests complete", || {
        proxy.pools().requests(Outcome::Completed) == 4
    })
    .await?;
    assert_eq!(proxy.pools().requests(Outcome::ClientAborted), 0);
    assert_eq!(proxy.pools().requests(Outcome::UpstreamError), 0);
    Ok(())
}

// `Pools::{in_flight, light, queued}` count the upstreams that left a surviving pool and the pools
// that left the configuration while they still hold requests. The request that waits in a removed
// pool is served by it when a slot frees.
#[tokio::test]
async fn pools_counts_draining_upstreams_and_removed_pools() -> TestResult {
    let (first_gates, second_gates, other_gates) = (gates(1), gates(1), gates(2));
    let (first, second) = (
        streaming_engine(&first_gates),
        streaming_engine(&second_gates),
    );
    let other = streaming_engine(&other_gates);
    let builder = || {
        ConfigBuilder::new()
            .max_in_flight(1)
            .max_queue_depth(4)
            .queue_timeout(Duration::from_secs(30))
    };
    let proxy = start_proxy(
        &builder()
            .pool("chat", &["m"], &[first.addr(), second.addr()])
            .pool("other", &["o"], &[other.addr()])
            .build(),
    )
    .await;
    // One slot each on the two upstreams of `chat` and on the one of `other`.
    let mut chat = Vec::new();
    for _ in 0..2 {
        let mut client = send_stream(&proxy, "m").await?;
        started(&mut client).await?;
        chat.push(client);
    }
    let mut running = send_stream(&proxy, "o").await?;
    started(&mut running).await?;
    let mut waiting = send_stream(&proxy, "o").await?;
    eventually("the second request of `other` waits", || {
        proxy.pools().queued() == 1
    })
    .await?;
    // A removed pool's counts leave with its state. Held to the end, this view keeps the state of
    // `other` alive, so the requests it serves stay counted.
    let _other = proxy
        .pools()
        .upstream(&other.addr().to_string())
        .ok_or("the upstream of `other` is known")?;

    // `chat` loses its first upstream and `other` leaves the configuration.
    proxy.reload(&builder().pool("chat", &["m"], &[second.addr()]).build())?;

    assert_eq!(
        proxy.pools().in_flight(),
        3,
        "the draining upstream of `chat` and the upstream of the removed pool count"
    );
    assert_eq!(
        proxy.pools().queued(),
        1,
        "so does the queue of the removed pool"
    );
    assert_eq!(proxy.pools().fail_static("chat"), Some(false));
    assert_eq!(proxy.pools().fail_static("other"), None);

    release(&first_gates);
    release(&second_gates);
    release(&other_gates);
    for client in &mut chat {
        finished(client).await?;
    }
    finished(&mut running).await?;
    // The waiter was queued in the pool the new snapshot no longer has, and is served by it.
    started(&mut waiting).await?;
    finished(&mut waiting).await?;
    eventually("nothing is held or queued", || {
        proxy.pools().in_flight() + proxy.pools().light() + proxy.pools().queued() == 0
    })
    .await?;
    eventually("the four requests complete", || {
        proxy.pools().requests(Outcome::Completed) == 4
    })
    .await
}

// `upstream(id)` and `fail_static(pool)` read the active configuration. A removed upstream and a
// removed pool are unknown to them although they still drain; a view obtained before the reload
// keeps reading its own upstream.
#[tokio::test]
async fn pools_upstream_and_fail_static_read_active_only() -> TestResult {
    let (chat_gates, other_gates) = (gates(1), gates(1));
    let (chat, other) = (
        streaming_engine(&chat_gates),
        streaming_engine(&other_gates),
    );
    let proxy = start_proxy(
        &ConfigBuilder::new()
            .pool("chat", &["m"], &[chat.addr()])
            .pool("other", &["o"], &[other.addr()])
            .build(),
    )
    .await;
    let mut running = send_stream(&proxy, "o").await?;
    started(&mut running).await?;
    let other_id = other.addr().to_string();
    let view = proxy
        .pools()
        .upstream(&other_id)
        .ok_or("the upstream is known")?;
    assert_eq!(proxy.pools().fail_static("other"), Some(false));
    assert_eq!(view.in_flight(), 1);

    proxy.reload(
        &ConfigBuilder::new()
            .pool("chat", &["m"], &[chat.addr()])
            .build(),
    )?;

    assert!(
        proxy.pools().upstream(&other_id).is_none(),
        "removed upstream"
    );
    assert_eq!(proxy.pools().fail_static("other"), None, "removed pool");
    assert_eq!(proxy.pools().fail_static("chat"), Some(false));
    assert!(proxy.pools().upstream(&chat.addr().to_string()).is_some());
    assert_eq!(
        proxy.pools().in_flight(),
        1,
        "it still drains, and is counted"
    );
    assert_eq!(
        view.in_flight(),
        1,
        "the earlier view reads its own upstream"
    );

    release(&other_gates);
    finished(&mut running).await?;
    eventually("the view sees the slot released", || view.in_flight() == 0).await
}

// `client_idle` is read at accept, so a reload reaches new connections only. Events only: the
// connection opened after the reload ends at the new, short idle; the one opened before is then
// still open, and a request on it succeeds.
#[tokio::test]
async fn new_connection_uses_reloaded_client_idle() -> TestResult {
    let engine = Mock::start(|_| {
        let mut steps = vec![Step::ReadHead];
        steps.extend(Step::response(200, &[], b"ok"));
        steps
    });
    let text = |idle: Duration| {
        ConfigBuilder::new()
            .pool("chat", &[], &[engine.addr()])
            .default_pool("chat")
            .client_idle(idle)
            .build()
    };
    let proxy = start_proxy(&text(Duration::from_secs(30))).await;
    let mut before = RawClient::connect(proxy.addr()).await?;
    eventually("the first connection is accepted", || {
        proxy.metrics().connections_active() == 1
    })
    .await?;

    proxy.reload(&text(Duration::from_millis(200)))?;
    let mut after = RawClient::connect(proxy.addr()).await?;
    let (data, end) = after.read_until_end().await;

    assert_eq!(
        end, None,
        "the new connection is closed with a FIN at the new client_idle, not read-timed out \
         after the 30 s of the old one"
    );
    assert!(data.is_empty(), "an idle connection receives nothing");
    before
        .send(&RawClient::request(
            "GET",
            "/v1/models",
            &[("host", "p")],
            None,
        ))
        .await?;
    let head = before.read_head().await?;
    assert_eq!(head.status, 200, "the old connection kept its own idle");
    assert_eq!(before.read_body_content_length(&head).await?, b"ok");
    Ok(())
}

// The addresses are compared as configured, not as bound. A server configured on port 0 is bound to
// some other port, and a file that still says port 0 is no change; one that names a port is.
#[tokio::test]
async fn configured_port_zero_is_not_compared_with_the_bound_port() -> TestResult {
    let engine = Mock::start(|_| read_then(Step::response(200, &[], b"ok")));
    let base = ConfigBuilder::new()
        .pool("chat", &["m"], &[engine.addr()])
        .build();
    let with_admin = base.replacen(
        "listen_addr = \"127.0.0.1:0\"\n",
        "listen_addr = \"127.0.0.1:0\"\nadmin_addr = \"127.0.0.1:0\"\n",
        1,
    );
    let proxy = start_proxy(&with_admin).await;
    assert_ne!(proxy.addr().port(), 0, "it is bound to a real port");

    // The same addresses, and a reloadable change.
    proxy.reload(&with_admin.replace("max_in_flight = 64", "max_in_flight = 8"))?;

    let moved = with_admin.replacen(
        "listen_addr = \"127.0.0.1:0\"",
        &format!("listen_addr = \"{}\"", proxy.addr()),
        1,
    );
    let refused = proxy.reload(&moved);
    let error = refused.expect_err("the bound port is not the configured port 0");
    assert!(
        matches!(
            error.downcast_ref::<Error>(),
            Some(Error::NotReloadable { .. })
        ),
        "{error}"
    );
    Ok(())
}

// A slot freed on an upstream that only the new configuration has must reach at once a request
// that can use it, although an older request, which cannot, is ahead of it in the queue.
#[tokio::test]
async fn freed_slot_of_an_added_upstream_reaches_the_waiter_that_can_use_it() -> TestResult {
    // Far above what a wake-up takes, and far below `queue_timeout`, so that neither a slow
    // machine nor the end of a wait in the queue can decide the outcome.
    const PROMPT: Duration = Duration::from_secs(2);
    let (a_gates, b_gates) = (gates(2), gates(2));
    let (a, b) = (streaming_engine(&a_gates), streaming_engine(&b_gates));
    let builder = || {
        ConfigBuilder::new()
            .max_in_flight(1)
            .max_queue_depth(4)
            .queue_timeout(Duration::from_secs(30))
    };
    let proxy = start_proxy(&builder().pool("chat", &["m"], &[a.addr()]).build()).await;
    let mut on_a = send_stream(&proxy, "m").await?;
    started(&mut on_a).await?;
    let mut old_waiter = send_stream(&proxy, "m").await?;
    eventually("the older request waits for the first upstream", || {
        proxy.pools().queued() == 1
    })
    .await?;

    proxy.reload(
        &builder()
            .pool("chat", &["m"], &[a.addr(), b.addr()])
            .build(),
    )?;

    let mut on_b = send_stream(&proxy, "m").await?;
    started(&mut on_b).await?;
    let mut new_waiter = send_stream(&proxy, "m").await?;
    eventually("the newer request waits behind the older one", || {
        proxy.pools().queued() == 2
    })
    .await?;

    b_gates[0].notify_one();
    finished(&mut on_b).await?;
    timeout(PROMPT, started(&mut new_waiter)).await.map_err(
        |_late| "the slot freed on the added upstream did not reach the request that can use it",
    )??;
    assert_eq!(
        proxy.pools().queued(),
        1,
        "the older request still waits: its only upstream is full"
    );

    a_gates[0].notify_one();
    finished(&mut on_a).await?;
    started(&mut old_waiter).await?;
    assert_eq!(
        a.connections().len(),
        2,
        "it is served by the first upstream"
    );
    a_gates[1].notify_one();
    b_gates[1].notify_one();
    finished(&mut old_waiter).await?;
    finished(&mut new_waiter).await?;
    eventually("nothing is held or queued", || {
        proxy.pools().in_flight() + proxy.pools().queued() == 0
    })
    .await
}

// The check task reads the configuration again at every tick, so a reload that turns the checks
// on reaches a proxy that has been running without them.
#[tokio::test]
async fn reload_from_off_to_http_starts_the_health_checks() -> TestResult {
    // Any non-zero value is accepted, but it also bounds each check, and a check that runs out
    // of time on a busy machine would count against the upstream.
    const INTERVAL: Duration = Duration::from_millis(100);
    const PATH: &str = "/checked-after-reload";
    let answering = || Mock::start(|_| read_then(Step::response(200, &[], b"{}")));
    let (engine, witness) = (answering(), answering());
    // `witness` is checked under both configurations: its checks show that ticks go by.
    let config = |mode: &str| {
        ConfigBuilder::new()
            .pool("chat", &["m"], &[engine.addr()])
            .pool("witness", &["w"], &[witness.addr()])
            .pool_health("witness", "mode = \"http\"")
            .health_mode(mode)
            .health_interval(INTERVAL)
            .health_timeout(INTERVAL)
            .health_http_path(PATH)
            .build()
    };
    let proxy = start_proxy(&config("off")).await;
    // The checks of one tick all end before the next one starts, so a check of `engine` from the
    // first tick would be visible by the time the second one reaches `witness`.
    witness
        .wait_accepted(2, IO_TIMEOUT)
        .await
        .map_err(|_late| "two ticks did not reach the pool that is always checked")?;
    assert!(
        engine.connections().is_empty(),
        "no check is sent while the mode is off"
    );

    proxy.reload(&config("http"))?;

    engine
        .wait_accepted(1, IO_TIMEOUT)
        .await
        .map_err(|_late| "no health check was sent after the reload turned the checks on")?;
    let expected = format!("GET {PATH} HTTP/1.1\r\n");
    eventually("the HTTP health check reaches the upstream", || {
        engine.connections()[0]
            .request_head
            .starts_with(expected.as_bytes())
    })
    .await
}
