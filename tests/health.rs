//! Integration tests of the active check on a running proxy.
//!
//! Real sockets on one current-thread runtime, time never paused. A mock engine answers the
//! checks of the proxy on its own connections, and a test waits on events (a connection, a
//! counter) under `IO_TIMEOUT`; the intervals are 200 to 300 ms, so a tick is always a few
//! hundred milliseconds away and no test sleeps. The ones that start from a probation, which
//! would have to wait out the 5 s cooldown here, are in `src/health/tests.rs`.

mod common;

use std::net::SocketAddr;
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;

use common::{
    CloseKind, ConfigBuilder, IO_TIMEOUT, Mock, Step, TestResult, capture, client_sending,
    closed_port, eventually, header_values, post_x, read_then, request_line_and_headers,
    start_proxy, start_proxy_from, start_proxy_with_env,
};
use pinchline::state::{CheckResult, EjectionReason, UpstreamState, UpstreamView};
use tokio::sync::Notify;

/// Tick of every test here, and the bound of a check; `timeout <= interval`.
const INTERVAL: Duration = Duration::from_millis(500);
const TIMEOUT: Duration = Duration::from_millis(500);
/// Generous single-tick window for tests that never want a check to time out under load.
const ONE_TICK: Duration = Duration::from_secs(1);

/// The generate-mode builder over `upstreams`: one pool `main` serving the model `m`.
fn builder(upstreams: &[SocketAddr]) -> ConfigBuilder {
    ConfigBuilder::new()
        .pool("main", &["m"], upstreams)
        .health_mode("generate")
        .health_interval(INTERVAL)
        .health_timeout(TIMEOUT)
}

/// Waits until the upstream's check counter for `result` reaches `count`.
async fn checks(view: &UpstreamView, result: CheckResult, count: u64) -> TestResult {
    eventually(&format!("{count} check(s) counted as {result:?}"), || {
        view.health_checks(result) >= count
    })
    .await
}

/// An engine that reads each request and answers it `status` with a short body.
fn answering(status: u16) -> Mock {
    Mock::start(move |_| read_then(Step::response(status, &[], b"{}")))
}

/// An engine that reads each request and never answers: a zombie.
fn zombie() -> Mock {
    Mock::start(|_| read_then(vec![Step::Hold]))
}

// A canary that gets a `4xx` (a wrong model, a missing key) is a configuration problem, not an
// engine fault: it never ejects, it is logged once as a `WARN` when the result becomes inconclusive
// and once as an `INFO` when it stops being so, never on every tick.
#[tokio::test]
async fn a_4xx_canary_never_ejects_and_warns_once() -> TestResult {
    let (log, _guard) = capture();
    // Three canaries get `400`, which is more than the ejection threshold of three failures
    // would need if it counted; from the fourth on the engine answers.
    let engine = Mock::start(|index| {
        let status = if index < 3 { 400 } else { 200 };
        read_then(Step::response(status, &[], b"{}"))
    });
    let proxy = start_proxy(&builder(&[engine.addr()]).build()).await;
    let only = proxy.upstream_view(engine.addr())?;

    checks(&only, CheckResult::Ok, 1).await?;

    assert_eq!(only.state(), UpstreamState::Healthy);
    assert_eq!(only.ejections(EjectionReason::Check), 0);
    assert_eq!(only.health_checks(CheckResult::Inconclusive), 3);
    assert_eq!(only.health_checks(CheckResult::Fail), 0);
    let entered = log.named("upstream.health_check.inconclusive");
    assert_eq!(
        entered.len(),
        1,
        "one line on entering, not one per tick: {entered:?}"
    );
    assert_eq!(entered[0]["level"], "WARN");
    assert_eq!(entered[0]["fields"]["upstream.health_check.reason"], "4xx");
    assert_eq!(entered[0]["fields"]["pool.name"], "main");
    assert_eq!(
        entered[0]["fields"]["upstream.id"],
        engine.addr().to_string().as_str()
    );
    let cleared = log.named("upstream.health_check.conclusive");
    assert_eq!(cleared.len(), 1, "one line on leaving: {cleared:?}");
    assert_eq!(cleared[0]["level"], "INFO");
    assert_eq!(cleared[0]["fields"]["upstream.health_check.reason"], "ok");
    Ok(())
}

// The checks of one tick run concurrently, so two hung upstreams are both noticed within the
// timeout of the tick, not one timeout after the other. Both connections are open at the same time;
// in sequence the first would be closed by its timeout before the second opened.
#[tokio::test]
async fn two_zombies_are_checked_in_the_same_tick() -> TestResult {
    let (first, second) = (zombie(), zombie());
    let proxy = start_proxy(
        &builder(&[first.addr(), second.addr()])
            .health_interval(Duration::from_secs(2))
            .health_timeout(Duration::from_secs(2))
            .build(),
    )
    .await;

    let holding_check = |mock: &Mock| {
        let conns = mock.connections();
        conns.len() == 1 && conns[0].closed.is_none() && !conns[0].request_head.is_empty()
    };
    eventually(
        "both zombies hold one open check connection with its request read at once",
        || holding_check(&first) && holding_check(&second),
    )
    .await?;

    for mock in [&first, &second] {
        let record = mock
            .connections()
            .into_iter()
            .next()
            .ok_or("the check connected")?;
        let (line, _headers) = request_line_and_headers(&record.request_head)?;
        assert_eq!(line, "POST /v1/completions HTTP/1.1");
    }
    drop(proxy);
    Ok(())
}

// A pool with no `models` and no custom canary has nothing to ask a canary for: it degrades to
// `http` with one warning, and the check is `GET http_path`.
#[tokio::test]
async fn a_pool_without_models_runs_http_checks_with_one_warning() -> TestResult {
    let engine = answering(200);
    let toml = ConfigBuilder::new()
        .default_pool("main")
        .pool("main", &[], &[engine.addr()])
        .health_mode("generate")
        .health_interval(ONE_TICK)
        .health_timeout(ONE_TICK)
        .build();
    let config = pinchline::config::Config::parse(&toml, &|_name: &str| None)?;
    assert_eq!(config.warnings.len(), 1, "{:?}", config.warnings);
    assert!(
        matches!(
            &config.warnings[0],
            pinchline::config::Warning::HealthDegraded { pool } if pool.as_str() == "main"
        ),
        "{:?}",
        config.warnings
    );
    let proxy = start_proxy_from(config).await;

    let view = proxy.upstream_view(engine.addr())?;
    checks(&view, CheckResult::Ok, 1).await?;
    assert_eq!(view.health_checks(CheckResult::Fail), 0);

    let record = engine
        .connections()
        .into_iter()
        .next()
        .ok_or("the check connected")?;
    let (line, headers) = request_line_and_headers(&record.request_head)?;
    assert_eq!(line, "GET /health HTTP/1.1", "an `http` check, no canary");
    assert_eq!(record.request_body, [] as [u8; 0]);
    assert_eq!(header_values(&headers, "content-type"), [] as [&str; 0]);
    Ok(())
}

const KEY_VAR: &str = "PINCHLINE_TEST_ENGINE_KEY";
const KEY: &str = "sk-test-0123456789abcdef";

// `Authorization: Bearer <key>` reaches the engine on every kind of check, and the key comes from
// the injected environment, never from the file.
#[tokio::test]
async fn the_api_key_reaches_the_engine() -> TestResult {
    for mode in ["generate", "http"] {
        let engine = answering(200);
        let toml = builder(&[engine.addr()])
            .health_mode(mode)
            .health_interval(ONE_TICK)
            .health_timeout(ONE_TICK)
            .health_api_key_env(KEY_VAR)
            .build();
        assert!(!toml.contains(KEY), "the secret is never in the file");
        let proxy = start_proxy_with_env(&toml, &[(KEY_VAR, KEY)]).await;

        let view = proxy.upstream_view(engine.addr())?;
        checks(&view, CheckResult::Ok, 1).await?;
        assert_eq!(view.health_checks(CheckResult::Fail), 0, "{mode}");

        let record = engine
            .connections()
            .into_iter()
            .next()
            .ok_or("the check connected")?;
        let (_line, headers) = request_line_and_headers(&record.request_head)?;
        assert_eq!(
            header_values(&headers, "authorization"),
            [format!("Bearer {KEY}").as_str()],
            "{mode}"
        );
    }
    Ok(())
}

// The key is in no log line at any level: not on a pass, not on an inconclusive answer, not on an
// ejection. The capture is checked not to be empty, or a silent subscriber would make the test pass
// for nothing.
#[tokio::test]
async fn the_api_key_appears_in_no_log_at_trace_level() -> TestResult {
    let (log, _guard) = capture();
    // A `401` first (a wrong key, inconclusive, logged), then passes; a dead second upstream
    // for the ejection lines.
    let engine = Mock::start(|index| {
        let status = if index == 0 { 401 } else { 200 };
        read_then(Step::response(status, &[], b"{}"))
    });
    let refused = closed_port()?;
    let toml = builder(&[engine.addr(), refused.addr()])
        .health_api_key_env(KEY_VAR)
        .build();
    let proxy = start_proxy_with_env(&toml, &[(KEY_VAR, KEY)]).await;
    let dead = proxy.upstream_view(refused.addr())?;

    checks(&proxy.upstream_view(engine.addr())?, CheckResult::Ok, 1).await?;
    eventually("the dead upstream is ejected by its checks", || {
        dead.state() == UpstreamState::Ejected
    })
    .await?;

    let text = log.text();
    assert!(
        !text.is_empty(),
        "the capture saw nothing: the test proves nothing"
    );
    assert!(
        !log.named("upstream.ejected").is_empty(),
        "the ejection was logged: {text}"
    );
    assert!(!text.contains(KEY), "the API key is in a log line: {text}");
    assert!(
        !text.to_ascii_lowercase().contains("bearer"),
        "an authorization value is in a log line: {text}"
    );
    Ok(())
}

// A canary that times out after connecting is a failure of the engine, not of the network: it
// ejects (`check`) and leaves the connect latch clear. The proof is what the latch forbids: a
// request that picked the upstream before the ejection, held at the head with no progress so that
// the tick does not skip the upstream, restores it by its first data.
#[tokio::test]
async fn a_canary_timeout_after_connecting_leaves_the_latch_clear() -> TestResult {
    let gate = Arc::new(Notify::new());
    let released = Arc::clone(&gate);
    let engine = Mock::start(move |index| {
        if index == 0 {
            // The real request: held at the head until the test lets it go.
            let mut steps = common::read_request();
            steps.extend([
                Step::WaitFor(Arc::clone(&released)),
                Step::SseHead,
                Step::Chunk(b"data: {\"x\":1}\n\n".to_vec()),
                Step::Hold,
            ]);
            steps
        } else {
            read_then(vec![Step::Hold])
        }
    });
    let proxy = start_proxy(&builder(&[engine.addr()]).build()).await;
    let only = proxy.upstream_view(engine.addr())?;
    let mut client = client_sending(&proxy, &post_x(br#"{"model":"m","stream":true}"#)).await?;
    engine.wait_accepted(1, IO_TIMEOUT).await?;

    eventually("three canaries timed out and ejected the upstream", || {
        only.state() == UpstreamState::Ejected
    })
    .await?;
    assert_eq!(only.ejections(EjectionReason::Check), 1);
    assert_eq!(only.ejections(EjectionReason::Connect), 0);
    assert_eq!(only.health_checks(CheckResult::Fail), 3);

    gate.notify_one();
    let head = client.read_head().await?;
    assert_eq!(head.status, 200);
    eventually("the pre-ejection request restored the upstream", || {
        only.state() == UpstreamState::Healthy
    })
    .await?;
    Ok(())
}

// A dead upstream is ejected by its canary through the check task: three failed checks, reason
// `check`, and the `connect` series of requests is not moved though every check failed to connect;
// the three errors are counted in the metric all the same.
#[tokio::test]
async fn a_dead_upstream_is_ejected_by_its_canary_and_moves_no_connect_series() -> TestResult {
    let refused = closed_port()?;
    let proxy = start_proxy(&builder(&[refused.addr()]).build()).await;
    let dead = proxy.upstream_view(refused.addr())?;

    eventually("the canary ejected the dead upstream", || {
        dead.state() == UpstreamState::Ejected
    })
    .await?;

    assert_eq!(dead.ejections(EjectionReason::Check), 1);
    assert_eq!(dead.ejections(EjectionReason::Connect), 0);
    assert_eq!(
        dead.connect_errors(),
        3,
        "every connect error of a check is counted"
    );
    assert_eq!(dead.health_checks(CheckResult::Fail), 3);
    Ok(())
}

// A pool's own override decides its check on the wire: a `GET` of `canary_path`, or a `POST` of
// `canary_body` as `application/json`, each on its own engine.
#[tokio::test]
async fn each_pool_sends_its_own_check() -> TestResult {
    let (generic, embedding) = (answering(200), answering(200));
    let toml = ConfigBuilder::new()
        .pool("chat", &["chat-model"], &[generic.addr()])
        .pool("embed", &["bge"], &[embedding.addr()])
        .pool_health("chat", "canary_path = \"/health_generate\"")
        .pool_health(
            "embed",
            "canary_path = \"/v1/embeddings\"\ncanary_body = '{\"model\":\"bge\",\"input\":\"ping\"}'",
        )
        .health_mode("generate")
        .health_interval(ONE_TICK)
        .health_timeout(ONE_TICK)
        .build();
    let proxy = start_proxy(&toml).await;
    let generic_view = proxy.upstream_view(generic.addr())?;
    let embedding_view = proxy.upstream_view(embedding.addr())?;
    checks(&generic_view, CheckResult::Ok, 1).await?;
    checks(&embedding_view, CheckResult::Ok, 1).await?;
    assert_eq!(generic_view.health_checks(CheckResult::Fail), 0);
    assert_eq!(embedding_view.health_checks(CheckResult::Fail), 0);

    let chat = generic
        .connections()
        .into_iter()
        .next()
        .ok_or("chat was checked")?;
    let (line, headers) = request_line_and_headers(&chat.request_head)?;
    assert_eq!(line, "GET /health_generate HTTP/1.1");
    assert_eq!(
        header_values(&headers, "host"),
        [generic.addr().to_string()]
    );
    assert_eq!(chat.request_body, [] as [u8; 0]);
    assert_eq!(
        header_values(&headers, "content-type"),
        [] as [&str; 0],
        "a GET has no content type"
    );

    let embed = embedding
        .connections()
        .into_iter()
        .next()
        .ok_or("embed was checked")?;
    let (line, headers) = request_line_and_headers(&embed.request_head)?;
    assert_eq!(line, "POST /v1/embeddings HTTP/1.1");
    assert_eq!(
        header_values(&headers, "host"),
        [embedding.addr().to_string()]
    );
    assert_eq!(
        header_values(&headers, "content-type"),
        ["application/json"]
    );
    let body: serde_json::Value = serde_json::from_slice(&embed.request_body)?;
    assert_eq!(body, serde_json::json!({"model": "bge", "input": "ping"}));
    Ok(())
}

/// What the engine does after reading a check, and what the proxy must make of it.
struct Answer {
    what: &'static str,
    steps: Vec<Step>,
    result: CheckResult,
    /// How the check closes its connection; `None` where the engine closed it first.
    close: Option<CloseKind>,
}

fn answers() -> Vec<Answer> {
    let sized = |status: u16, len: usize| Step::response(status, &[], &vec![b'x'; len]);
    let case = |what, steps, result, close| Answer {
        what,
        steps,
        result,
        close,
    };
    let (fin, reset) = (Some(CloseKind::Fin), Some(CloseKind::Reset));
    vec![
        case("2xx read to its end", sized(200, 2), CheckResult::Ok, fin),
        case(
            "2xx with an empty body",
            sized(200, 0),
            CheckResult::Ok,
            fin,
        ),
        case(
            "2xx in several chunks",
            vec![
                Step::head(200, &[("transfer-encoding", "chunked")]),
                Step::Chunk(b"one".to_vec()),
                Step::Chunk(b"two".to_vec()),
                Step::EndChunks,
            ],
            CheckResult::Ok,
            fin,
        ),
        case(
            "2xx of exactly 64 KiB",
            sized(200, 65_536),
            CheckResult::Ok,
            fin,
        ),
        case(
            "2xx past 64 KiB by one byte",
            sized(200, 65_537),
            CheckResult::Ok,
            reset,
        ),
        case(
            "2xx far past 64 KiB",
            sized(200, 200_000),
            CheckResult::Ok,
            reset,
        ),
        case(
            "2xx that breaks off in its body",
            vec![
                Step::head(200, &[("content-length", "100")]),
                Step::Body(vec![b'x'; 10]),
                Step::Close(common::CloseHow::Fin),
            ],
            CheckResult::Fail,
            None,
        ),
        case("5xx with a body", sized(500, 2), CheckResult::Fail, reset),
        case("5xx with no body", sized(503, 0), CheckResult::Fail, fin),
        case("501", sized(501, 2), CheckResult::Inconclusive, reset),
        case(
            "4xx with a body",
            sized(404, 2),
            CheckResult::Inconclusive,
            reset,
        ),
        case(
            "4xx with no body",
            sized(401, 0),
            CheckResult::Inconclusive,
            fin,
        ),
        case(
            "3xx",
            vec![Step::head(
                301,
                &[("location", "/elsewhere"), ("content-length", "0")],
            )],
            CheckResult::Inconclusive,
            fin,
        ),
    ]
}

// Every answer to a check has its result and its way of closing the connection: the clean mark,
// hence a `FIN`, exactly when the response is complete (read to its end, or empty at the head), and
// a reset when the proxy stops reading, a body it did not read included.
#[tokio::test]
async fn every_check_answer_has_its_result_and_its_close() -> TestResult {
    let mut set = tokio::task::JoinSet::new();
    for answer in answers() {
        set.spawn(async move {
            let what = answer.what;
            let steps = answer.steps.clone();
            let engine = Mock::start(move |_| read_then(steps.clone()));
            let proxy = start_proxy(
                &builder(&[engine.addr()])
                    .health_interval(ONE_TICK)
                    .health_timeout(ONE_TICK)
                    .build(),
            )
            .await;

            let view = proxy
                .upstream_view(engine.addr())
                .map_err(|err| format!("{what}: {err}"))?;
            checks(&view, answer.result, 1)
                .await
                .map_err(|err| format!("{what}: {err}"))?;

            let counted = [
                CheckResult::Ok,
                CheckResult::Fail,
                CheckResult::Inconclusive,
            ]
            .into_iter()
            .filter(|result| view.health_checks(*result) > 0)
            .collect::<Vec<_>>();
            assert_eq!(counted, [answer.result], "{what}");
            if let Some(expected) = answer.close {
                engine
                    .wait_closed(0, IO_TIMEOUT)
                    .await
                    .map_err(|err| format!("{what}: {err}"))?;
                assert_eq!(engine.close_kind(0).await, expected, "{what}");
            }
            Result::<(), String>::Ok(())
        });
    }
    while let Some(joined) = set.join_next().await {
        joined.map_err(|err| format!("check-answer case panicked: {err}"))??;
    }
    Ok(())
}

/// Waits until the canary's connection is closed and only the held data request is left.
///
/// Runs while `serve` is still pending, which it is for as long as the data request is open.
async fn canary_stopped(engine: &Mock, only: &UpstreamView) -> TestResult {
    eventually("the canary is stopped while serve waits", || {
        engine.open_connections() == 1 && only.in_flight() == 1
    })
    .await?;
    assert_eq!(
        engine.open_connections(),
        1,
        "only the data request's connection is open"
    );
    assert_eq!(
        only.in_flight(),
        1,
        "the canary's slot is free, the data request keeps its own"
    );
    Ok(())
}

// `serve` stops a running check before it returns, so no canary holds a slot or a socket when the
// drain begins. A data request still in flight keeps `serve` open with no drain deadline, so the
// canary must be stopped while the shutdown is pending, not after the request ends. The check is
// stopped, not finished: nothing is counted for it.
#[tokio::test]
async fn shutdown_releases_a_running_canary_before_serve_returns() -> TestResult {
    let engine = zombie();
    let mut proxy = start_proxy(
        &builder(&[engine.addr()])
            .health_interval(Duration::from_secs(2))
            .health_timeout(Duration::from_secs(2))
            .build(),
    )
    .await;
    let only = proxy.upstream_view(engine.addr())?;
    let request = client_sending(&proxy, &post_x(br#"{"model":"m","stream":true}"#)).await?;
    eventually("the data request holds a slot", || {
        engine.open_connections() == 1 && only.in_flight() == 1
    })
    .await?;
    eventually("the canary is running and holds a slot", || {
        engine.open_connections() == 2 && only.in_flight() == 2
    })
    .await?;

    let mut shutdown = pin!(proxy.shutdown());
    tokio::select! {
        result = &mut shutdown => {
            result?;
            return Err("serve returned while a data request was still open".into());
        }
        checked = canary_stopped(&engine, &only) => checked?,
    }

    drop(request);
    shutdown.await?;

    assert_eq!(only.in_flight(), 0, "every slot is free when serve returns");
    assert_eq!(
        only.health_checks(CheckResult::Fail) + only.health_checks(CheckResult::Inconclusive),
        0,
        "the canary was stopped, not timed out"
    );
    engine.wait_closed(0, IO_TIMEOUT).await?;
    Ok(())
}
