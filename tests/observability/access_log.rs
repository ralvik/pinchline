//! The access log: the one line each request leaves, its fields, and what it never holds.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::task::{Context, Waker};
use std::time::Duration;

use pinchline::server::{Server, serve_connection};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::Notify;
use tokio::time::timeout;

use crate::common::{
    Capture, ConfigBuilder, FIRST, IO_TIMEOUT, Mock, RawClient, SECOND, Step, TestResult, capture,
    closed_port, eventually, finished, read_all_chunks, read_then,
};
use crate::{
    Proxy, STREAMING, Scenario, UNARY, chat, gated_engine, main_pool, open_stream, parse, sending,
    series, silent_engine, status_of,
};

/// The name of the event that is the access-log line of a request.
const ACCESS: &str = "http.request.completed";

/// Waits for `count` access-log lines and returns them, refusing any other number.
async fn access_lines(log: &Capture, count: usize) -> TestResult<Vec<Value>> {
    // A timeout shows in the count below, with the lines that did come.
    let _late = eventually("the access-log lines", || log.named(ACCESS).len() >= count).await;
    let lines = log.named(ACCESS);
    if lines.len() != count {
        return Err(format!("{} access-log lines, not {count}: {lines:#?}", lines.len()).into());
    }
    Ok(lines)
}

/// The integer field `key` of an access-log line.
fn number(line: &Value, key: &str) -> TestResult<u64> {
    Ok(line["fields"][key]
        .as_u64()
        .ok_or_else(|| format!("`{key}` is not an integer in {line}"))?)
}

/// Checks what holds of every access-log line and returns its fields that timing leaves alone.
///
/// Those are all but the message, the id, the duration and the time to first token. The result is
/// compared as a whole, so a field that should be absent, or one that is not part of the line at
/// all, shows.
fn settled(line: &Value) -> TestResult<Value> {
    assert_eq!(line["level"], "INFO", "{line}");
    let mut fields = line["fields"]
        .as_object()
        .ok_or_else(|| format!("no `fields` object in {line}"))?
        .clone();
    let message = fields.remove("message");
    assert!(message.is_some_and(|text| text.is_string()), "{line}");
    for key in ["request.id", "request.duration_ms"] {
        number(line, key)?;
        fields.remove(key);
    }
    // A request is a stream exactly when a first token was timed.
    match fields.remove("request.ttft_ms") {
        Some(ttft) => {
            assert!(ttft.is_u64(), "integer milliseconds: {line}");
            assert_eq!(line["fields"]["request.mode"], "stream", "{line}");
            assert!(ttft.as_u64() <= line["fields"]["request.duration_ms"].as_u64());
        }
        None => assert_eq!(line["fields"]["request.mode"], "unary", "{line}"),
    }
    Ok(Value::Object(fields))
}

/// The ids of `lines`, which are those of the requests of one proxy, numbered from 1.
fn assert_numbered_from_one(lines: &[Value]) -> TestResult {
    let mut ids = BTreeSet::new();
    for line in lines {
        ids.insert(number(line, "request.id")?);
    }
    let count = u64::try_from(lines.len())?;
    assert_eq!(ids, (1..=count).collect(), "{lines:#?}");
    Ok(())
}

/// Whether `milliseconds` is the time a histogram with this one observation above zero holds.
fn assert_is_the_observed(milliseconds: u64, sum_seconds: f64) -> TestResult {
    let observed = u64::try_from(Duration::try_from_secs_f64(sum_seconds)?.as_millis())?;
    assert!(
        milliseconds.abs_diff(observed) <= 1,
        "logged {milliseconds} ms, observed {sum_seconds} s"
    );
    Ok(())
}

/// Asks each admin route, and one that does not exist.
async fn ask_admin(proxy: &Proxy) -> TestResult {
    for (method, path, status) in [
        ("GET", "/healthz", 200),
        ("GET", "/readyz", 200),
        ("GET", "/metrics", 200),
        ("POST", "/metrics", 404),
        ("GET", "/nowhere", 404),
    ] {
        assert_eq!(proxy.admin_status(method, path).await?, status, "{path}");
    }
    Ok(())
}

/// A stream, a unary request, a light one and one refused before routing.
///
/// The admin routes are asked before and after them.
async fn logged_in_full_or_refused() -> TestResult {
    let (log, _guard) = capture();
    let engine = Mock::start(|idx| {
        read_then(match idx {
            0 => vec![
                Step::SseHead,
                Step::Chunk(FIRST.to_vec()),
                Step::Chunk(SECOND.to_vec()),
                Step::EndChunks,
            ],
            1 => Step::response(422, &[], b"no"),
            _ => Step::response(200, &[], b"models"),
        })
    });
    let proxy = Proxy::start(&main_pool(engine.addr()).build()).await?;
    let id = engine.addr().to_string();
    ask_admin(&proxy).await?;

    let mut stream = sending(&proxy, &chat(STREAMING)).await?;
    assert_eq!(stream.read_head().await?.status, 200);
    let relayed = [FIRST, SECOND].concat();
    assert_eq!(read_all_chunks(&mut stream).await?, relayed);
    access_lines(&log, 1).await?;
    assert_eq!(status_of(&proxy, &chat(UNARY)).await?, 422);
    access_lines(&log, 2).await?;
    let light = RawClient::request("GET", "/v1/models", &[("host", "p")], None);
    assert_eq!(status_of(&proxy, &light).await?, 200);
    access_lines(&log, 3).await?;
    let nowhere = RawClient::request("GET", "/nowhere", &[("host", "p")], None);
    assert_eq!(status_of(&proxy, &nowhere).await?, 404);
    access_lines(&log, 4).await?;
    ask_admin(&proxy).await?;

    // Admin requests left no line, and took no id.
    let lines = access_lines(&log, 4).await?;
    assert_numbered_from_one(&lines)?;
    assert_eq!(
        settled(&lines[0])?,
        json!({
            "event.name": ACCESS,
            "pool.name": "main",
            "upstream.id": id,
            "http.request.method": "POST",
            "http.response.status_code": 200,
            "request.outcome": "completed",
            "request.mode": "stream",
            "request.queue_wait_ms": 0,
            "http.response.body.size": relayed.len(),
        }),
        "a completed stream"
    );
    let view = proxy
        .handle
        .pools()
        .upstream(&id)
        .ok_or("the upstream is in the view")?;
    assert_is_the_observed(number(&lines[0], "request.ttft_ms")?, view.ttft().sum())?;
    assert_eq!(
        settled(&lines[1])?,
        json!({
            "event.name": ACCESS,
            "pool.name": "main",
            "upstream.id": id,
            "http.request.method": "POST",
            "http.response.status_code": 422,
            "request.outcome": "completed",
            "request.mode": "unary",
            "request.queue_wait_ms": 0,
            "http.response.body.size": 2,
        }),
        "a unary request, with the status of the engine"
    );
    assert_eq!(
        settled(&lines[2])?,
        json!({
            "event.name": ACCESS,
            "pool.name": "main",
            "upstream.id": id,
            "http.request.method": "GET",
            "http.response.status_code": 200,
            "request.outcome": "completed",
            "request.mode": "unary",
            "http.response.body.size": 6,
        }),
        "a light request is never admitted"
    );
    assert_eq!(
        settled(&lines[3])?,
        json!({
            "event.name": ACCESS,
            "pool.name": "-",
            "http.request.method": "GET",
            "http.response.status_code": 404,
            "request.outcome": "rejected",
            "request.mode": "unary",
            "http.response.body.size": 0,
        }),
        "refused before routing, by a reply of the proxy"
    );
    Ok(())
}

/// A client that leaves in mid-stream, and one that leaves during the header hold.
async fn logged_disconnects() -> TestResult {
    let (log, _guard) = capture();
    let engine = Mock::start(|idx| {
        let mut steps = vec![Step::SseHead];
        if idx == 0 {
            steps.push(Step::Chunk(FIRST.to_vec()));
        }
        steps.push(Step::Hold);
        read_then(steps)
    });
    let proxy = Proxy::start(&main_pool(engine.addr()).build()).await?;
    let id = engine.addr().to_string();

    let midway = open_stream(&proxy, "m").await?;
    drop(midway);
    access_lines(&log, 1).await?;

    let held = sending(&proxy, &chat(STREAMING)).await?;
    let accepted = [
        ("pool", "main"),
        ("upstream", id.as_str()),
        ("class", "2xx"),
    ];
    proxy
        .scrape_until("the second response head", |scrape| {
            scrape
                .value("pinchline_upstream_responses_total", &accepted)
                .is_ok_and(|heads| heads == 2)
        })
        .await?;
    drop(held);

    let lines = access_lines(&log, 2).await?;
    assert_numbered_from_one(&lines)?;
    assert_eq!(
        settled(&lines[0])?,
        json!({
            "event.name": ACCESS,
            "pool.name": "main",
            "upstream.id": id,
            "http.request.method": "POST",
            "http.response.status_code": 200,
            "request.outcome": "client_aborted",
            "request.mode": "stream",
            "request.queue_wait_ms": 0,
            "http.response.body.size": FIRST.len(),
        }),
        "a disconnect in mid-stream"
    );
    assert_eq!(
        settled(&lines[1])?,
        json!({
            "event.name": ACCESS,
            "pool.name": "main",
            "upstream.id": id,
            "http.request.method": "POST",
            "request.outcome": "client_aborted",
            "request.mode": "unary",
            "request.queue_wait_ms": 0,
            "http.response.body.size": 0,
        }),
        "a disconnect in the header hold: no head was chosen for the client"
    );
    Ok(())
}

/// A request shed because the queue is full.
async fn logged_shed() -> TestResult {
    let (log, _guard) = capture();
    let gate = Arc::new(Notify::new());
    let engine = gated_engine(&gate);
    let config = main_pool(engine.addr())
        .max_in_flight(1)
        .max_queue_depth(0)
        .build();
    let proxy = Proxy::start(&config).await?;
    let mut holder = open_stream(&proxy, "m").await?;
    assert_eq!(status_of(&proxy, &chat(UNARY)).await?, 503);
    let shed = access_lines(&log, 1).await?;
    assert_eq!(
        settled(&shed[0])?,
        json!({
            "event.name": ACCESS,
            "pool.name": "main",
            "http.request.method": "POST",
            "http.response.status_code": 503,
            "request.outcome": "shed_queue_full",
            "request.mode": "unary",
            "http.response.body.size": 0,
        }),
        "never admitted, so neither an upstream nor a queue wait"
    );
    gate.notify_one();
    finished(&mut holder).await?;
    assert_numbered_from_one(&access_lines(&log, 2).await?)
}

/// A request that waits in the queue while another holds the only slot.
async fn logged_after_a_wait() -> TestResult {
    const HELD: Duration = Duration::from_millis(100);
    let (log, _guard) = capture();
    let gate = Arc::new(Notify::new());
    let held_back = Arc::clone(&gate);
    // The first connection holds its first token back, and with it the slot.
    let engine = Mock::start(move |idx| {
        read_then(if idx == 0 {
            vec![
                Step::SseHead,
                Step::WaitFor(Arc::clone(&held_back)),
                Step::Chunk(FIRST.to_vec()),
                Step::EndChunks,
            ]
        } else {
            Step::response(200, &[], b"ok")
        })
    });
    let config = main_pool(engine.addr())
        .max_in_flight(1)
        .max_queue_depth(1)
        .build();
    let proxy = Proxy::start(&config).await?;
    let mut holder = sending(&proxy, &chat(STREAMING)).await?;
    // The request has reached the engine, so its time to first token is running.
    eventually("the engine has the first request", || {
        engine
            .connections()
            .first()
            .is_some_and(|conn| !conn.request_head.is_empty())
    })
    .await?;
    let mut queued = sending(&proxy, &chat(UNARY)).await?;
    eventually("the second request is queued", || {
        proxy.handle.pools().queued() == 1
    })
    .await?;
    // Long enough for the wait to show: one under a millisecond is logged as `0`.
    assert!(
        timeout(HELD, queued.read_head()).await.is_err(),
        "answered while another request held the only slot"
    );
    gate.notify_one();
    assert_eq!(holder.read_head().await?.status, 200);
    assert_eq!(read_all_chunks(&mut holder).await?, FIRST);
    let head = queued.read_head().await?;
    assert_eq!(head.status, 200);
    queued.read_body_content_length(&head).await?;

    let mut lines = access_lines(&log, 2).await?;
    assert_numbered_from_one(&lines)?;
    lines.sort_by_key(|line| line["fields"]["request.id"].as_u64());
    let id = engine.addr().to_string();
    let held_ms = u64::try_from(HELD.as_millis())?;

    let first = &lines[0];
    assert_eq!(first["fields"]["request.queue_wait_ms"], 0, "{first}");
    assert!(number(first, "request.ttft_ms")? >= held_ms, "{first}");
    assert!(number(first, "request.duration_ms")? >= held_ms, "{first}");
    let view = proxy
        .handle
        .pools()
        .upstream(&id)
        .ok_or("the upstream is in the view")?;
    assert_is_the_observed(number(first, "request.ttft_ms")?, view.ttft().sum())?;

    let second = &lines[1];
    let waited = number(second, "request.queue_wait_ms")?;
    assert!(waited >= held_ms, "waited for the slot: {second}");
    assert!(waited <= number(second, "request.duration_ms")?, "{second}");
    let scrape = proxy.scrape().await?;
    let sum = scrape
        .samples
        .get(&series(
            "pinchline_queue_wait_seconds_sum",
            &[("pool", "main")],
        ))
        .ok_or("no queue wait sum")?
        .parse()?;
    // The first request was admitted on the fast path, which adds nothing to the sum.
    assert_is_the_observed(waited, sum)?;
    let mut fields = settled(second)?;
    fields
        .as_object_mut()
        .ok_or("the fields are an object")?
        .remove("request.queue_wait_ms");
    assert_eq!(
        fields,
        json!({
            "event.name": ACCESS,
            "pool.name": "main",
            "upstream.id": id,
            "http.request.method": "POST",
            "http.response.status_code": 200,
            "request.outcome": "completed",
            "request.mode": "unary",
            "http.response.body.size": 2,
        }),
        "served after its wait"
    );
    Ok(())
}

/// A pipelined request that hyper hands to the service and whose future is never polled.
///
/// The connection is dropped while the reply before it is still being sent.
async fn logged_without_a_handler() -> TestResult {
    let (log, _guard) = capture();
    let engine = silent_engine();
    let server = Server::bind(parse(&main_pool(engine.addr()).build())?).await?;
    // Room for less than one reply, so the first one is never sent whole.
    let (mut client, transport) = tokio::io::duplex(128);
    let mut connection = Box::pin(serve_connection(transport, &server));
    let mut cx = Context::from_waker(Waker::noop());

    client
        .write_all(b"POST /nowhere HTTP/1.1\r\nhost: t\r\ntransfer-encoding: chunked\r\n\r\n")
        .await?;
    assert!(connection.as_mut().poll(&mut cx).is_pending());
    // The end of that body and a second request, which hyper reads while the reply waits.
    client
        .write_all(b"0\r\n\r\nDELETE /nowhere HTTP/1.1\r\nhost: t\r\n\r\n")
        .await?;
    assert!(connection.as_mut().poll(&mut cx).is_pending());
    drop(connection);
    let mut sent = Vec::new();
    timeout(IO_TIMEOUT, client.read_to_end(&mut sent)).await??;
    assert_eq!(sent.len(), 128, "one reply, cut where the pipe was full");

    let mut lines = access_lines(&log, 2).await?;
    assert_numbered_from_one(&lines)?;
    lines.sort_by_key(|line| line["fields"]["request.id"].as_u64());
    assert_eq!(
        settled(&lines[0])?,
        json!({
            "event.name": ACCESS,
            "pool.name": "-",
            "http.request.method": "POST",
            "http.response.status_code": 404,
            "request.outcome": "rejected",
            "request.mode": "unary",
            "http.response.body.size": 0,
        }),
        "the request that was answered"
    );
    assert_eq!(
        settled(&lines[1])?,
        json!({
            "event.name": ACCESS,
            "pool.name": "-",
            "http.request.method": "DELETE",
            "request.outcome": "client_aborted",
            "request.mode": "unary",
            "http.response.body.size": 0,
        }),
        "the request whose handler never ran"
    );
    Ok(())
}

/// A request whose first upstream refuses the connection and whose second serves it.
async fn logged_after_a_retry() -> TestResult {
    let (log, _guard) = capture();
    let gate = Arc::new(Notify::new());
    let held_open = Arc::clone(&gate);
    let live = Mock::start(move |idx| {
        read_then(if idx == 0 {
            vec![
                Step::SseHead,
                Step::Chunk(FIRST.to_vec()),
                Step::WaitFor(Arc::clone(&held_open)),
                Step::Chunk(SECOND.to_vec()),
                Step::EndChunks,
            ]
        } else {
            Step::response(201, &[], b"made")
        })
    });
    let dead = closed_port()?;
    let proxy = Proxy::start(&main_pool(live.addr()).build()).await?;
    let mut busy = open_stream(&proxy, "m").await?;
    // The refusing upstream is idle and `live` is not, so the next request tries it first.
    proxy.reload(
        &ConfigBuilder::new()
            .default_pool("main")
            .pool("main", &["m"], &[live.addr(), dead.addr()])
            .build(),
    )?;
    assert_eq!(status_of(&proxy, &chat(UNARY)).await?, 201);
    let dead_id = dead.addr().to_string();
    let on_dead = [("pool", "main"), ("upstream", dead_id.as_str())];
    let scrape = proxy.scrape().await?;
    assert_eq!(
        scrape.value("pinchline_upstream_connect_errors_total", &on_dead)?,
        1,
        "the request was retried"
    );
    let retried = access_lines(&log, 1).await?;
    assert_eq!(
        settled(&retried[0])?,
        json!({
            "event.name": ACCESS,
            "pool.name": "main",
            "upstream.id": live.addr().to_string(),
            "http.request.method": "POST",
            "http.response.status_code": 201,
            "request.outcome": "completed",
            "request.mode": "unary",
            "request.queue_wait_ms": 0,
            "http.response.body.size": 4,
        }),
        "the upstream that served, not the one that refused"
    );
    gate.notify_one();
    finished(&mut busy).await?;
    assert_numbered_from_one(&access_lines(&log, 2).await?)
}

// Every way a request ends leaves one line at `INFO` with the fields of the access log, those that
// do not apply absent and the times integers; the admin routes leave none. Each scenario is on a
// proxy and a capture of its own.
#[tokio::test]
async fn access_log_emits_one_json_line_per_request_with_all_fields() -> TestResult {
    let scenarios: [(&str, Scenario); 6] = [
        ("answered", Box::pin(logged_in_full_or_refused())),
        ("disconnects", Box::pin(logged_disconnects())),
        ("shed", Box::pin(logged_shed())),
        ("after a wait", Box::pin(logged_after_a_wait())),
        ("never handled", Box::pin(logged_without_a_handler())),
        ("after a retry", Box::pin(logged_after_a_retry())),
    ];
    for (name, scenario) in scenarios {
        scenario.await.map_err(|error| format!("{name}: {error}"))?;
    }
    Ok(())
}

/// Each method a request can be sent with, and what the access log names it.
async fn logged_methods() -> TestResult {
    let (log, _guard) = capture();
    let engine = Mock::start(|_| read_then(Step::response(200, &[], b"ok")));
    let proxy = Proxy::start(&main_pool(engine.addr()).build()).await?;
    let methods = [
        ("GET", "GET"),
        ("HEAD", "HEAD"),
        ("POST", "POST"),
        ("PUT", "PUT"),
        ("DELETE", "DELETE"),
        ("CONNECT", "CONNECT"),
        ("OPTIONS", "OPTIONS"),
        ("TRACE", "TRACE"),
        ("PATCH", "PATCH"),
        ("QUERY", "QUERY"),
        ("XSECRETMETHOD", "_OTHER"),
        // Methods are case-sensitive: this is not `GET`.
        ("get", "_OTHER"),
    ];
    for (count, (method, logged)) in (1..).zip(methods) {
        let target = if method == "CONNECT" {
            "t:443"
        } else {
            "/v1/models"
        };
        let headers = [
            ("host", "t:443"),
            ("content-length", "0"),
            ("connection", "close"),
        ];
        let mut client =
            sending(&proxy, &RawClient::request(method, target, &headers, None)).await?;
        let (response, _end) = client.read_until_end().await;
        assert!(response.starts_with(b"HTTP/1.1 "), "{method} was answered");
        let lines = access_lines(&log, count).await?;
        let line = &lines[count - 1];
        assert_eq!(
            line["fields"]["http.request.method"], logged,
            "{method}: {line}"
        );
    }
    assert!(!log.text().contains("SECRET"), "{}", log.text());
    Ok(())
}

/// A request full of secrets and its streamed answer, then one for a model nobody serves.
async fn logged_secrets() -> TestResult {
    const CHUNKS: usize = 64;
    const CHUNK: &[u8] = b"data: {\"delta\":\"SECRETCOMPLETION\"}\n\n";
    let (log, _guard) = capture();
    let gate = Arc::new(Notify::new());
    let mut answer = vec![
        Step::head(
            200,
            &[
                ("content-type", "text/event-stream"),
                ("x-engine-tag", "SECRETENGINEHEADER"),
                ("transfer-encoding", "chunked"),
            ],
        ),
        Step::Chunk(CHUNK.to_vec()),
        // The rest comes apart from the first chunk, so the stream has several frames.
        Step::WaitFor(Arc::clone(&gate)),
    ];
    answer.extend((1..CHUNKS).map(|_| Step::Chunk(CHUNK.to_vec())));
    answer.push(Step::EndChunks);
    let engine = Mock::start(move |_| read_then(answer.clone()));
    // No default pool: an unknown model is refused.
    let proxy = Proxy::start(
        &ConfigBuilder::new()
            .pool("main", &["m"], &[engine.addr()])
            .build(),
    )
    .await?;

    let request = RawClient::request(
        "POST",
        "/v1/chat/completions/SECRETPATH?key=SECRETQUERY",
        &[
            ("host", "p"),
            ("content-type", "application/json"),
            ("authorization", "Bearer sk-SECRETKEY"),
            ("x-request-tag", "SECRETHEADER"),
        ],
        Some(br#"{"model":"m","stream":true,"messages":[{"content":"SECRETPROMPT"}]}"#),
    );
    let mut stream = sending(&proxy, &request).await?;
    assert_eq!(stream.read_head().await?.status, 200);
    let first = stream.read_chunk().await?.ok_or("the stream ended early")?;
    gate.notify_one();
    let rest = read_all_chunks(&mut stream).await?;
    assert_eq!(first.len() + rest.len(), CHUNKS * CHUNK.len());
    access_lines(&log, 1).await?;
    let unknown = chat(r#"{"model":"SECRETMODEL","messages":[{"content":"SECRETPROMPT"}]}"#);
    assert_eq!(status_of(&proxy, &unknown).await?, 404);

    let lines = access_lines(&log, 2).await?;
    assert_eq!(
        number(&lines[0], "http.response.body.size")?,
        u64::try_from(CHUNKS * CHUNK.len())?
    );
    let text = log.text();
    assert_eq!(
        text.lines().count(),
        2,
        "one line per request and none per chunk:\n{text}"
    );
    assert!(!text.contains("SECRET"), "{text}");
    Ok(())
}

// A method that is not a known one is client-supplied text and is logged as `_OTHER`; no line holds
// a key, a header, a path, a model nobody serves, a prompt or a completion, and no chunk has a line.
#[tokio::test]
async fn access_log_maps_custom_method_and_leaks_no_secrets_or_chunks() -> TestResult {
    logged_methods().await?;
    logged_secrets().await
}
