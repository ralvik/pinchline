// What `handle` counts and where: the response heads an upstream sends, by class, and a request
// that leaves before it gets a slot. Real loopback sockets, so the clock is never paused.

use std::convert::Infallible;
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::Arc;

use http::Request;
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::{JoinHandle, JoinSet};

use super::{DEADLINE, TestResult, bounded_io, serve};
use crate::health;
use crate::io::{StallMark, UnreadMark};
use crate::metrics::{Outcome, RequestTimer, StatusClass};
use crate::pool::{CheckResult, Upstream};
use crate::proxy::handle;
use crate::state::Shared;
use crate::test_support::{PoolRef, eventually, head_end, one_pool_config};

/// The response the upstream sends for each path.
///
/// Any other path, `/health` included, gets an empty `200`.
const RESPONSES: [(&str, &str); 13] = [
    ("/v1/200", "200 OK\r\ncontent-length: 2\r\n\r\nok"),
    ("/v1/204", "204 No Content\r\n\r\n"),
    ("/v1/302", "302 Found\r\ncontent-length: 0\r\n\r\n"),
    ("/v1/404", "404 Not Found\r\ncontent-length: 0\r\n\r\n"),
    (
        "/v1/429",
        "429 Too Many Requests\r\ncontent-length: 0\r\n\r\n",
    ),
    (
        "/v1/500",
        "500 Internal Server Error\r\ncontent-length: 0\r\n\r\n",
    ),
    (
        "/v1/503",
        "503 Service Unavailable\r\ncontent-length: 0\r\n\r\n",
    ),
    // Accepted as a head, then fails the hold: it ends before any data.
    (
        "/v1/sse-without-data",
        "200 OK\r\ncontent-type: text/event-stream\r\ncontent-length: 0\r\n\r\n",
    ),
    (
        "/v1/switching",
        "101 Switching Protocols\r\nupgrade: websocket\r\nconnection: upgrade\r\n\r\n",
    ),
    (
        "/v1/two-lengths",
        "200 OK\r\ncontent-length: 1\r\ncontent-length: 2\r\n\r\nok",
    ),
    (
        "/v1/two-lengths-in-one-line",
        "200 OK\r\ncontent-length: 1, 2\r\n\r\nok",
    ),
    ("/v1/bad-length", "200 OK\r\ncontent-length: two\r\n\r\nok"),
    (
        "/v1/gzip-coding",
        "200 OK\r\ntransfer-encoding: gzip, chunked\r\n\r\n0\r\n\r\n",
    ),
];

/// An upstream that answers by path, from [`RESPONSES`]. Dropping it closes everything.
struct ByPath {
    addr: SocketAddr,
    task: JoinHandle<()>,
}

impl ByPath {
    async fn start() -> std::io::Result<Self> {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let addr = listener.local_addr()?;
        let task = tokio::spawn(async move {
            let mut connections = JoinSet::new();
            while let Ok((stream, _peer)) = listener.accept().await {
                // A failed exchange shows in the test as a failed response.
                connections.spawn(async move {
                    let _ = answer(stream).await;
                });
            }
        });
        Ok(Self { addr, task })
    }
}

impl Drop for ByPath {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// Reads one request whole, so that closing resets nothing, answers it and closes.
async fn answer(mut stream: TcpStream) -> std::io::Result<()> {
    let mut request = Vec::new();
    let mut chunk = [0_u8; 1024];
    let (head, mut received) = loop {
        let n = stream.read(&mut chunk).await?;
        if n == 0 {
            return Err(std::io::ErrorKind::UnexpectedEof.into());
        }
        request.extend_from_slice(&chunk[..n]);
        if let Some(at) = head_end(&request) {
            let head = String::from_utf8_lossy(&request[..at]).to_ascii_lowercase();
            break (head, request.len() - (at + 4));
        }
    };
    let length: usize = head
        .lines()
        .find_map(|line| line.strip_prefix("content-length:"))
        .map_or(Ok(0), |value| value.trim().parse())
        .map_err(std::io::Error::other)?;
    while received < length {
        let n = stream.read(&mut chunk).await?;
        if n == 0 {
            return Err(std::io::ErrorKind::UnexpectedEof.into());
        }
        received += n;
    }
    let path = head.split_whitespace().nth(1).unwrap_or_default();
    let response = RESPONSES
        .iter()
        .find(|(known, _)| *known == path)
        .map_or("200 OK\r\ncontent-length: 0\r\n\r\n", |(_, response)| {
            response
        });
    stream
        .write_all(format!("HTTP/1.1 {response}").as_bytes())
        .await?;
    stream.shutdown().await
}

/// A pool `main` of the one upstream at `addr`, with the `[health_check]` lines `health`.
fn shared_for(addr: SocketAddr, health: &str) -> Result<Arc<Shared>, Box<dyn std::error::Error>> {
    let config = one_pool_config(
        "\"m\"",
        &format!("\"http://{addr}\""),
        "max_in_flight = 4",
        &format!("default_pool = \"main\"\n{health}"),
    )?;
    Ok(Arc::new(Shared::new(&config)))
}

/// A routed `POST` to `path`, closing the connection after it.
fn post_to(path: &str) -> String {
    let body = r#"{"model":"m"}"#;
    format!(
        "POST {path} HTTP/1.1\r\nhost: t\r\ncontent-type: application/json\r\n\
         content-length: {}\r\nconnection: close\r\n\r\n{body}",
        body.len()
    )
}

/// A light `GET` of `path`, closing the connection after it.
fn get(path: &str) -> String {
    format!("GET {path} HTTP/1.1\r\nhost: t\r\nconnection: close\r\n\r\n")
}

/// The response heads counted on `upstream`: `2xx`, `4xx`, `5xx`, `other`.
fn responses(upstream: &Upstream) -> [u64; 4] {
    StatusClass::ALL.map(|class| upstream.responses(class))
}

// Every head the proxy accepts from a request's upstream counts once under its class, a light
// request's and one whose header hold then fails included. The heads that answer health checks,
// which the same upstream sends, count nowhere.
#[test]
fn upstream_responses_counted_by_status_class_excluding_health_checks() -> TestResult {
    bounded_io(|| async {
        let engine = ByPath::start().await?;
        let health = "[health_check]\nmode = \"http\"\ninterval = \"20ms\"\ntimeout = \"20ms\"";
        let shared = shared_for(engine.addr, health)?;
        let upstream = Arc::clone(&PoolRef::of(&shared, 0).upstreams()[0]);

        let checked = eventually("a health check passed", || {
            upstream.health_checks(CheckResult::Ok) >= 1
        });
        health::run(&shared, checked).await;
        assert_eq!(responses(&upstream), [0; 4], "after the checks alone");

        for (request, status) in [
            (post_to("/v1/200"), 200),
            (post_to("/v1/204"), 204),
            (post_to("/v1/404"), 404),
            (post_to("/v1/429"), 429),
            (get("/v1/404"), 404),
            (post_to("/v1/500"), 500),
            (post_to("/v1/503"), 503),
            (get("/v1/302"), 302),
            (post_to("/v1/sse-without-data"), 502),
        ] {
            let answer = serve(&shared, request.clone()).await?;
            assert_eq!(answer.status, status, "{request}");
        }

        assert_eq!(responses(&upstream), [3, 3, 2, 1], "2xx, 4xx, 5xx, other");
        Ok(())
    })
}

// A head the proxy refuses is answered `502` and is no response of the upstream: it counts in no
// class, while the request still ends as `upstream_error`.
#[test]
fn a_refused_upstream_head_is_not_counted_as_a_response() -> TestResult {
    bounded_io(|| async {
        let engine = ByPath::start().await?;
        let shared = shared_for(engine.addr, "[health_check]\nmode = \"off\"")?;
        let pool = PoolRef::of(&shared, 0);
        let upstream = Arc::clone(&pool.upstreams()[0]);
        let refused = [
            "/v1/switching",
            "/v1/two-lengths",
            "/v1/two-lengths-in-one-line",
            "/v1/bad-length",
            "/v1/gzip-coding",
        ];

        for path in refused {
            let answer = serve(&shared, post_to(path)).await?;
            assert_eq!(answer.status, 502, "{path}");
            assert_eq!(answer.code()?, "upstream_error", "{path}");
            assert_eq!(responses(&upstream), [0; 4], "{path}");
        }
        assert_eq!(
            pool.state().requests(Outcome::UpstreamError),
            u64::try_from(refused.len())?
        );

        // The same upstream, an accepted head: the counter is there to be seen.
        assert_eq!(serve(&shared, post_to("/v1/200")).await?.status, 200);
        assert_eq!(responses(&upstream), [1, 0, 0, 0]);
        Ok(())
    })
}

// A request takes its pool when it is routed, before admission, so a client that leaves while its
// request is queued is counted on that pool, not as one that ended before routing.
#[test]
fn a_request_abandoned_in_the_queue_counts_on_its_pool() -> TestResult {
    bounded_io(|| async {
        // Nothing connects: the request never gets the slot.
        let config = one_pool_config(
            "\"m\"",
            "\"http://127.0.0.1:1\"",
            "max_in_flight = 1\nmax_queue_depth = 1\nqueue_timeout = \"600s\"",
            "default_pool = \"main\"",
        )?;
        let shared = Arc::new(Shared::new(&config));
        let pool = PoolRef::of(&shared, 0);
        let held = pool.admit_slot().await?;

        let service = {
            let shared = Arc::clone(&shared);
            service_fn(move |request: Request<Incoming>| {
                let shared = Arc::clone(&shared);
                let timer = RequestTimer::start(&shared.metrics, &StallMark::new());
                async move {
                    Ok::<_, Infallible>(handle(request, &shared, timer, &UnreadMark::new()).await)
                }
            })
        };
        let (mut client, transport) = tokio::io::duplex(8 * 1024);
        let connection = http1::Builder::new().serve_connection(TokioIo::new(transport), service);
        let leave = async {
            let body = r#"{"model":"m"}"#;
            // Kept alive: after `connection: close` hyper would not read, and so not see the client go.
            let request = format!(
                "POST /v1/chat/completions HTTP/1.1\r\nhost: t\r\n\
                 content-type: application/json\r\ncontent-length: {}\r\n\r\n{body}",
                body.len()
            );
            client.write_all(request.as_bytes()).await?;
            eventually("the request is queued", || pool.state().queued() == 1).await;
            drop(client);
            Ok::<_, std::io::Error>(())
        };
        // The connection is gone, and its request with it, once this returns. Whether hyper calls a
        // client that leaves mid-request an error is not what is tested.
        let (_served, left) =
            tokio::time::timeout(DEADLINE, async { tokio::join!(connection, leave) })
                .await
                .map_err(|_elapsed| "the connection outlived its client")?;
        left?;

        assert_eq!(pool.state().queued(), 0, "the queued request is gone");
        for outcome in Outcome::ALL {
            let expected = u64::from(outcome == Outcome::ClientAborted);
            assert_eq!(pool.state().requests(outcome), expected, "{outcome:?}");
            assert_eq!(shared.metrics.unrouted_requests(outcome), 0, "{outcome:?}");
        }
        drop(held);
        Ok(())
    })
}
