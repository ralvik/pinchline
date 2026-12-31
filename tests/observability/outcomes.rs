//! The count of every outcome: each way a request can end, brought about on a proxy of its own.

use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use pinchline::metrics::Outcome;
use pinchline::server::{Server, serve_connection};
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt, DuplexStream, ReadBuf};
use tokio::sync::Notify;
use tokio::time::timeout;

use crate::common::{
    CloseHow, ConfigBuilder, FIRST, IO_TIMEOUT, Mock, RawClient, Step, TestResult, closed_port,
    eventually, read_all_chunks, read_then,
};
use crate::{
    Proxy, STREAMING, Scenario, UNARY, chat, gated_engine, main_pool, open_stream, parse, sending,
    silent_engine, status_of,
};

/// Waits for a scrape that counts `outcome`, then checks that it is one request, on `pool`.
async fn counted(proxy: &Proxy, outcome: Outcome, pool: &str) -> TestResult {
    let label = outcome.label();
    let scrape = proxy
        .scrape_until(&format!("a request counted as `{label}`"), |scrape| {
            !scrape.counted_as(outcome).is_empty()
        })
        .await?;
    assert_eq!(
        scrape.counted_as(outcome),
        [(pool.to_owned(), "1".to_owned())],
        "pool and count of `{label}`:\n{}",
        scrape.text
    );
    Ok(())
}

/// A transport whose client stops reading after `allowance` bytes.
///
/// Writes then stay `Pending` without registering a waker, and a close completes only if `closes`.
struct Cutoff {
    inner: DuplexStream,
    allowance: usize,
    closes: bool,
}

impl AsyncRead for Cutoff {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_read(cx, buf)
    }
}

impl AsyncWrite for Cutoff {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        if this.allowance == 0 && !buf.is_empty() {
            return Poll::Pending;
        }
        let take = buf.len().min(this.allowance);
        let poll = Pin::new(&mut this.inner).poll_write(cx, &buf[..take]);
        if let Poll::Ready(Ok(written)) = poll {
            this.allowance -= written;
        }
        poll
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if !this.closes {
            return Poll::Pending;
        }
        Pin::new(&mut this.inner).poll_shutdown(cx)
    }
}

async fn completed() -> TestResult {
    let engine = Mock::start(|_| read_then(Step::response(200, &[], b"ok")));
    let proxy = Proxy::start(&main_pool(engine.addr()).build()).await?;
    assert_eq!(status_of(&proxy, &chat(UNARY)).await?, 200);
    counted(&proxy, Outcome::Completed, "main").await
}

async fn client_aborted() -> TestResult {
    let engine = silent_engine();
    let proxy = Proxy::start(&main_pool(engine.addr()).build()).await?;
    let client = sending(&proxy, &chat(UNARY)).await?;
    engine.wait_accepted(1, IO_TIMEOUT).await?;
    drop(client);
    counted(&proxy, Outcome::ClientAborted, "main").await
}

async fn slow_reader() -> TestResult {
    // More than hyper's write buffer holds, so the end of the response is never handed over.
    let mut answer = vec![Step::head(200, &[("transfer-encoding", "chunked")])];
    answer.extend((0..16).map(|_| Step::Chunk(vec![b'x'; 16 * 1024])));
    answer.extend([Step::EndChunks, Step::Hold]);
    let engine = Mock::start(move |_| read_then(answer.clone()));
    let config = main_pool(engine.addr())
        .client_write_stall(Duration::from_millis(200))
        .build();
    let server = Server::bind(parse(&config)?).await?;
    let (mut client, transport) = tokio::io::duplex(64 * 1024);
    let transport = Cutoff {
        inner: transport,
        allowance: 1024,
        closes: true,
    };
    let connection = tokio::spawn(serve_connection(transport, &server));
    let proxy = Proxy::serving(server)?;
    client.write_all(&chat(UNARY)).await?;
    timeout(IO_TIMEOUT, connection)
        .await
        .map_err(|_late| "the slow reader was never evicted")??;
    counted(&proxy, Outcome::SlowReader, "main").await?;
    drop(client);
    Ok(())
}

async fn rejected() -> TestResult {
    let engine = silent_engine();
    let proxy = Proxy::start(&main_pool(engine.addr()).build()).await?;
    let request = RawClient::request("GET", "/nowhere", &[("host", "p")], None);
    assert_eq!(status_of(&proxy, &request).await?, 404);
    counted(&proxy, Outcome::Rejected, "-").await
}

async fn shed_queue_full() -> TestResult {
    let gate = Arc::new(Notify::new());
    let engine = gated_engine(&gate);
    let config = main_pool(engine.addr())
        .max_in_flight(1)
        .max_queue_depth(0)
        .build();
    let proxy = Proxy::start(&config).await?;
    let _holder = open_stream(&proxy, "m").await?;
    assert_eq!(status_of(&proxy, &chat(UNARY)).await?, 503);
    counted(&proxy, Outcome::ShedQueueFull, "main").await
}

async fn shed_queue_timeout() -> TestResult {
    let gate = Arc::new(Notify::new());
    let engine = gated_engine(&gate);
    let config = main_pool(engine.addr())
        .max_in_flight(1)
        .max_queue_depth(1)
        .queue_timeout(Duration::from_millis(100))
        .build();
    let proxy = Proxy::start(&config).await?;
    let _holder = open_stream(&proxy, "m").await?;
    assert_eq!(status_of(&proxy, &chat(UNARY)).await?, 503);
    counted(&proxy, Outcome::ShedQueueTimeout, "main").await
}

async fn shed_body_budget() -> TestResult {
    const BUDGET: u64 = 16 * 1024;
    let engine = silent_engine();
    let config = main_pool(engine.addr())
        .max_body_bytes(BUDGET)
        .budget_bytes(BUDGET)
        .build();
    let server = Server::bind(parse(&config)?).await?;
    let budget = server.body_budget();
    let proxy = Proxy::serving(server)?;
    // All but the last byte of a body as large as the budget, which it then holds.
    let mut holder = format!(
        "POST /v1/chat/completions HTTP/1.1\r\nhost: p\r\ncontent-length: {BUDGET}\r\n\r\n"
    )
    .into_bytes();
    holder.resize(holder.len() + usize::try_from(BUDGET)? - 1, b'x');
    let _holder = sending(&proxy, &holder).await?;
    eventually("the budget is full", || budget.used() == BUDGET).await?;
    assert_eq!(status_of(&proxy, &chat(UNARY)).await?, 503);
    counted(&proxy, Outcome::ShedBodyBudget, "-").await
}

async fn shed_light_cap() -> TestResult {
    const CAP: u64 = 32;
    let engine = silent_engine();
    let proxy = Proxy::start(&main_pool(engine.addr()).build()).await?;
    let light = RawClient::request("GET", "/v1/models", &[("host", "p")], None);
    let mut holders = Vec::new();
    for _ in 0..CAP {
        holders.push(sending(&proxy, &light).await?);
    }
    eventually("the upstream is at its light cap", || {
        proxy.handle.pools().light() == CAP
    })
    .await?;
    assert_eq!(status_of(&proxy, &light).await?, 503);
    counted(&proxy, Outcome::ShedLightCap, "main").await
}

async fn upstream_connect_failed() -> TestResult {
    let refused = closed_port()?;
    let proxy = Proxy::start(&main_pool(refused.addr()).build()).await?;
    assert_eq!(status_of(&proxy, &chat(UNARY)).await?, 502);
    counted(&proxy, Outcome::UpstreamConnectFailed, "main").await
}

// The waiting request is ended only while the pool keeps a Healthy upstream, so a second one,
// `busy`, holds enough streams that every later request goes to `stuck`.
async fn upstream_ejected() -> TestResult {
    let gate = Arc::new(Notify::new());
    let busy = gated_engine(&gate);
    let stuck = Mock::start(|idx| {
        read_then(vec![if idx == 0 {
            Step::Hold
        } else {
            Step::Close(CloseHow::Fin)
        }])
    });
    let proxy = Proxy::start(&main_pool(busy.addr()).build()).await?;
    let mut holders = Vec::new();
    for _ in 0..3 {
        holders.push(open_stream(&proxy, "m").await?);
    }
    proxy.reload(
        &ConfigBuilder::new()
            .default_pool("main")
            .pool("main", &["m"], &[busy.addr(), stuck.addr()])
            .build(),
    )?;
    let mut waiting = sending(&proxy, &chat(UNARY)).await?;
    stuck.wait_accepted(1, IO_TIMEOUT).await?;
    for _ in 0..3 {
        assert_eq!(status_of(&proxy, &chat(UNARY)).await?, 502);
    }
    assert_eq!(waiting.read_head().await?.status, 503);
    counted(&proxy, Outcome::UpstreamEjected, "main").await
}

async fn upstream_error() -> TestResult {
    let engine = Mock::start(|_| read_then(vec![Step::Close(CloseHow::Fin)]));
    let proxy = Proxy::start(&main_pool(engine.addr()).build()).await?;
    assert_eq!(status_of(&proxy, &chat(UNARY)).await?, 502);
    counted(&proxy, Outcome::UpstreamError, "main").await
}

async fn ttft_timeout() -> TestResult {
    let engine = silent_engine();
    let config = main_pool(engine.addr())
        .ttft(Duration::from_millis(100))
        .build();
    let proxy = Proxy::start(&config).await?;
    assert_eq!(status_of(&proxy, &chat(STREAMING)).await?, 504);
    counted(&proxy, Outcome::TtftTimeout, "main").await
}

async fn idle_timeout() -> TestResult {
    let engine =
        Mock::start(|_| read_then(vec![Step::SseHead, Step::Chunk(FIRST.to_vec()), Step::Hold]));
    let config = main_pool(engine.addr())
        .inter_token_idle(Duration::from_millis(200))
        .build();
    let proxy = Proxy::start(&config).await?;
    let mut client = sending(&proxy, &chat(STREAMING)).await?;
    assert_eq!(client.read_head().await?.status, 200);
    read_all_chunks(&mut client).await?;
    counted(&proxy, Outcome::IdleTimeout, "main").await
}

async fn total_timeout() -> TestResult {
    let engine = silent_engine();
    let config = main_pool(engine.addr())
        .request_total(Duration::from_millis(100))
        .build();
    let proxy = Proxy::start(&config).await?;
    assert_eq!(status_of(&proxy, &chat(UNARY)).await?, 504);
    counted(&proxy, Outcome::TotalTimeout, "main").await
}

// The admin listener answers only until `serve` returns, so a second connection, whose close never
// completes, keeps the server in the grace that follows the forced stop.
async fn shutdown() -> TestResult {
    let gate = Arc::new(Notify::new());
    let engine = gated_engine(&gate);
    let config = format!(
        "listen_addr = \"127.0.0.1:0\"\n\
         [pools.main]\nmodels = [\"m\"]\nupstreams = [\"http://{}\"]\nmax_in_flight = 4\n\
         [timeouts]\ndrain = \"100ms\"\n[health_check]\nmode = \"off\"\n",
        engine.addr()
    );
    let server = Server::bind(parse(&config)?).await?;
    let (_silent, transport) = tokio::io::duplex(64);
    let transport = Cutoff {
        inner: transport,
        allowance: 0,
        closes: false,
    };
    let _unclosable = tokio::spawn(serve_connection(transport, &server));
    let mut proxy = Proxy::serving(server)?;
    let mut stream = open_stream(&proxy, "m").await?;

    proxy.handle.start_drain()?;
    read_all_chunks(&mut stream).await?;
    counted(&proxy, Outcome::Shutdown, "main").await
}

// Each way a request can end is brought about on a proxy of its own, and the scrape shows it once,
// on the pool the request was routed to, or `-` when it ended before that.
#[tokio::test]
async fn every_outcome_appears_in_metrics() -> TestResult {
    for outcome in Outcome::ALL {
        // No wildcard: a new outcome does not compile until it has a scenario.
        let scenario: Scenario = match outcome {
            Outcome::Completed => Box::pin(completed()),
            Outcome::ClientAborted => Box::pin(client_aborted()),
            Outcome::SlowReader => Box::pin(slow_reader()),
            Outcome::Rejected => Box::pin(rejected()),
            Outcome::ShedQueueFull => Box::pin(shed_queue_full()),
            Outcome::ShedQueueTimeout => Box::pin(shed_queue_timeout()),
            Outcome::ShedBodyBudget => Box::pin(shed_body_budget()),
            Outcome::ShedLightCap => Box::pin(shed_light_cap()),
            Outcome::UpstreamConnectFailed => Box::pin(upstream_connect_failed()),
            Outcome::UpstreamEjected => Box::pin(upstream_ejected()),
            Outcome::UpstreamError => Box::pin(upstream_error()),
            Outcome::TtftTimeout => Box::pin(ttft_timeout()),
            Outcome::IdleTimeout => Box::pin(idle_timeout()),
            Outcome::TotalTimeout => Box::pin(total_timeout()),
            Outcome::Shutdown => Box::pin(shutdown()),
        };
        scenario
            .await
            .map_err(|error| format!("{}: {error}", outcome.label()))?;
    }
    Ok(())
}
