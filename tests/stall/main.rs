//! `StallTimeoutIo` on the connection path: test transports around a real `TcpStream`, served
//! through `serve_connection`. Time is never paused; every wait is an event.
//!
//! Each test accepts one client on its own loopback listener and serves it with
//! `serve_connection`, so a test transport can sit between hyper's connection and the socket:
//! it counts, throttles or stops what the socket accepts. The eviction is observed as the end of
//! the connection future; every wait on it has an outer bound that only tells "never" from
//! "late".

#[path = "../common/mod.rs"]
mod common;
mod eviction;
#[cfg(target_os = "linux")]
mod kernel_timeout;
mod progress;
mod transports;

use std::io;
use std::net::Ipv4Addr;
use std::time::Duration;

use common::{ConfigBuilder, Mock, RawClient, Step, TestResult, read_then};
use pinchline::config::Config;
use pinchline::metrics::Outcome;
use pinchline::server::{Server, serve_connection};
use pinchline::state::Pools;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;
use tokio::time::timeout;

/// Large enough for every request body of these tests.
const MAX_BODY: u64 = 1024 * 1024;
/// Bound on an eviction that a 1 s stall should cause within about a second.
const EVICTION_LIMIT: Duration = Duration::from_secs(10);

/// A connection served by `serve_connection`, with the raw client at its other end.
struct Served {
    client: RawClient,
    connection: JoinHandle<()>,
    pools: Pools,
    /// Kept alive: dropping the server triggers the graceful shutdown of its connections.
    _server: Server,
}

/// Binds a server in front of `mock` with `client_write_stall = stall`, connects a client
/// (with `SO_RCVBUF = recv_buffer` if given) and serves the accepted socket wrapped by `wrap`.
async fn serve<T>(
    mock: &Mock,
    stall: Duration,
    recv_buffer: Option<u32>,
    wrap: impl FnOnce(TcpStream) -> io::Result<T>,
) -> TestResult<Served>
where
    T: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let toml = ConfigBuilder::new()
        .default_pool("main")
        .pool("main", &[], &[mock.addr()])
        .max_body_bytes(MAX_BODY)
        .client_write_stall(stall)
        .build();
    let server = Server::bind(Config::parse(&toml, &|_name: &str| None)?).await?;
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let addr = listener.local_addr()?;
    let client = match recv_buffer {
        Some(bytes) => {
            let client = RawClient::connect_with_recv_buffer(addr, bytes).await?;
            assert!(client.recv_buffer_size()? >= usize::try_from(bytes)?);
            client
        }
        None => RawClient::connect(addr).await?,
    };
    let (stream, _peer) = listener.accept().await?;
    let connection = tokio::spawn(serve_connection(wrap(stream)?, &server));
    Ok(Served {
        client,
        connection,
        pools: server.pools(),
        _server: server,
    })
}

/// Waits for the end of the connection future, which is how an eviction shows.
async fn connection_end(connection: JoinHandle<()>, limit: Duration) -> TestResult {
    timeout(limit, connection)
        .await
        .map_err(|_late| format!("the connection did not end within {limit:?}: no eviction"))??;
    Ok(())
}

/// A mock answering every request with `total` pattern bytes framed by `content-length`, then
/// holding the connection until the proxy closes it.
fn raw_response(total: usize) -> Mock {
    let length = total.to_string();
    let steps = read_then(vec![
        Step::head(200, &[("content-length", &length)]),
        Step::EmitRaw {
            total,
            chunk: 64 * 1024,
            per_second: 0,
        },
        Step::Hold,
    ]);
    Mock::start(move |_| steps.clone())
}

/// `(slow_reader, client_aborted, completed)`: the outcomes these tests tell apart.
fn outcomes(pools: &Pools) -> (u64, u64, u64) {
    (
        pools.requests(Outcome::SlowReader),
        pools.requests(Outcome::ClientAborted),
        pools.requests(Outcome::Completed),
    )
}
