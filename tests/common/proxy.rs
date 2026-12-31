//! The in-process proxy under test and the waits and exchanges that observe it.

use std::io;
use std::net::SocketAddr;
use std::time::Duration;

use tokio::task::JoinHandle;
use tokio::time::timeout;

use super::{Head, IO_TIMEOUT, RawClient, TestResult};

/// Waits until `cond` holds, yielding to the other tasks between checks.
///
/// For state that has no notification of its own (a gauge, a counter). On the current-thread
/// runtime of these tests a yield lets the proxy, the mock and the client run, so the wait ends
/// as soon as the state changes; it is never a timed pause. [`IO_TIMEOUT`] only tells "never"
/// from "late".
///
/// # Errors
/// The condition did not hold within [`IO_TIMEOUT`].
pub async fn eventually(what: &str, mut cond: impl FnMut() -> bool) -> TestResult {
    timeout(IO_TIMEOUT, async {
        while !cond() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .map_err(|_ignored| format!("timed out waiting for: {what}").into())
}

/// How often [`eventually_within`] looks at its condition.
const POLL_EVERY: Duration = Duration::from_millis(10);

/// Waits until `cond` holds, for up to `limit`: it is checked at once, then every 10 ms.
///
/// For a state that changes after seconds (a fixed timer of the proxy, a cooldown), where
/// [`eventually`] would spin: it yields in a loop, which on a current-thread runtime is a busy
/// wait. The cadence is a poll of state, not an assumption about when the state changes; a
/// measurement taken after the wait is accurate to one period.
///
/// # Errors
/// The condition did not hold within `limit`.
pub async fn eventually_within(
    limit: Duration,
    what: &str,
    mut cond: impl FnMut() -> bool,
) -> TestResult {
    timeout(limit, async {
        while !cond() {
            tokio::time::sleep(POLL_EVERY).await;
        }
    })
    .await
    .map_err(|_ignored| format!("timed out after {limit:?} waiting for: {what}").into())
}

/// Waits until `proxy` holds no `Slot`, no light unit and no queue position, in any pool.
///
/// # Errors
/// Something was still held after [`IO_TIMEOUT`].
pub async fn in_flight_drained(proxy: &ProxyHandle) -> TestResult {
    let pools = proxy.pools();
    eventually(
        "every slot, light unit and queue position is released",
        || pools.in_flight() + pools.light() + pools.queued() == 0,
    )
    .await
}

/// Waits until `proxy` has counted exactly one request with `outcome`.
///
/// # Errors
/// The counter did not reach one within [`IO_TIMEOUT`].
pub async fn counted_once(proxy: &ProxyHandle, outcome: pinchline::metrics::Outcome) -> TestResult {
    eventually(&format!("one request is counted as {outcome:?}"), || {
        proxy.pools().requests(outcome) == 1
    })
    .await
}

/// Sends `request` on a fresh connection and reads its `content-length`-framed response.
///
/// # Errors
/// The connection, send or response read failed.
pub async fn exchange(proxy: &ProxyHandle, request: &[u8]) -> io::Result<(Head, Vec<u8>)> {
    let mut client = RawClient::connect(proxy.addr()).await?;
    client.send(request).await?;
    let head = client.read_head().await?;
    let body = client.read_body_content_length(&head).await?;
    Ok((head, body))
}

/// Connects to `proxy` and sends `request`, leaving the response unread.
///
/// # Errors
/// The connection or the send failed.
pub async fn client_sending(proxy: &ProxyHandle, request: &[u8]) -> io::Result<RawClient> {
    let mut client = RawClient::connect(proxy.addr()).await?;
    client.send(request).await?;
    Ok(client)
}

/// One `GET` of `path` on an open admin connection: the status, with the body read and dropped.
///
/// # Errors
/// The send or the response read failed.
pub async fn admin_get(client: &mut RawClient, path: &str) -> TestResult<u16> {
    client
        .send(&RawClient::request("GET", path, &[("host", "t")], None))
        .await?;
    let head = client.read_head().await?;
    client.read_body_content_length(&head).await?;
    Ok(head.status)
}

/// The body of the response the proxy sends for `error`, for byte-for-byte comparison.
pub fn error_body(error: pinchline::reply::Error) -> Vec<u8> {
    error
        .into_response(&pinchline::reply::RetryAfter::new())
        .into_body()
        .to_vec()
}

/// An in-process proxy bound to a free port, serving on the test's own runtime.
///
/// Dropping it aborts the serving task; [`ProxyHandle::shutdown`] stops it through the
/// shutdown future instead.
#[derive(Debug)]
pub struct ProxyHandle {
    addr: SocketAddr,
    metrics: pinchline::metrics::Metrics,
    budget: pinchline::state::BodyBudget,
    pools: pinchline::state::Pools,
    reloader: pinchline::state::Reloader,
    admin_addr: Option<SocketAddr>,
    shutdown: Option<tokio::sync::oneshot::Sender<()>>,
    task: Option<JoinHandle<()>>,
}

impl ProxyHandle {
    /// Address of the data-plane listener.
    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    /// Address of the admin listener, if the configuration has one.
    pub fn admin_addr(&self) -> Option<SocketAddr> {
        self.admin_addr
    }

    /// The handle that applies a configuration to the proxy while it serves.
    pub fn reloader(&self) -> pinchline::state::Reloader {
        self.reloader.clone()
    }

    /// Applies the configuration `toml`, as a reload of the file would.
    ///
    /// The text is parsed with an empty environment.
    ///
    /// # Errors
    /// The text does not load, or the reload is refused.
    pub fn reload(&self, toml: &str) -> TestResult {
        let config = pinchline::config::Config::parse(toml, &|_name: &str| None)?;
        Ok(self.reloader.apply(Ok(config))?)
    }

    /// The series of the proxy that belong to no pool, readable while it runs.
    pub fn metrics(&self) -> &pinchline::metrics::Metrics {
        &self.metrics
    }

    /// The global request-body budget of the proxy, readable (and reservable) while it runs.
    pub fn budget(&self) -> pinchline::state::BodyBudget {
        self.budget.clone()
    }

    /// Read-only view of the pools: admission, health and what their requests recorded.
    pub fn pools(&self) -> pinchline::state::Pools {
        self.pools.clone()
    }

    /// The view of the upstream listening on `upstream`.
    ///
    /// # Errors
    /// No upstream of the proxy has that address.
    pub fn upstream_view(
        &self,
        upstream: SocketAddr,
    ) -> TestResult<pinchline::state::UpstreamView> {
        Ok(self
            .pools
            .upstream(&upstream.to_string())
            .ok_or("the upstream is in the view")?)
    }

    /// Whether `serve` has not returned yet.
    pub fn is_serving(&self) -> bool {
        self.task.as_ref().is_some_and(|task| !task.is_finished())
    }

    /// Resolves the shutdown future, which starts the drain, without waiting for its end.
    ///
    /// # Errors
    /// The drain was already started, or the serving task already ended.
    pub fn start_drain(&mut self) -> TestResult {
        let sender = self
            .shutdown
            .take()
            .ok_or("the drain was already started")?;
        Ok(sender
            .send(())
            .map_err(|()| "the serving task already ended")?)
    }

    /// Resolves the shutdown future, unless it already is, and waits for `serve` to return.
    pub async fn shutdown(&mut self) -> TestResult {
        if self.shutdown.is_some() {
            self.start_drain()?;
        }
        if let Some(task) = self.task.take() {
            timeout(IO_TIMEOUT, task)
                .await
                .map_err(|_late| "serve did not return")??;
        }
        Ok(())
    }
}

impl Drop for ProxyHandle {
    fn drop(&mut self) {
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

/// Parses `toml`, binds a `pinchline::server::Server` and spawns `serve`.
///
/// The configuration text is parsed with an empty environment.
pub async fn start_proxy(toml: &str) -> ProxyHandle {
    start_proxy_with_env(toml, &[]).await
}

/// [`start_proxy`] with `env` as the environment the configuration is parsed with: the pairs
/// `(NAME, value)` that `api_key_env` can name. The process environment is never touched.
pub async fn start_proxy_with_env(toml: &str, env: &[(&str, &str)]) -> ProxyHandle {
    let config = pinchline::config::Config::parse(toml, &|name: &str| {
        env.iter()
            .find(|(key, _)| *key == name)
            .map(|(_, value)| (*value).to_owned())
    })
    .expect("the test configuration is valid");
    start_proxy_from(config).await
}

/// Binds a `pinchline::server::Server` on `config` and spawns `serve`.
///
/// For a test that reads the parsed configuration first, `config.warnings` for one, because
/// `Server::bind` does not log them.
pub async fn start_proxy_from(config: pinchline::config::Config) -> ProxyHandle {
    let server = pinchline::server::Server::bind(config)
        .await
        .expect("the proxy binds a loopback port");
    serve_proxy(server)
}

/// Spawns `serve` for a server that is already bound.
///
/// For a test that hands the server to `serve_connection` or reads from it first.
pub fn serve_proxy(server: pinchline::server::Server) -> ProxyHandle {
    let addr = server.local_addr();
    let metrics = server.metrics();
    // Taken before `serve` consumes the server.
    let budget = server.body_budget();
    let pools = server.pools();
    let reloader = server.reloader();
    let admin_addr = server.admin_addr();
    let (sender, receiver) = tokio::sync::oneshot::channel::<()>();
    let task = tokio::spawn(server.serve(async move {
        // A dropped sender also ends the wait: the handle is gone, so the proxy stops.
        receiver.await.unwrap_or_default();
    }));
    ProxyHandle {
        addr,
        metrics,
        budget,
        pools,
        reloader,
        admin_addr,
        shutdown: Some(sender),
        task: Some(task),
    }
}
