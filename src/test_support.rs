//! Helpers shared by the unit tests of several modules.

use std::io;
use std::net::{Ipv4Addr, SocketAddr, TcpStream};
use std::ops::Deref;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::task::{Context, Poll, Wake, Waker};
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::task::JoinHandle;
use tokio::time::timeout;
use tracing::level_filters::LevelFilter;
use tracing::subscriber::DefaultGuard;
use tracing::{Dispatch, Subscriber};

use crate::config::{self, Config};
use crate::pool::Pool;
use crate::state::{Shared, Snapshot};

mod closed_port;
mod watchdog;

use closed_port::ClosedPort;
use watchdog::watched;

/// Result type for fallible unit tests.
pub(crate) type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

/// Outer bound that tells "never" from "late"; far above what a loopback test needs.
const WAIT: Duration = Duration::from_secs(5);

/// Wall-clock ceiling for a test run under [`run_bounded`].
const SPIN_BOUND: Duration = Duration::from_secs(10);

/// Wall-clock ceiling for a test run under [`run_bounded_io`].
///
/// Enough for loopback I/O of tens of MiB in a debug build, on a loaded machine. Above the 60 s a
/// test gives one exchange, so that a request never answered fails with the test's own message
/// and only a stuck poll reaches this one.
const IO_BOUND: Duration = Duration::from_secs(90);

/// [`watched`] on a paused clock, with a ceiling of [`SPIN_BOUND`].
pub(crate) fn run_bounded<F, Fut>(body: F) -> Fut::Output
where
    F: FnOnce() -> Fut + Send + 'static,
    Fut: Future<Output: Send + 'static>,
{
    watched(SPIN_BOUND, true, body)
}

/// [`run_bounded`] on the real clock, with a ceiling of [`IO_BOUND`].
///
/// For a test on real sockets, or one whose blocking task is slow or must be cut short by a timer:
/// a paused clock stands still while a blocking task runs.
pub(crate) fn run_bounded_io<F, Fut>(body: F) -> Fut::Output
where
    F: FnOnce() -> Fut + Send + 'static,
    Fut: Future<Output: Send + 'static>,
{
    watched(IO_BOUND, false, body)
}

/// [`run_bounded`] for a test that returns a [`TestResult`]; the error crosses the thread as text.
pub(crate) fn bounded<Fut: Future<Output = TestResult>>(
    test: impl FnOnce() -> Fut + Send + 'static,
) -> TestResult {
    run_bounded(|| async { test().await.map_err(|error| error.to_string()) })?;
    Ok(())
}

/// [`bounded`] on the real clock of [`run_bounded_io`].
pub(crate) fn bounded_io<Fut: Future<Output = TestResult>>(
    test: impl FnOnce() -> Fut + Send + 'static,
) -> TestResult {
    run_bounded_io(|| async { test().await.map_err(|error| error.to_string()) })?;
    Ok(())
}

/// Waits for `condition` on a real-clock runtime, yielding to the loop under test in between.
///
/// Yields instead of sleeping so the wait adds no wall-clock latency; do not use under a paused
/// clock, where a tight yield loop keeps time from auto-advancing. Panics after [`WAIT`] naming
/// `what`.
pub(crate) async fn eventually(what: &str, mut condition: impl FnMut() -> bool) {
    timeout(WAIT, async {
        while !condition() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for {what}"));
}

/// Polls `future` once with a waker that does nothing, so the test controls every later poll.
pub(crate) fn poll_once<F: Future + ?Sized>(future: Pin<&mut F>) -> Poll<F::Output> {
    future.poll(&mut Context::from_waker(Waker::noop()))
}

/// Reserves a [`ClosedPort`].
///
/// # Panics
///
/// Panics if loopback cannot be used, which means a broken test environment.
pub(crate) fn closed_port() -> ClosedPort {
    closed_port::closed_port().expect("loopback can be bound, connected and accepted")
}

/// What a [`MiniUpstream`] does with each connection it accepts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Behaviour {
    /// Closes the connection at once, before any response head.
    Close,
    /// Keeps the connection open and never answers.
    Hold,
    /// Reads the request, answers `200` with a non-empty SSE body framed by its length, and
    /// closes.
    Respond200,
}

/// The body that [`Behaviour::Respond200`] sends: one SSE data event.
pub(crate) const RESPOND_200_BODY: &[u8] = b"data: {\"id\":1}\n\n";

/// A minimal upstream on a loopback port, for in-crate tests that need a real connect.
///
/// The test helpers in `tests/common` are not reachable from `src/`, and the dispatch path of
/// the proxy needs a socket the kernel accepts. Dropping it stops accepting and closes every
/// connection it holds.
#[derive(Debug)]
pub(crate) struct MiniUpstream {
    addr: SocketAddr,
    accepted: Arc<AtomicUsize>,
    task: JoinHandle<()>,
}

impl MiniUpstream {
    /// Binds a loopback port and serves every connection with `behaviour`.
    ///
    /// Panics if loopback cannot be bound, which means a broken test environment.
    pub(crate) async fn start(behaviour: Behaviour) -> Self {
        let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .expect("a loopback port can be bound");
        let addr = listener
            .local_addr()
            .expect("a bound listener has a local address");
        let accepted = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&accepted);
        let task = tokio::spawn(async move {
            // Held connections live as long as the accept loop, which the drop aborts.
            let mut held = Vec::new();
            while let Ok((mut stream, _peer)) = listener.accept().await {
                counter.fetch_add(1, Ordering::SeqCst);
                match behaviour {
                    Behaviour::Close => drop(stream),
                    Behaviour::Hold => held.push(stream),
                    Behaviour::Respond200 => {
                        // A failed exchange shows in the test as a failed response.
                        let _ = respond_200(&mut stream).await;
                    }
                }
            }
        });
        Self {
            addr,
            accepted,
            task,
        }
    }

    /// The address it listens on.
    pub(crate) fn addr(&self) -> SocketAddr {
        self.addr
    }

    /// Connections accepted so far.
    pub(crate) fn accepted(&self) -> usize {
        self.accepted.load(Ordering::SeqCst)
    }
}

impl Drop for MiniUpstream {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// Reads one request (its head, then a body of `content-length` bytes) and answers it.
///
/// Reads the whole request first: closing with unread bytes would reset the connection and
/// could lose the response.
async fn respond_200(stream: &mut tokio::net::TcpStream) -> std::io::Result<()> {
    let mut request = Vec::new();
    let mut buf = [0_u8; 1024];
    let body_start = loop {
        let n = stream.read(&mut buf).await?;
        if n == 0 {
            return Err(std::io::ErrorKind::UnexpectedEof.into());
        }
        request.extend_from_slice(&buf[..n]);
        if let Some(at) = head_end(&request) {
            break at + 4;
        }
    };
    let head = String::from_utf8_lossy(&request[..body_start]).to_ascii_lowercase();
    let length: usize = head
        .lines()
        .find_map(|line| line.strip_prefix("content-length:"))
        .map_or(Ok(0), |value| value.trim().parse())
        .map_err(std::io::Error::other)?;
    while request.len() < body_start + length {
        let n = stream.read(&mut buf).await?;
        if n == 0 {
            return Err(std::io::ErrorKind::UnexpectedEof.into());
        }
        request.extend_from_slice(&buf[..n]);
    }
    let head = format!(
        "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream; charset=utf-8\r\n\
         content-length: {}\r\nconnection: close\r\n\r\n",
        RESPOND_200_BODY.len()
    );
    stream.write_all(head.as_bytes()).await?;
    stream.write_all(RESPOND_200_BODY).await?;
    stream.shutdown().await
}

/// Byte index where the blank line (`\r\n\r\n`) ending an HTTP message head starts.
pub(crate) fn head_end(bytes: &[u8]) -> Option<usize> {
    bytes.windows(4).position(|window| window == b"\r\n\r\n")
}

/// The items of a TOML array of strings, without the brackets.
pub(crate) fn quoted(items: &[&str]) -> String {
    items
        .iter()
        .map(|item| format!("\"{item}\""))
        .collect::<Vec<_>>()
        .join(", ")
}

/// Parses a [`Config`] with one pool `main`: `models` and `upstreams` are the items of its two
/// arrays (see [`quoted`]), `settings` its other keys (`max_in_flight` is required) and `extra`
/// the TOML lines placed before `[pools.main]`.
///
/// The global `[health_check]` is `mode = "off"` unless `extra` has its own: no check runs and a
/// promotion unlocks the trial at once, so a test sees the admission and the trial without a task
/// of the health check beside it. The table goes last, after the pool.
///
/// # Errors
///
/// The resulting TOML is rejected by [`Config::parse`].
pub(crate) fn one_pool_config(
    models: &str,
    upstreams: &str,
    settings: &str,
    extra: &str,
) -> Result<Config, config::Error> {
    let health = if extra.contains("[health_check]") {
        ""
    } else {
        "[health_check]\nmode = \"off\"\n"
    };
    let text = format!(
        "listen_addr = \"127.0.0.1:0\"\n{extra}\n\
         [pools.main]\nmodels = [{models}]\nupstreams = [{upstreams}]\n{settings}\n{health}"
    );
    Config::parse(text, &|_name: &str| None)
}

/// [`one_pool_config`] with `max_in_flight = 4` and no other pool key.
///
/// # Panics
///
/// Panics if the resulting TOML is rejected by [`Config::parse`].
pub(crate) fn minimal_config(models: &[&str], upstreams: &[&str], extra: &str) -> Config {
    one_pool_config(
        &quoted(models),
        &quoted(upstreams),
        "max_in_flight = 4",
        extra,
    )
    .expect("minimal test config is valid")
}

#[test]
fn closed_port_refuses_connects_while_the_guard_lives() {
    let refused = closed_port();

    for attempt in 1..=2 {
        let error = TcpStream::connect_timeout(&refused.addr(), WAIT)
            .expect_err("nothing listens on a closed port");
        assert_eq!(
            error.kind(),
            std::io::ErrorKind::ConnectionRefused,
            "attempt {attempt}"
        );
    }
}

/// Counts the wakes of one task, so a test can tell which waiter a notification reached.
///
/// `SeqCst` so that a wake on another thread is seen by the count the test reads afterwards.
#[derive(Debug, Default)]
pub(crate) struct WakeCount(AtomicUsize);

impl WakeCount {
    /// A fresh count and the `Waker` that increments it.
    pub(crate) fn waker() -> (Arc<Self>, Waker) {
        let count = Arc::new(Self::default());
        let waker = Waker::from(Arc::clone(&count));
        (count, waker)
    }

    /// Wakes counted so far, by `wake` and `wake_by_ref` alike.
    pub(crate) fn get(&self) -> usize {
        self.0.load(Ordering::SeqCst)
    }
}

impl Wake for WakeCount {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

/// Makes `subscriber` the default of the calling thread until the guard is dropped.
///
/// Every test that reads log lines must install its subscriber through this function. While only
/// one subscriber is registered in the process, `tracing` decides whether an event is wanted by
/// asking the thread that reaches it first, and caches the answer for every thread: a test with
/// no subscriber would turn the event off for the test that captures it. With two or more
/// registered, it asks all of them instead.
///
/// The one registered here first, for the life of the process, makes `subscriber` at least the
/// second. It must enable no level: `tracing` then skips every event before its cache until
/// `subscriber` is registered, so no answer is ever cached from a single one.
pub(crate) fn subscribe<S>(subscriber: S) -> DefaultGuard
where
    S: Subscriber + Send + Sync + 'static,
{
    static SILENT: LazyLock<Dispatch> = LazyLock::new(|| {
        Dispatch::new(
            tracing_subscriber::fmt()
                .with_max_level(LevelFilter::OFF)
                .finish(),
        )
    });
    LazyLock::force(&SILENT);
    tracing::subscriber::set_default(subscriber)
}

/// Collects what `tracing` writes, so a test can read the lines of its events.
#[derive(Clone, Default)]
pub(crate) struct Capture(Arc<Mutex<Vec<u8>>>);

impl Capture {
    /// Installs a capturing JSON subscriber for the calling thread until the guard is dropped.
    ///
    /// The subscriber is thread-local: it sees only what this thread logs, so a test sees only
    /// its own events, whatever the other tests log at the same time. The test must therefore
    /// run, and log, on the thread that calls this, such as the current-thread
    /// runtime of [`run_bounded`].
    pub(crate) fn start() -> (Self, DefaultGuard) {
        let capture = Self::default();
        let guard = subscribe(
            tracing_subscriber::fmt()
                .json()
                .with_writer(capture.clone())
                .finish(),
        );
        (capture, guard)
    }

    /// Everything written so far, as text.
    pub(crate) fn text(&self) -> String {
        let bytes = self
            .0
            .lock()
            .expect("the capture lock is never held across a panic")
            .clone();
        String::from_utf8(bytes).expect("tracing writes UTF-8")
    }

    /// Every JSON line written so far, in the order written.
    pub(crate) fn lines(&self) -> Vec<serde_json::Value> {
        self.text()
            .lines()
            .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
            .collect()
    }

    /// `event.name` of every line written so far; a line without one is skipped.
    pub(crate) fn event_names(&self) -> Vec<String> {
        self.lines()
            .iter()
            .filter_map(|line| line["fields"]["event.name"].as_str().map(str::to_owned))
            .collect()
    }
}

impl io::Write for Capture {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0
            .lock()
            .expect("the capture lock is never held across a panic")
            .extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl tracing_subscriber::fmt::MakeWriter<'_> for Capture {
    type Writer = Self;

    fn make_writer(&self) -> Self {
        self.clone()
    }
}

#[test]
fn an_event_first_reached_by_a_thread_without_a_subscriber_is_still_captured() {
    fn log() {
        tracing::info!(event.name = "test.first_reached_elsewhere");
    }
    let (capture, _guard) = Capture::start();

    std::thread::spawn(log)
        .join()
        .expect("the thread only logs");
    log();

    let lines = capture.lines();
    assert_eq!(lines.len(), 1, "only this thread's event: {lines:?}");
    assert_eq!(
        lines[0]["fields"]["event.name"],
        "test.first_reached_elsewhere"
    );
}

/// A pool of the snapshot a [`Shared`] publishes, kept alive by the handle's own `Arc` of it.
///
/// The snapshot sits behind an `ArcSwap`, so a reference into it cannot outlive the load that
/// gave it; the handle keeps the loaded snapshot, so a `&Pool` taken from it lasts as long as
/// the handle does.
#[derive(Debug)]
pub(crate) struct PoolRef {
    snapshot: Arc<Snapshot>,
    index: usize,
}

impl PoolRef {
    /// The pool at `index` of the snapshot published now.
    pub(crate) fn of(shared: &Shared, index: usize) -> Self {
        Self {
            snapshot: shared.snapshot.load_full(),
            index,
        }
    }
}

impl Deref for PoolRef {
    type Target = Pool;

    fn deref(&self) -> &Pool {
        self.snapshot.pool(self.index)
    }
}
