//! pinchline: an OpenAI-compatible reverse proxy for self-hosted inference engines.
//!
//! pinchline is an **application crate**: the binary in `src/main.rs` is the
//! product. The library exists so tests can run the proxy in-process; it has no
//! stable API.
//!
//! # Modules
//!
//! - [`config`]: loads, validates and types the TOML configuration file.
//! - [`reply`]: the answers the proxy generates itself, such as error
//!   responses and SSE error frames.
//! - [`server`]: listeners, accept loop and per-connection serving.
//! - [`io`]: socket options, the client socket wrapper that evicts a stalled reader and lingers
//!   at close over an unread body, and the upstream socket wrapper that resets on unclean close
//!   and defers peer-closed write errors so hyper can read an early response.
//! - [`log`]: the bounded buffer and the thread that write the log lines, so that a stdout nobody
//!   reads never holds up a request.
//! - [`metrics`]: counters, gauges, histograms, the guards that record request outcomes, the
//!   access log and the text of `/metrics`.
//! - [`stream`]: the pull-based response body, SSE header hold, keep-alive line tracking,
//!   streaming and unary deadlines, and mid-stream SSE error frames.
//! - [`probe`]: reads `model` and `stream` from a request body without parsing the rest.
//! - [`state`]: the state shared by every request of one proxy instance, including the body
//!   budget, DNS lookup limiter, routing snapshot, read-only view of the pools and the reload
//!   that replaces the snapshot.
//! - [`upstream`]: bounded DNS resolution, multi-address dialing under one connect timeout, and
//!   HTTP/1.1 dispatch, one connection per request.
//!
//! The entry point is [`run`]; process-level failures are reported as
//! [`RunError`]. [`install_panic_hook`] turns the first panic into a request to drain.

use std::convert::Infallible;
use std::panic::{Location, PanicHookInfo};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use http::{HeaderMap, HeaderName, HeaderValue};
use tokio::signal::unix::{Signal, SignalKind, signal};
use tokio::sync::Notify;
use tracing::{Level, event};

use crate::log::Log;
use crate::metrics::Metrics;

mod body;
pub mod config;
mod health;
pub mod io;
pub mod log;
pub mod metrics;
#[cfg(test)]
mod panic_tests;
mod pool;
pub mod probe;
mod proxy;
pub mod reply;
pub mod server;
pub mod state;
pub mod stream;
#[cfg(test)]
mod test_support;
pub mod upstream;

#[cfg(fuzzing)]
pub use proxy::fuzzing;

/// Iterates non-empty comma-separated list members across all `name` headers (RFC 9110 §5.6.1).
///
/// Each member is trimmed with `trim_ascii`, which matches RFC 9110 optional whitespace (SP /
/// HTAB) because `HeaderValue` rejects every other control byte.
pub(crate) fn header_tokens(headers: &HeaderMap, name: HeaderName) -> impl Iterator<Item = &[u8]> {
    headers
        .get_all(name)
        .iter()
        .flat_map(|value| value.as_bytes().split(|&byte| byte == b','))
        .map(<[u8]>::trim_ascii)
        .filter(|token| !token.is_empty())
}

/// Returns the `type/subtype` essence of a `Content-Type` header before the first `;`.
///
/// Trimmed with `trim_ascii` (see [`header_tokens`]).
pub(crate) fn media_essence(value: &HeaderValue) -> &[u8] {
    value
        .as_bytes()
        .split(|&byte| byte == b';')
        .next()
        .unwrap_or_default()
        .trim_ascii()
}

/// Process-level error: configuration or startup failure, never an HTTP response.
///
/// Request-path failures are [`reply::Error`] instead.
#[derive(Debug, thiserror::Error)]
pub enum RunError {
    /// The configuration file could not be read, parsed or validated.
    #[error(transparent)]
    Config(#[from] config::Error),
    /// The configured listen address could not be bound.
    #[error("cannot bind {addr}: {source}")]
    Bind {
        /// Address that was requested.
        addr: std::net::SocketAddr,
        /// OS error from the bind.
        source: std::io::Error,
    },
    /// The `SIGHUP` handler could not be installed.
    #[error("cannot install the SIGHUP handler: {0}")]
    Signal(#[source] std::io::Error),
}

/// Loads `path` and serves until `shutdown` resolves, reloading on every `SIGHUP`.
///
/// The proxy counts in `metrics`, which the caller creates first because the log writer counts its
/// dropped lines there.
///
/// # Errors
///
/// Returns [`RunError::Signal`] if the `SIGHUP` handler cannot be installed,
/// [`RunError::Config`] if the file is missing, malformed or fails validation,
/// and [`RunError::Bind`] if a listener cannot be bound. A reload that fails is
/// logged and refused, never an error of `run`.
///
/// # Examples
///
/// ```no_run
/// // `no_run`: it needs a real configuration file on disk.
/// use pinchline::metrics::Metrics;
///
/// # async fn demo() -> Result<(), pinchline::RunError> {
/// pinchline::run("pinchline.toml", std::future::pending(), Metrics::new()).await
/// # }
/// ```
pub async fn run(
    path: impl AsRef<std::path::Path>,
    shutdown: impl Future<Output = ()> + Send + 'static,
    metrics: Metrics,
) -> Result<(), RunError> {
    // First: the default action of `SIGHUP` ends the process, so the handler precedes anything
    // slow, the read of the file included.
    let hangups = signal(SignalKind::hangup()).map_err(RunError::Signal)?;
    let path = path.as_ref();
    let config = config::Config::load(path, &config::process_env).await?;

    let upstreams: usize = config.pools.values().map(|p| p.upstreams.len()).sum();
    let pools = config.pools.len();
    event!(
        name: "config.load.completed",
        Level::INFO,
        event.name = "config.load.completed",
        service.version = env!("CARGO_PKG_VERSION"),
        server.address = %config.listen_addr,
        admin.address = config.admin_addr.map(tracing::field::display),
        pool.count = pools,
        upstream.count = upstreams,
        "configuration loaded: {{pool.count}} pools, {{upstream.count}} upstreams, listening on {{server.address}}"
    );
    state::log_load_warnings(&config.warnings);

    let target = server::nofile_target(config.limits.max_connections);
    // A shortfall is never fatal: the accept loop copes with `EMFILE` by backing off.
    match server::raise_nofile(target) {
        Ok(nofile) if nofile.short => event!(
            name: "process.nofile.low",
            Level::WARN,
            event.name = "process.nofile.low",
            process.nofile.granted = nofile.granted,
            process.nofile.target = target,
            "open-file limit {{process.nofile.granted}} is below the {{process.nofile.target}} \
             needed for max_connections"
        ),
        Ok(_) => {}
        Err(error) => event!(
            name: "process.nofile.low",
            Level::WARN,
            event.name = "process.nofile.low",
            process.nofile.target = target,
            error.message = %error,
            "cannot raise the open-file limit to {{process.nofile.target}}: {{error.message}}"
        ),
    }

    let server = server::Server::bind_with(config, metrics).await?;
    event!(
        name: "server.listen.started",
        Level::INFO,
        event.name = "server.listen.started",
        server.address = %server.local_addr(),
        admin.address = server.admin_addr().map(tracing::field::display),
        "listening on {{server.address}}"
    );
    let reloads = reload_loop(path, hangups, server.reloader());
    // `serve` first: once it returns, the loop is dropped wherever it waits. Dropping it in the
    // middle of reading the file is harmless, and `apply` itself never awaits.
    tokio::select! {
        biased;
        () = server.serve(shutdown) => {}
        never = reloads => match never {},
    }
    Ok(())
}

/// What the panic hook does with a panic, decided from the panics that came before it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PanicAction {
    /// Wake the waiter of [`PanicWatch::requested`], which drains the process before it exits.
    RequestShutdown,
    /// End the process at once: a drain is already running, or was asked for.
    Exit,
}

fn panic_action(panics_before: usize) -> PanicAction {
    if panics_before == 0 {
        PanicAction::RequestShutdown
    } else {
        PanicAction::Exit
    }
}

/// The state the panic hook shares with its [`PanicWatch`].
#[derive(Debug, Default)]
struct Panics {
    count: AtomicUsize,
    notify: Notify,
}

/// Tells whether the hook of [`install_panic_hook`] has seen a panic, and when.
#[derive(Debug)]
pub struct PanicWatch {
    panics: Arc<Panics>,
}

impl PanicWatch {
    /// Resolves once a panic has been seen, at once if one already was.
    ///
    /// Cancel-safe: a wake-up taken by a future dropped before it completes passes to another
    /// waiter.
    pub async fn requested(&self) {
        // The hook adds to the count before it notifies, and a notification with nobody waiting
        // is kept for the next waiter, so a panic between the check and the wait is not missed.
        while !self.panicked() {
            self.panics.notify.notified().await;
        }
        // The hook wakes a single waiter; passing the wake-up on lets every caller resolve. At
        // most one is ever stored, and only once the count is no longer zero.
        self.panics.notify.notify_one();
    }

    /// Whether a panic has been seen since the hook was installed.
    #[must_use]
    pub fn panicked(&self) -> bool {
        self.panics.count.load(Ordering::Acquire) > 0
    }
}

/// Installs the process-wide panic hook that turns the first panic into a request to drain.
///
/// The first panic is logged as one JSON line; then the returned watch resolves. A second panic is
/// logged and ends the process with exit code `1`, because the drain it would interrupt cannot be
/// run twice; `log`, the writer of the log subscriber, is flushed first, or that line would die
/// with the process. Install the hook before any thread that may panic is started.
///
/// The line gives the source location, and the message only if it was fixed at compile time. The
/// hook replaces the standard one, which would print every message on stderr, so nothing else
/// reports the panic: no thread name and no backtrace, whatever `RUST_BACKTRACE` says.
#[must_use = "without its watch, nothing drains the process after a panic"]
pub fn install_panic_hook(log: Log) -> PanicWatch {
    let panics = Arc::new(Panics::default());
    let seen = Arc::clone(&panics);
    std::panic::set_hook(Box::new(move |info: &PanicHookInfo<'_>| {
        // A `&'static str` payload was fixed at compile time, like the literal of a `panic!`. Any
        // other text was formatted at run time, maybe from the data being processed when the
        // panic struck, so it is left out.
        let static_message = info.payload().downcast_ref::<&'static str>().copied();
        let location = info.location();
        let file = location.map(Location::file);
        let line = location.map(Location::line);
        match panic_action(seen.count.fetch_add(1, Ordering::AcqRel)) {
            PanicAction::RequestShutdown => {
                event!(
                    name: "process.panic.detected",
                    Level::ERROR,
                    event.name = "process.panic.detected",
                    code.file.path = file,
                    code.line.number = line,
                    panic.message = static_message,
                    "panic detected: shutting down with failure"
                );
                seen.notify.notify_one();
            }
            PanicAction::Exit => {
                event!(
                    name: "process.panic.repeated",
                    Level::ERROR,
                    event.name = "process.panic.repeated",
                    code.file.path = file,
                    code.line.number = line,
                    panic.message = static_message,
                    "second panic: exiting without finishing the drain"
                );
                log.flush();
                std::process::exit(1);
            }
        }
    }));
    PanicWatch { panics }
}

/// Reads `path` again and applies it at every `SIGHUP`, for as long as it is polled.
///
/// The handler merges signals, so the ones that arrive while a reload runs give one more reload.
/// A reload that fails is counted and logged by [`state::Reloader::apply`] and changes nothing.
async fn reload_loop(path: &Path, mut hangups: Signal, reloader: state::Reloader) -> Infallible {
    // `None` once the runtime's signal driver is gone; waiting on then keeps `serve` running.
    while hangups.recv().await.is_some() {
        let loaded = config::Config::load(path, &config::process_env).await;
        // Already logged and counted; the configuration that serves stays on a refusal.
        let _ = reloader.apply(loaded);
    }
    std::future::pending().await
}

// Runs the crate's `compile_fail` doctests under `cargo test`: integration tests cannot assert that
// a type is non-constructible from outside the crate, but doctests are compiled as separate
// downstream crates. A module rather than an item so that no dead-code lint needs overriding.
#[cfg(doctest)]
#[doc = include_str!("../tests/construction.md")]
mod construction_docs {}
