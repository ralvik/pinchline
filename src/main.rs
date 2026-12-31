//! Command-line entry point of pinchline: arguments, logging, runtime, signals and exit codes.

use std::ffi::OsString;
use std::future::poll_fn;
use std::io::Write;
use std::path::PathBuf;
use std::process::ExitCode;
use std::task::{Context, Poll};

use pinchline::config::{Config, process_env};
use pinchline::log::Log;
use pinchline::metrics::Metrics;
use pinchline::{PanicWatch, RunError};
use tokio::signal::unix::{SignalKind, signal};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tracing::{Level, event};

#[cfg(test)]
mod main_tests;

/// Uses mimalloc for lower overhead on allocation-heavy request paths.
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

const EXIT_SUCCESS: u8 = 0;
/// Configuration or runtime failure; supervisors restart on any non-zero code.
const EXIT_FAILURE: u8 = 1;
/// Command-line misuse; distinct from `EXIT_FAILURE` so scripts can tell them apart.
const EXIT_USAGE: u8 = 2;

const USAGE: &str = "\
usage: pinchline --config <path>
       pinchline --check-config <path>
       pinchline --help
       pinchline --version

options:
  --config <path>        run the proxy with the given configuration file
  --check-config <path>  validate the configuration file and exit
  --help                 print this help and exit
  --version              print the version and exit
";

enum Command {
    Run(PathBuf),
    CheckConfig(PathBuf),
    Help,
    Version,
}

/// What a command wants printed and the exit code to end with.
///
/// Async code returns this instead of printing, because stdout and stderr
/// writes block the runtime thread.
struct Outcome {
    stdout: String,
    stderr: String,
    code: u8,
}

impl Outcome {
    fn success(stdout: String, stderr: String) -> Self {
        Self {
            stdout,
            stderr,
            code: EXIT_SUCCESS,
        }
    }

    fn ended(ending: &Ending) -> Self {
        Self {
            stdout: String::new(),
            stderr: match ending {
                Ending::StartupFailed(error) => format!("error: {error}\n"),
                _ => String::new(),
            },
            code: exit_code(ending),
        }
    }

    fn failure(message: String) -> Self {
        Self {
            stdout: String::new(),
            stderr: message,
            code: EXIT_FAILURE,
        }
    }

    fn emit(self) -> ExitCode {
        out(&self.stdout);
        err(&self.stderr);
        ExitCode::from(self.code)
    }
}

/// Writes to stdout, ignoring errors.
///
/// A broken pipe must not panic or change the exit code.
fn out(text: &str) {
    let _ = std::io::stdout().lock().write_all(text.as_bytes());
}

fn err(text: &str) {
    let _ = std::io::stderr().lock().write_all(text.as_bytes());
}

#[derive(Debug, thiserror::Error)]
enum UsageError {
    #[error("unexpected non-UTF-8 argument")]
    NonUtf8Argument,
    #[error("{0} requires a path")]
    MissingPath(String),
    #[error("{0} given more than once")]
    DuplicateFlag(String),
    #[error("--config and --check-config are mutually exclusive")]
    ConflictingFlags,
    #[error("no arguments given")]
    NoArguments,
    #[error("unexpected argument `{0}`")]
    UnexpectedArgument(String),
}

/// Parses CLI arguments left to right over `OsString`, failing on the first problem.
///
/// `--help` and `--version` win only when met in flag position, so an earlier unknown argument is
/// still a usage error. A value starting with `--` after a path flag is rejected rather than taken
/// as a path, so a forgotten path never swallows the next flag; a real path of that form is
/// spelled `./--name`. The check is on raw bytes to keep non-UTF-8 paths valid.
fn parse_args<I: Iterator<Item = OsString>>(mut args: I) -> Result<Command, UsageError> {
    let mut run: Option<PathBuf> = None;
    let mut check: Option<PathBuf> = None;
    while let Some(arg) = args.next() {
        let Some(flag) = arg.to_str() else {
            return Err(UsageError::NonUtf8Argument);
        };
        match flag {
            "--help" => return Ok(Command::Help),
            "--version" => return Ok(Command::Version),
            "--config" | "--check-config" => {
                let value = args
                    .next()
                    .ok_or_else(|| UsageError::MissingPath(flag.to_owned()))?;
                if value.as_encoded_bytes().starts_with(b"--") {
                    return Err(UsageError::MissingPath(flag.to_owned()));
                }
                let slot = if flag == "--config" {
                    &mut run
                } else {
                    &mut check
                };
                if slot.replace(PathBuf::from(value)).is_some() {
                    return Err(UsageError::DuplicateFlag(flag.to_owned()));
                }
            }
            other => return Err(UsageError::UnexpectedArgument(other.to_owned())),
        }
    }
    match (run, check) {
        (Some(p), None) => Ok(Command::Run(p)),
        (None, Some(p)) => Ok(Command::CheckConfig(p)),
        (Some(_), Some(_)) => Err(UsageError::ConflictingFlags),
        (None, None) => Err(UsageError::NoArguments),
    }
}

fn main() -> ExitCode {
    match parse_args(std::env::args_os().skip(1)) {
        Ok(Command::Help) => {
            out(USAGE);
            ExitCode::SUCCESS
        }
        Ok(Command::Version) => {
            out(&format!("pinchline {}\n", env!("CARGO_PKG_VERSION")));
            ExitCode::SUCCESS
        }
        Ok(Command::CheckConfig(path)) => block_on(
            tokio::runtime::Builder::new_current_thread(),
            check_config(path),
        )
        .emit(),
        Ok(Command::Run(path)) => run_proxy(path).emit(),
        Err(e) => {
            err(&format!("error: {e}\n\n{USAGE}"));
            ExitCode::from(EXIT_USAGE)
        }
    }
}

/// Sets up what must outlive the runtime, then runs the proxy on it.
fn run_proxy(path: PathBuf) -> Outcome {
    let metrics = Metrics::new();
    let log = match Log::to_stdout(metrics.log_lines_dropped().clone()) {
        Ok(log) => log,
        Err(e) => return Outcome::failure(format!("error: cannot start the log writer: {e}\n")),
    };
    // Before the runtime exists, so that no worker thread can panic unseen.
    let watch = pinchline::install_panic_hook(log.clone());
    let outcome = block_on(
        tokio::runtime::Builder::new_multi_thread(),
        run(path, metrics, log.clone(), watch),
    );
    // `run` has queued its last line by now, how it ended included, and the process is about to
    // exit. The writer is a thread of its own, so it needs no runtime.
    log.flush();
    outcome
}

/// Built by hand because `#[tokio::main]` hides an `expect` on runtime construction.
///
/// `fut` runs as a task and only its handle is waited for here, so that a panic in it comes back
/// as an error. Unwinding through this function would skip the background shutdown below.
fn block_on(
    mut builder: tokio::runtime::Builder,
    fut: impl Future<Output = Outcome> + Send + 'static,
) -> Outcome {
    match builder.enable_all().build() {
        Ok(runtime) => {
            let task = runtime.spawn(fut);
            // Nothing aborts the task, so an error is a panic, which the panic hook has reported.
            let outcome = runtime
                .block_on(task)
                .unwrap_or_else(|_panicked| Outcome::ended(&Ending::ControlPanic));
            // Dropping the runtime would wait for every blocking task, a hung DNS lookup included.
            runtime.shutdown_background();
            outcome
        }
        Err(e) => Outcome::failure(format!("error: cannot start the async runtime: {e}\n")),
    }
}

async fn check_config(path: PathBuf) -> Outcome {
    match Config::load(&path, &process_env).await {
        Ok(config) => Outcome::success(
            "configuration OK\n".to_owned(),
            config.warnings.iter().fold(String::new(), |mut out, w| {
                out.push_str("warning: ");
                out.push_str(&w.to_string());
                out.push('\n');
                out
            }),
        ),
        Err(e) => Outcome::failure(format!("error: {e}\n")),
    }
}

/// How a run came to an end.
#[derive(Debug)]
enum Ending {
    /// The proxy returned an error before it served anything.
    StartupFailed(RunError),
    /// A `SIGTERM` or `SIGINT` started the drain, and it ran to its end.
    DrainedBySignal,
    /// A panic started the drain, or happened during it, and the drain ran to its end.
    DrainedByPanic,
    /// A signal arrived after the first one and ended the process without waiting for the drain.
    SecondSignal,
    /// The task that serves and drains, or the one that waits for it, panicked.
    ///
    /// There was no drain to wait for.
    ControlPanic,
}

/// Only a drain asked for by a signal succeeds: after anything else the supervisor must restart.
fn exit_code(ending: &Ending) -> u8 {
    match ending {
        Ending::DrainedBySignal => EXIT_SUCCESS,
        Ending::StartupFailed(_)
        | Ending::DrainedByPanic
        | Ending::SecondSignal
        | Ending::ControlPanic => EXIT_FAILURE,
    }
}

async fn run(path: PathBuf, metrics: Metrics, log: Log, watch: PanicWatch) -> Outcome {
    let init = tracing_subscriber::fmt()
        .json()
        .with_writer(log)
        // `log` never fails a write. A writer that did would be reported with `eprintln!`, which
        // panics when stderr is broken: inside the panic hook, that aborts the process.
        .log_internal_errors(false)
        // Both an unset and a malformed `RUST_LOG` fall back to `"info"`: a bad log filter must
        // never stop the proxy from starting.
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .try_init();
    if let Err(e) = init {
        return Outcome::failure(format!("error: cannot initialise logging: {e}\n"));
    }
    // Before the proxy binds anything: a signal that finds no handler takes its default action
    // and ends the process without a drain.
    let (mut terminate, mut interrupt) = match (
        signal(SignalKind::terminate()),
        signal(SignalKind::interrupt()),
    ) {
        (Ok(terminate), Ok(interrupt)) => (terminate, interrupt),
        (Err(e), _) | (_, Err(e)) => {
            return Outcome::failure(format!(
                "error: cannot install the SIGTERM and SIGINT handlers: {e}\n"
            ));
        }
    };
    let (stop, stopped) = oneshot::channel::<()>();
    // A task of its own, so that its panic comes back as a `JoinError`, to be told apart from the
    // other endings, instead of unwinding through this future.
    let shutdown = async move {
        // A sender dropped without sending is a request to stop as well.
        let _ = stopped.await;
    };
    let app = tokio::spawn(pinchline::run(path, shutdown, metrics));
    let ending = supervise(
        app,
        |cx| match terminate.poll_recv(cx) {
            Poll::Ready(got) => Poll::Ready(got),
            Poll::Pending => interrupt.poll_recv(cx),
        },
        watch.requested(),
        || watch.panicked(),
        stop,
    )
    .await;
    if let Ending::StartupFailed(error) = &ending {
        log_startup_failure(error);
    }
    Outcome::ended(&ending)
}

/// Waits for `app`, the task that serves and drains, and says how the run ended.
///
/// `stop` asks `app` to drain. It is sent at the first signal or panic, whichever comes first.
/// Signals are counted on their own, so the first one after a panic changes nothing, and the
/// second one ends the wait with the drain still running.
///
/// `poll_signal` yields each termination signal, `None` if no more can arrive. `panic_seen`
/// resolves at the first panic, and `panicked` says whether there was one, for a panic that
/// strikes once the drain has begun.
async fn supervise(
    mut app: JoinHandle<Result<(), RunError>>,
    mut poll_signal: impl FnMut(&mut Context<'_>) -> Poll<Option<()>>,
    panic_seen: impl Future<Output = ()>,
    panicked: impl Fn() -> bool,
    stop: oneshot::Sender<()>,
) -> Ending {
    let mut stop = Some(stop);
    let mut panic_seen = std::pin::pin!(panic_seen);
    let mut signalled = false;
    loop {
        tokio::select! {
            joined = &mut app => return match joined {
                Ok(Ok(())) if panicked() => Ending::DrainedByPanic,
                Ok(Ok(())) => Ending::DrainedBySignal,
                Ok(Err(error)) => Ending::StartupFailed(error),
                Err(_) => Ending::ControlPanic,
            },
            Some(()) = poll_fn(&mut poll_signal) => {
                if signalled {
                    event!(
                        name: "process.signal.repeated",
                        Level::WARN,
                        event.name = "process.signal.repeated",
                        "second signal: exiting without finishing the drain"
                    );
                    return Ending::SecondSignal;
                }
                signalled = true;
                request_stop(&mut stop);
            }
            // Disabled once the stop is sent, which also keeps a completed future from being
            // polled again.
            () = &mut panic_seen, if stop.is_some() => request_stop(&mut stop),
        }
    }
}

/// Resolves the shutdown future of the proxy, once.
fn request_stop(stop: &mut Option<oneshot::Sender<()>>) {
    if let Some(stop) = stop.take() {
        // An error means the proxy has already returned, which needs no stop.
        let _ = stop.send(());
    }
}

fn log_startup_failure(error: &RunError) {
    // `RunError` text holds no secret: config errors name keys, never values,
    // and the only path is the one the operator passed on the command line.
    event!(
        name: "process.run.failed",
        Level::ERROR,
        event.name = "process.run.failed",
        error.message = error.to_string(),
        "startup failed: {{error.message}}"
    );
}
