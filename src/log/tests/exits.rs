//! What a panic and an exit leave of the log.
//!
//! The panic hook is process-wide, so these tests run this test binary again and install it in the
//! child process.

use std::fs::File;
use std::io::{self, BufRead, BufReader, Read, Write as _};
use std::os::fd::AsFd;
use std::process::{Command, ExitStatus, Stdio};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

use serde_json::Value;
use tracing::{Level, event};

use super::{AT_ONCE, OUTER, PanicsOnRelease, ROOMY, Recorder};
use crate::log::Log;
use crate::metrics::Counter;
use crate::test_support::TestResult;
use crate::{PanicWatch, install_panic_hook};

/// Tells an exit that did not wait for the writer from one that did.
///
/// Below the half second [`Log::flush`] may wait.
const NO_EXIT_WAIT: Duration = Duration::from_millis(400);

/// Set only for a child process: which scenario it runs.
const SCENARIO: &str = "PINCHLINE_TEST_LOG_CHILD";

const WRITER_FIRST_PANIC: &str = "writer-first-panic";
const WRITER_SECOND_PANIC: &str = "writer-second-panic";
const BLOCKED_WRITER: &str = "blocked-writer";
const READABLE_EXIT_BY_MAIN: &str = "readable-exit-by-main";
const READABLE_EXIT_BY_HOOK: &str = "readable-exit-by-hook";

/// The line a child writes on stderr just before the step whose duration the parent measures.
const READY: &str = "ready";

/// The line a child writes on stderr with how long its own flush took, in milliseconds.
const FLUSHED: &str = "flushed ";

/// The exit code of a child that nothing ended.
const CHILD_SURVIVED: i32 = 3;

/// The lines a child with a readable stdout logs before it panics: far more than a pipe holds.
const BURST: u64 = 2000;

/// The message of those lines.
const QUEUED: &str = "queued before the panic";

/// Does nothing unless one of the tests below started this process.
#[test]
fn child_process() -> TestResult {
    let Ok(scenario) = std::env::var(SCENARIO) else {
        return Ok(());
    };
    // The test harness may have left its own line open: the first JSON line starts on a new one.
    println!();
    match scenario.as_str() {
        WRITER_FIRST_PANIC => writer_first_panic(),
        WRITER_SECOND_PANIC => writer_second_panic(),
        BLOCKED_WRITER => second_panic_with_blocked_writer(),
        READABLE_EXIT_BY_MAIN => panic_with_readable_stdout(false),
        READABLE_EXIT_BY_HOOK => panic_with_readable_stdout(true),
        other => Err(format!("unknown scenario {other}").into()),
    }
}

/// The start of a run: the panic hook and the subscriber, both on `log`.
fn start_as_main_does(log: &Log) -> TestResult<PanicWatch> {
    let watch = install_panic_hook(log.clone());
    tracing_subscriber::fmt()
        .json()
        .with_writer(log.clone())
        .log_internal_errors(false)
        .try_init()
        .map_err(|error| error.to_string())?;
    Ok(watch)
}

fn wait_for_panic(watch: &PanicWatch) -> TestResult {
    tokio::runtime::Builder::new_current_thread()
        .build()?
        .block_on(watch.requested());
    Ok(())
}

fn tell_parent(text: &str) -> TestResult {
    io::stderr().write_all(format!("{text}\n").as_bytes())?;
    Ok(())
}

/// Lets the panic hook see one panic of a thread started for it.
fn panic_on_a_thread_of_its_own(panics: impl FnOnce() + Send + 'static) {
    // The join reports the panic itself, which is the point of the thread.
    let _ = thread::spawn(panics).join();
}

fn writer_first_panic() -> TestResult {
    let log = Log::spawn(PanicsOnRelease(Recorder::default()), ROOMY, Counter::new())?;
    let watch = start_as_main_does(&log)?;
    event!(Level::INFO, "the line the writer panics on");

    wait_for_panic(&watch)?;
    let asked = Instant::now();
    log.flush();
    tell_parent(&format!("{FLUSHED}{}", asked.elapsed().as_millis()))?;
    std::process::exit(1);
}

fn writer_second_panic() -> TestResult {
    let log = Log::spawn(PanicsOnRelease(Recorder::default()), ROOMY, Counter::new())?;
    let watch = start_as_main_does(&log)?;
    tell_parent(READY)?;
    // The writer panics while it writes the line of this panic: the second one is its own.
    panic_on_a_thread_of_its_own(|| panic!("test: the first panic"));

    wait_for_panic(&watch)?;
    // A drain that does not end: only the hook can end the process.
    let (_held, never) = mpsc::sync_channel::<()>(1);
    let _ = never.recv_timeout(OUTER);
    std::process::exit(CHILD_SURVIVED);
}

fn second_panic_with_blocked_writer() -> TestResult {
    let sink = Recorder::held();
    let log = Log::spawn(sink.clone(), ROOMY, Counter::new())?;
    let watch = start_as_main_does(&log)?;
    panic_on_a_thread_of_its_own(|| panic!("test: the first panic"));
    sink.wait_entered();
    wait_for_panic(&watch)?;

    tell_parent(READY)?;
    panic_on_a_thread_of_its_own(|| panic!("test: the second panic"));
    std::process::exit(CHILD_SURVIVED);
}

/// Stdout as the writer has it, held until the child lets it go.
struct HeldStdout {
    gate: Option<mpsc::Receiver<()>>,
    stdout: File,
}

impl io::Write for HeldStdout {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if let Some(gate) = self.gate.take() {
            // An error means the child is past caring about the gate.
            let _ = gate.recv();
        }
        self.stdout.write(buf)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn panic_with_readable_stdout(second_panic: bool) -> TestResult {
    let (open, gate) = mpsc::sync_channel(1);
    let stdout = HeldStdout {
        gate: Some(gate),
        stdout: File::from(io::stdout().as_fd().try_clone_to_owned()?),
    };
    let log = Log::spawn(stdout, ROOMY, Counter::new())?;
    let watch = start_as_main_does(&log)?;
    let padding = "x".repeat(200);
    for n in 0..BURST {
        event!(Level::INFO, n, padding, "{QUEUED}");
    }
    panic_on_a_thread_of_its_own(|| panic!("test: the first panic"));
    // Opened only now, so that nearly every line is still queued when the exit is decided: an
    // exit that did not wait for the writer would lose them.
    open.send(())?;

    if second_panic {
        panic_on_a_thread_of_its_own(|| panic!("test: the second panic"));
        std::process::exit(CHILD_SURVIVED);
    }
    wait_for_panic(&watch)?;
    log.flush();
    std::process::exit(1);
}

/// What a child process left behind.
struct Ran {
    status: ExitStatus,
    stdout: String,
    stderr: String,
    /// From the [`READY`] line to the end of the process.
    after_ready: Option<Duration>,
}

/// Runs `scenario` in a child, reading both pipes so that it never blocks on a full one.
fn run_child(scenario: &str) -> TestResult<Ran> {
    let module = module_path!();
    // The harness names a test by its path inside the crate.
    let module = module
        .split_once("::")
        .map_or(module, |(_crate, path)| path);
    let mut child = Command::new(std::env::current_exe()?)
        .args([
            "--exact",
            &format!("{module}::child_process"),
            "--nocapture",
        ])
        .env(SCENARIO, scenario)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    let mut stdout = child.stdout.take().ok_or("no stdout pipe")?;
    let mut stderr = BufReader::new(child.stderr.take().ok_or("no stderr pipe")?);

    let (out_done, out) = mpsc::sync_channel(1);
    thread::spawn(move || {
        let mut bytes = Vec::new();
        let read = stdout.read_to_end(&mut bytes).map(|_| bytes);
        let _ = out_done.send(read);
    });
    let (err_done, err) = mpsc::sync_channel(1);
    thread::spawn(move || {
        let mut text = String::new();
        let mut ready = None;
        let read = loop {
            let start = text.len();
            match stderr.read_line(&mut text) {
                Ok(0) => break Ok(()),
                Ok(_) => {
                    if text[start..].trim_end() == READY {
                        ready = Some(Instant::now());
                    }
                }
                Err(error) => break Err(error),
            }
        };
        // The pipe ends when the process does.
        let after_ready = ready.map(|at: Instant| at.elapsed());
        let _ = err_done.send(read.map(|()| (text, after_ready)));
    });

    let deadline = Instant::now() + OUTER;
    let left = || deadline.saturating_duration_since(Instant::now());
    let (Ok(stdout), Ok(stderr)) = (out.recv_timeout(left()), err.recv_timeout(left())) else {
        child.kill()?;
        child.wait()?;
        return Err(format!("{scenario}: the child process did not end").into());
    };
    let (stderr, after_ready) = stderr?;
    Ok(Ran {
        status: child.wait()?,
        stdout: String::from_utf8_lossy(&stdout?).into_owned(),
        stderr,
        after_ready,
    })
}

impl Ran {
    fn assert_exit_1(&self) {
        assert_eq!(
            self.status.code(),
            Some(1),
            "the child ended with {}\n{}",
            self.status,
            self.stderr
        );
    }
}

#[test]
fn writer_thread_first_panic_drains_and_exits_1_without_waiting() -> TestResult {
    let ran = run_child(WRITER_FIRST_PANIC)?;

    ran.assert_exit_1();
    // The child reports its flush only after the watch has asked for the drain.
    let waited: u64 = ran
        .stderr
        .lines()
        .find_map(|line| line.strip_prefix(FLUSHED))
        .ok_or("the child did not get past the drain request")?
        .parse()?;
    let waited = Duration::from_millis(waited);
    assert!(
        waited < NO_EXIT_WAIT,
        "the exit waited {waited:?} for a writer that had ended"
    );
    Ok(())
}

#[test]
fn writer_thread_second_panic_exits_1_without_waiting() -> TestResult {
    let ran = run_child(WRITER_SECOND_PANIC)?;

    ran.assert_exit_1();
    let took = ran.after_ready.ok_or("the child did not get ready")?;
    assert!(
        took < NO_EXIT_WAIT,
        "the writer thread waited for itself: {took:?}"
    );
    Ok(())
}

#[test]
fn second_panic_with_blocked_writer_exits_within_1s() -> TestResult {
    let ran = run_child(BLOCKED_WRITER)?;

    ran.assert_exit_1();
    let took = ran.after_ready.ok_or("the child did not get ready")?;
    assert!(took < AT_ONCE, "the exit took {took:?}");
    Ok(())
}

#[test]
fn readable_stdout_loses_no_panic_line_at_exit() -> TestResult {
    for (scenario, panics) in [
        (READABLE_EXIT_BY_MAIN, &["process.panic.detected"][..]),
        (
            READABLE_EXIT_BY_HOOK,
            &["process.panic.detected", "process.panic.repeated"][..],
        ),
    ] {
        let ran = run_child(scenario)?;

        ran.assert_exit_1();
        // The other lines on stdout are those of the test harness.
        let lines: Vec<Value> = ran
            .stdout
            .lines()
            .filter(|line| line.starts_with('{'))
            .map(serde_json::from_str)
            .collect::<Result<_, _>>()?;
        let queued: Vec<u64> = lines
            .iter()
            .filter(|line| line["fields"]["message"] == QUEUED)
            .filter_map(|line| line["fields"]["n"].as_u64())
            .collect();
        assert!(
            queued.iter().copied().eq(0..BURST),
            "{scenario}: {} of {BURST} lines written",
            queued.len()
        );
        let named: Vec<&str> = lines
            .iter()
            .filter_map(|line| line["fields"]["event.name"].as_str())
            .collect();
        assert_eq!(named, panics, "{scenario}");
    }
    Ok(())
}
