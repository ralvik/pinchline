//! Command-line contract: exit codes, which stream is used, and that the offending key or path is
//! named.

#[cfg(unix)]
mod blocked_stdout;
#[cfg(unix)]
mod emfile;
#[cfg(unix)]
mod reload_signals;
#[cfg(unix)]
mod support;

#[cfg(unix)]
use std::ffi::OsStr;
use std::io::{BufRead, BufReader, Read};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::mpsc;
use std::time::{Duration, Instant};

struct Run {
    code: i32,
    stdout: String,
    stderr: String,
}

fn run_with(args: &[&str], set: &[(&str, &str)], unset: &[&str]) -> Result<Run, String> {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_pinchline"));
    cmd.args(args);
    for (k, v) in set {
        cmd.env(k, v);
    }
    for k in unset {
        cmd.env_remove(k);
    }
    let out = cmd.output().map_err(|e| e.to_string())?;
    Ok(Run {
        code: out.status.code().ok_or("terminated by signal")?,
        stdout: String::from_utf8_lossy(&out.stdout).into_owned(),
        stderr: String::from_utf8_lossy(&out.stderr).into_owned(),
    })
}

fn run(args: &[&str]) -> Result<Run, String> {
    run_with(args, &[], &[])
}

/// A rejected command line: exit code 2, a message on stderr and nothing on stdout.
fn assert_usage_error(r: &Run, what: &str) {
    assert_eq!(r.code, 2, "{what}: stderr: {}", r.stderr);
    assert!(!r.stderr.is_empty(), "{what}: nothing on stderr");
    assert_eq!(r.stdout, "", "{what}: stdout");
}

/// Temp file removed on drop.
struct TempFile(PathBuf);

impl TempFile {
    fn path(&self) -> Result<&str, String> {
        self.0
            .to_str()
            .ok_or_else(|| "non-UTF-8 temp path".to_owned())
    }
}

impl Drop for TempFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

fn temp_config(tag: &str, content: &str) -> Result<TempFile, String> {
    static COUNTER: AtomicU32 = AtomicU32::new(0);
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    let path = std::env::temp_dir().join(format!(
        "pinchline-cli-test-{}-{n}-{tag}.toml",
        std::process::id()
    ));
    std::fs::write(&path, content).map_err(|e| e.to_string())?;
    Ok(TempFile(path))
}

const POOL: &str =
    "[pools.chat]\nmodels = [\"m1\"]\nupstreams = [\"http://127.0.0.1:8001\"]\nmax_in_flight = 4\n";

/// Exit status of a Rust process that ended by panicking.
#[cfg(unix)]
const PANIC_EXIT_CODE: i32 = 101;

fn example_path() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("config.example.toml")
}

#[test]
fn check_config_accepts_example_toml() {
    let example = example_path();
    let r = run(&["--check-config", example.to_str().unwrap()]).unwrap();
    assert_eq!(r.code, 0, "stderr: {}", r.stderr);
    assert_eq!(r.stdout.trim(), "configuration OK");
    assert!(r.stderr.trim().is_empty(), "stderr: {}", r.stderr);
}

#[test]
fn check_config_rejects_invalid_config_and_names_the_key() {
    let zero_cap = String::from(
        "listen_addr = \"127.0.0.1:0\"\n[pools.chat]\nmodels = [\"m1\"]\nupstreams = [\"http://127.0.0.1:8001\"]\nmax_in_flight = 0\n",
    );
    let cases: Vec<(&str, String, &str)> = vec![
        (
            "unknown",
            format!("listen_addr = \"127.0.0.1:0\"\nbogus_field = 1\n\n{POOL}"),
            "bogus_field",
        ),
        ("zero-cap", zero_cap, "max_in_flight"),
        (
            "bad-addr",
            format!("listen_addr = \"nope\"\n\n{POOL}"),
            "listen_addr",
        ),
    ];
    for (tag, content, key) in cases {
        let file = temp_config(tag, &content).unwrap();
        let r = run(&["--check-config", file.path().unwrap()]).unwrap();
        assert_eq!(r.code, 1, "{tag}: stderr: {}", r.stderr);
        assert!(r.stderr.contains(key), "{tag}: stderr: {}", r.stderr);
        assert_eq!(r.stdout, "", "{tag}: nothing on stdout");
    }
}

#[test]
fn check_config_missing_file_fails() {
    let missing = std::env::temp_dir().join(format!(
        "pinchline-cli-test-{}-does-not-exist.toml",
        std::process::id()
    ));
    let r = run(&["--check-config", missing.to_str().unwrap()]).unwrap();
    assert_eq!(r.code, 1, "stderr: {}", r.stderr);
    assert!(
        r.stderr.contains(missing.to_str().unwrap()),
        "stderr: {}",
        r.stderr
    );
    assert_eq!(r.stdout, "");
}

#[test]
fn check_config_prints_warnings() {
    // A pool without models cannot run the generate check, which degrades to http.
    let content = format!(
        "listen_addr = \"127.0.0.1:0\"\ndefault_pool = \"embed\"\n\n{POOL}\n[pools.embed]\nmodels = []\nupstreams = [\"http://127.0.0.1:8002\"]\nmax_in_flight = 2\n"
    );
    let file = temp_config("warn", &content).unwrap();
    let r = run(&["--check-config", file.path().unwrap()]).unwrap();
    assert_eq!(r.code, 0, "stderr: {}", r.stderr);
    assert_eq!(r.stdout.trim(), "configuration OK");
    assert!(r.stderr.contains("embed"), "stderr: {}", r.stderr);
}

#[test]
fn check_config_api_key_env_from_process_env() {
    let content = format!(
        "listen_addr = \"127.0.0.1:0\"\n\n{POOL}\n[health_check]\napi_key_env = \"PINCHLINE_TEST_API_KEY\"\n"
    );
    let file = temp_config("apikey", &content).unwrap();
    let path = file.path().unwrap();
    let secret = "cli-secret-value-123";

    // Set in the child environment: accepted, and the value is not printed.
    let r = run_with(
        &["--check-config", path],
        &[("PINCHLINE_TEST_API_KEY", secret)],
        &[],
    )
    .unwrap();
    assert_eq!(r.code, 0, "stderr: {}", r.stderr);
    assert_eq!(r.stdout.trim(), "configuration OK");
    assert!(!r.stdout.contains(secret) && !r.stderr.contains(secret));

    // Unset: rejected, naming the key.
    let r = run_with(&["--check-config", path], &[], &["PINCHLINE_TEST_API_KEY"]).unwrap();
    assert_eq!(r.code, 1, "stderr: {}", r.stderr);
    assert!(r.stderr.contains("api_key_env"), "stderr: {}", r.stderr);
    assert_eq!(r.stdout, "");

    // Set to an invalid header value: rejected and never echoed.
    let bad = "cli-secret\nvalue-123";
    let r = run_with(
        &["--check-config", path],
        &[("PINCHLINE_TEST_API_KEY", bad)],
        &[],
    )
    .unwrap();
    assert_eq!(r.code, 1, "stderr: {}", r.stderr);
    assert!(r.stderr.contains("api_key_env"), "stderr: {}", r.stderr);
    assert!(!r.stdout.contains("cli-secret") && !r.stderr.contains("cli-secret"));
    assert!(!r.stderr.contains("value-123"));
}

#[test]
fn cli_unknown_argument_is_usage_error() {
    for args in [&["--bogus"][..], &["--bogus", "x"], &["positional"]] {
        assert_usage_error(&run(args).unwrap(), &format!("{args:?}"));
    }
}

#[test]
fn cli_no_arguments_is_usage_error() {
    assert_usage_error(&run(&[]).unwrap(), "no arguments");
}

#[test]
fn cli_missing_value_is_usage_error() {
    for flag in ["--config", "--check-config"] {
        assert_usage_error(&run(&[flag]).unwrap(), flag);
    }
}

#[test]
fn cli_conflicting_modes_is_usage_error() {
    let example = example_path();
    let p = example.to_str().unwrap();
    for args in [
        ["--config", p, "--check-config", p],
        ["--check-config", p, "--config", p],
    ] {
        assert_usage_error(&run(&args).unwrap(), &format!("{args:?}"));
    }
}

#[test]
fn cli_help_and_version() {
    let r = run(&["--help"]).unwrap();
    assert_eq!(r.code, 0, "stderr: {}", r.stderr);
    assert!(r.stdout.contains("--config"), "stdout: {}", r.stdout);
    assert!(r.stdout.contains("--check-config"));
    assert!(r.stdout.contains("--version"));

    let r = run(&["--version"]).unwrap();
    assert_eq!(r.code, 0, "stderr: {}", r.stderr);
    assert!(
        r.stdout.contains(env!("CARGO_PKG_VERSION")),
        "stdout: {}",
        r.stdout
    );
}

#[test]
fn run_with_unusable_config_exits_1() {
    let bad = format!("listen_addr = \"127.0.0.1:0\"\nbogus_field = 1\n\n{POOL}");
    let file = temp_config("run-bad", &bad).unwrap();
    let r = run(&["--config", file.path().unwrap()]).unwrap();
    assert_eq!(r.code, 1, "stderr: {}", r.stderr);
    assert!(r.stderr.contains("bogus_field"), "stderr: {}", r.stderr);

    let missing = std::env::temp_dir().join(format!(
        "pinchline-cli-test-{}-run-missing.toml",
        std::process::id()
    ));
    let r = run(&["--config", missing.to_str().unwrap()]).unwrap();
    assert_eq!(r.code, 1, "stderr: {}", r.stderr);
    assert!(
        r.stderr.contains(missing.to_str().unwrap()),
        "stderr: {}",
        r.stderr
    );
}

/// Run `sh -c '"$BIN" <args> >&-'`: stdout is closed, so every write fails.
#[cfg(unix)]
fn run_closed_stdout(args: &str, extra: &[&OsStr]) -> Result<std::process::Output, String> {
    let script = format!("\"$BIN\" {args} >&-");
    let mut cmd = Command::new("sh");
    cmd.arg("-c")
        .arg(script)
        .env("BIN", env!("CARGO_BIN_EXE_pinchline"));
    cmd.args(extra);
    cmd.output().map_err(|e| e.to_string())
}

#[cfg(unix)]
#[test]
fn cli_does_not_panic_when_stdout_is_closed() {
    let out = run_closed_stdout("--version", &[]).unwrap();
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_ne!(out.status.code(), Some(PANIC_EXIT_CODE), "stderr: {stderr}");
    assert!(!stderr.contains("panicked"), "stderr: {stderr}");

    let example = example_path();
    let out = run_closed_stdout(
        "--check-config \"$1\"",
        &[OsStr::new("pinchline"), example.as_os_str()],
    )
    .unwrap();
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_ne!(out.status.code(), Some(PANIC_EXIT_CODE), "stderr: {stderr}");
    assert!(!stderr.contains("panicked"), "stderr: {stderr}");
}

/// Stdout is a pipe whose read end is already closed: every write fails with
/// EPIPE (Rust ignores SIGPIPE), unlike a closed descriptor which std tolerates.
#[cfg(unix)]
#[test]
fn cli_does_not_panic_when_stdout_is_a_broken_pipe() {
    let example = example_path();
    let argsets: [Vec<&OsStr>; 2] = [
        vec![OsStr::new("--version")],
        vec![OsStr::new("--check-config"), example.as_os_str()],
    ];
    for args in argsets {
        let (reader, writer) = std::io::pipe().unwrap();
        drop(reader);
        let out = Command::new(env!("CARGO_BIN_EXE_pinchline"))
            .args(&args)
            .stdout(writer)
            .output()
            .unwrap();
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert_ne!(
            out.status.code(),
            Some(PANIC_EXIT_CODE),
            "{args:?} stderr: {stderr}"
        );
        assert!(!stderr.contains("panicked"), "{args:?} stderr: {stderr}");
    }
}

/// Directory removed on drop.
#[cfg(unix)]
struct TempDir(PathBuf);

#[cfg(unix)]
impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[cfg(unix)]
#[cfg_attr(
    not(target_os = "linux"),
    ignore = "the filesystem may refuse a non-UTF-8 file name (APFS does), so the test could not run"
)]
#[test]
fn cli_non_utf8_config_path_is_not_corrupted() {
    use std::os::unix::ffi::OsStrExt;

    static COUNTER: AtomicU32 = AtomicU32::new(0);
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    let dir =
        std::env::temp_dir().join(format!("pinchline-cli-nonutf8-{}-{n}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let _guard = TempDir(dir.clone());

    let mut name = b"cfg-".to_vec();
    name.push(0xFF); // never valid in UTF-8
    name.extend_from_slice(b".toml");
    let path = dir.join(OsStr::from_bytes(&name));

    // Linux filesystems take any byte but `/` and NUL: a refusal here is a failure, not a skip.
    std::fs::copy(example_path(), &path).expect("the filesystem must accept a non-UTF-8 file name");

    let out = Command::new(env!("CARGO_BIN_EXE_pinchline"))
        .arg("--check-config")
        .arg(path.as_os_str())
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(0), "stderr: {stderr}");
    assert_eq!(stdout.trim(), "configuration OK");
}

#[test]
fn check_config_toml_error_does_not_print_value() {
    let content = "listen_addr = \"127.0.0.1:0\"\n[pools.chat]\nmodels = [\"m1\"]\nupstreams = \"http://user:SECRETPW@h:80\"\nmax_in_flight = 4\n";
    let file = temp_config("toml-secret", content).unwrap();
    let r = run(&["--check-config", file.path().unwrap()]).unwrap();
    assert_eq!(r.code, 1, "stderr: {}", r.stderr);
    assert_eq!(r.stdout, "", "nothing on stdout");
    assert!(
        !r.stderr.contains("SECRETPW"),
        "leaked secret: {}",
        r.stderr
    );
}

#[test]
fn cli_flag_value_starting_with_dashes_is_usage_error() {
    for args in [
        &["--config", "--help"][..],
        &["--check-config", "--version"][..],
        &["--config", "--check-config", "x"][..],
    ] {
        assert_usage_error(&run(args).unwrap(), &format!("{args:?}"));
    }
}

/// JSON log lines the binary wrote, from both streams.
fn json_log_lines(r: &Run) -> Vec<serde_json::Value> {
    r.stdout
        .lines()
        .chain(r.stderr.lines())
        .filter_map(|l| serde_json::from_str(l).ok())
        .collect()
}

/// Position of the first log line that is the event `name`.
fn event_index(logs: &[serde_json::Value], name: &str) -> Result<usize, String> {
    logs.iter()
        .position(|l| l.pointer("/fields/event.name").and_then(|v| v.as_str()) == Some(name))
        .ok_or_else(|| format!("no {name} event in {logs:?}"))
}

fn event_named<'a>(
    lines: &'a [serde_json::Value],
    name: &str,
) -> Result<&'a serde_json::Value, String> {
    let index = event_index(lines, name)?;
    lines
        .get(index)
        .ok_or_else(|| format!("no line {index} in {lines:?}"))
}

/// How long to wait for an event of a child process. It only tells "never" from "late".
const EVENT_TIMEOUT: Duration = Duration::from_secs(15);

#[derive(Clone, Copy, PartialEq, Eq)]
enum Stream {
    Out,
    Err,
}

/// A running `pinchline`, read line by line from both of its streams (the JSON logs go to
/// stdout today, but which stream is not part of the contract). Killed on drop: with
/// `--config` it serves and does not exit by itself.
struct Spawned {
    child: Child,
    lines: mpsc::Receiver<(Stream, String)>,
    logs: Vec<serde_json::Value>,
    stderr: String,
}

impl Spawned {
    fn spawn(args: &[&str]) -> Result<Self, String> {
        let mut command = Command::new(env!("CARGO_BIN_EXE_pinchline"));
        command.args(args);
        Self::spawn_command(command)
    }

    fn spawn_command(mut command: Command) -> Result<Self, String> {
        let mut child = command
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|e| e.to_string())?;
        let (tx, lines) = mpsc::sync_channel(1024);
        let out = child.stdout.take().ok_or("no stdout pipe")?;
        let err = child.stderr.take().ok_or("no stderr pipe")?;
        let readers: [(Stream, Box<dyn Read + Send>); 2] =
            [(Stream::Out, Box::new(out)), (Stream::Err, Box::new(err))];
        for (stream, reader) in readers {
            let tx = tx.clone();
            // Ends at end of file, when the child is gone; nothing joins it.
            std::thread::spawn(move || {
                for line in BufReader::new(reader).lines().map_while(Result::ok) {
                    if tx.send((stream, line)).is_err() {
                        break;
                    }
                }
            });
        }
        Ok(Self {
            child,
            lines,
            logs: Vec::new(),
            stderr: String::new(),
        })
    }

    /// Takes one more line from the child; `false` once both streams have ended.
    fn pump(&mut self, deadline: Instant) -> Result<bool, String> {
        let left = deadline.saturating_duration_since(Instant::now());
        match self.lines.recv_timeout(left) {
            Ok((stream, line)) => {
                if stream == Stream::Err {
                    self.stderr.push_str(&line);
                    self.stderr.push('\n');
                }
                if let Ok(json) = serde_json::from_str(&line) {
                    self.logs.push(json);
                }
                Ok(true)
            }
            Err(mpsc::RecvTimeoutError::Timeout) => Err(format!(
                "timed out; logs so far: {:?}, stderr: {}",
                self.logs, self.stderr
            )),
            Err(mpsc::RecvTimeoutError::Disconnected) => Ok(false),
        }
    }

    /// Waits for the log event `name`, looking at what was already read first.
    fn wait_event(&mut self, name: &str) -> Result<serde_json::Value, String> {
        let deadline = Instant::now() + EVENT_TIMEOUT;
        loop {
            if let Ok(event) = event_named(&self.logs, name) {
                return Ok(event.clone());
            }
            if !self.pump(deadline)? {
                return Err(format!(
                    "the process ended without {name}; logs: {:?}, stderr: {}",
                    self.logs, self.stderr
                ));
            }
        }
    }

    /// Waits for the process to end on its own and returns its exit code.
    fn finish(&mut self) -> Result<i32, String> {
        let deadline = Instant::now() + EVENT_TIMEOUT;
        while self.pump(deadline)? {}
        self.child
            .wait()
            .map_err(|e| e.to_string())?
            .code()
            .ok_or_else(|| "terminated by signal".to_owned())
    }
}

impl Drop for Spawned {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// A configuration that binds the data listener to `listen` and has one pool.
fn serving_config(listen: &str, pools: &str) -> String {
    format!("listen_addr = \"{listen}\"\n\n{pools}")
}

#[test]
fn run_logs_a_named_structured_event() {
    let file = temp_config("run-serves", &serving_config("127.0.0.1:0", POOL)).unwrap();
    let mut proxy = Spawned::spawn(&["--config", file.path().unwrap()]).unwrap();

    let event = proxy.wait_event("config.load.completed").unwrap();
    let fields = &event["fields"];
    assert!(
        fields["server.address"]
            .as_str()
            .is_some_and(|a| !a.is_empty()),
        "server.address: {event}"
    );
    assert!(
        fields["pool.count"].as_u64().is_some_and(|n| n >= 1),
        "pool.count: {event}"
    );
    assert!(
        fields["message"].as_str().is_some_and(|m| !m.is_empty()),
        "message: {event}"
    );

    // The address in the event is the one actually bound (port 0 was configured), and it
    // accepts connections.
    let started = proxy.wait_event("server.listen.started").unwrap();
    let bound: SocketAddr = started["fields"]["server.address"]
        .as_str()
        .unwrap_or_default()
        .parse()
        .unwrap_or_else(|e| panic!("server.address is not an address ({e}): {started}"));
    assert_ne!(bound.port(), 0, "{started}");
    TcpStream::connect_timeout(&bound, EVENT_TIMEOUT).expect("the announced address accepts");
}

#[test]
fn binary_uses_mimalloc_allocator() {
    // mimalloc prints its banner on stderr when asked, before `main` runs.
    let r = run_with(&["--version"], &[("MIMALLOC_VERBOSE", "1")], &[]).unwrap();
    assert_eq!(r.code, 0, "stderr: {}", r.stderr);
    assert!(r.stderr.contains("mimalloc"), "stderr: {}", r.stderr);
}

#[test]
fn bind_failure_exits_1_naming_the_address() {
    let occupied = TcpListener::bind("127.0.0.1:0").unwrap();
    let taken = occupied.local_addr().unwrap().to_string();
    let file = temp_config("bind-fail", &serving_config(&taken, POOL)).unwrap();
    let mut proxy = Spawned::spawn(&["--config", file.path().unwrap()]).unwrap();

    assert_eq!(proxy.finish().unwrap(), 1, "stderr: {}", proxy.stderr);
    assert!(
        proxy.stderr.contains(&taken),
        "the address is named: {}",
        proxy.stderr
    );
    let event = event_named(&proxy.logs, "process.run.failed").unwrap();
    assert_eq!(event["level"], "ERROR", "{event}");
}

/// A configuration of `pools` that gives a start-up nothing to warn about. The small connection cap
/// keeps the open-file target within the limit of any machine.
fn quiet_config(pools: &str) -> String {
    let limits = "\n[limits]\nmax_connections = 8\n";
    serving_config("127.0.0.1:0", &format!("{pools}{limits}"))
}

/// Waits for the listener announcement and requires that no `WARN` or `ERROR` event came before
/// it, which covers any warning about routing whatever its name.
///
/// Every event goes through one log stream and one reader thread, which forwards its lines in
/// order, so once `server.listen.started` is read every earlier event has been read too. The
/// two streams are read by separate threads and have no order between them; this relies only
/// on the logger using one of them.
fn assert_no_routing_warning(proxy: &mut Spawned) {
    proxy.wait_event("server.listen.started").unwrap();

    let started = event_index(&proxy.logs, "server.listen.started").unwrap();
    for event in &proxy.logs[..started] {
        // A line without a level fails here: it could be a warning in another shape.
        let level = event["level"]
            .as_str()
            .unwrap_or_else(|| panic!("a log line without a level: {event}"));
        assert!(
            !matches!(level, "WARN" | "ERROR"),
            "no warning or error expected before listening: {event}"
        );
    }
}

#[test]
fn run_does_not_warn_for_several_pools_with_one_upstream_each() {
    // Every pool is served, so the number of pools is no reason to warn.
    let pools = format!(
        "{POOL}\n[pools.embed]\nmodels = [\"m2\"]\nupstreams = [\"http://127.0.0.1:8002\"]\nmax_in_flight = 2\n"
    );
    let file = temp_config("two-pools", &quiet_config(&pools)).unwrap();
    let mut proxy = Spawned::spawn(&["--config", file.path().unwrap()]).unwrap();

    assert_no_routing_warning(&mut proxy);
}

#[test]
fn run_does_not_warn_when_a_pool_has_several_upstreams() {
    // Every upstream of a pool is served, so their number is no reason to warn. The pool is not
    // the default one, so the check covers every pool, not only the default.
    let pools = format!(
        "{POOL}\n[pools.embed]\nmodels = [\"m2\"]\n\
         upstreams = [\"http://127.0.0.1:8002\", \"http://127.0.0.1:8003\"]\n\
         max_in_flight = 4\n"
    );
    let file = temp_config("two-upstreams", &quiet_config(&pools)).unwrap();
    let mut proxy = Spawned::spawn(&["--config", file.path().unwrap()]).unwrap();

    assert_no_routing_warning(&mut proxy);
}

#[test]
fn run_does_not_warn_with_a_single_pool_and_a_single_upstream() {
    let file = temp_config("one-of-each", &quiet_config(POOL)).unwrap();
    let mut proxy = Spawned::spawn(&["--config", file.path().unwrap()]).unwrap();

    assert_no_routing_warning(&mut proxy);
}

#[test]
fn run_failure_is_logged_as_a_structured_event_and_printed() {
    let file = temp_config("run-failed", "listen_addr = \n").unwrap();
    let r = run(&["--config", file.path().unwrap()]).unwrap();
    assert_eq!(r.code, 1);
    assert!(r.stderr.starts_with("error: "), "stderr: {}", r.stderr);

    let lines = json_log_lines(&r);
    let event = event_named(&lines, "process.run.failed").unwrap();
    assert_eq!(event["level"], "ERROR", "{event}");
}

// A shortfall of the open-file limit is warned about and never fatal. `ulimit -n` without `-S`/`-H`
// lowers both limits, so the process cannot raise it again: the shell sets 64 and `exec`s the
// binary, which must ask for `2 x max_connections + 256`, get 64 and say so before it announces the
// listener.
#[cfg(unix)]
#[test]
fn run_warns_when_the_open_file_limit_is_short() -> Result<(), String> {
    const LIMIT: u64 = 64;
    const MAX_CONNECTIONS: u64 = 100;
    let config = format!(
        "listen_addr = \"127.0.0.1:0\"\n\n{POOL}\n[limits]\nmax_connections = {MAX_CONNECTIONS}\n"
    );
    let file = temp_config("nofile-short", &config)?;
    let mut command = Command::new("sh");
    command
        .arg("-c")
        .arg(format!("ulimit -n {LIMIT}; exec \"$BIN\" --config \"$1\""))
        .arg("pinchline")
        .arg(file.path()?)
        .env("BIN", env!("CARGO_BIN_EXE_pinchline"));
    let mut proxy = Spawned::spawn_command(command)?;

    let low = proxy.wait_event("process.nofile.low")?;
    proxy.wait_event("server.listen.started")?;

    assert_eq!(low["level"], "WARN", "{low}");
    assert_eq!(
        low["fields"]["process.nofile.granted"].as_u64(),
        Some(LIMIT),
        "{low}"
    );
    assert_eq!(
        low["fields"]["process.nofile.target"].as_u64(),
        Some(2 * MAX_CONNECTIONS + 256),
        "the target is twice the connection cap plus 256: {low}"
    );
    assert!(
        event_index(&proxy.logs, "process.nofile.low")?
            < event_index(&proxy.logs, "server.listen.started")?,
        "the warning comes before the listener is announced: {:?}",
        proxy.logs
    );
    Ok(())
}

// The path does not exist, so a writer that did start would end the run with another message
// instead of serving for ever.
#[test]
fn a_log_writer_that_cannot_start_ends_the_run_with_1() {
    // The standard library takes the stack size of a new thread from this variable, and no address
    // space holds 1 EiB.
    let r = run_with(
        &["--config", "/nonexistent/pinchline.toml"],
        &[("RUST_MIN_STACK", "1152921504606846976")],
        &[],
    )
    .unwrap();
    assert_eq!(r.code, 1, "stderr: {}", r.stderr);
    assert!(
        r.stderr.starts_with("error: cannot start the log writer: "),
        "stderr: {}",
        r.stderr
    );
    assert_eq!(r.stdout, "", "no log line without a writer");
}
