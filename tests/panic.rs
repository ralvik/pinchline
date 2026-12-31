//! A panic in a connection task starts the drain, which lets the other requests finish, and the
//! log of a panic never carries a message built at run time.
//!
//! The panic hook is process-wide, so only one test of this binary installs it in the test
//! process. The other one installs it in a child process, this same binary run again, and reports
//! its failures as errors: a panic of its own would be seen by the hook of the first.

mod common;

use std::io::{self, Read};
use std::pin::Pin;
use std::process::{Command, Stdio};
use std::sync::{Arc, mpsc};
use std::task::{Context, Poll};
use std::thread;
use std::time::Instant;

use common::{IO_TIMEOUT, Mock, RawClient, Step, TestResult, admin_get, chat_request, read_then};
use pinchline::config::Config;
use pinchline::install_panic_hook;
use pinchline::log::Log;
use pinchline::metrics::Metrics;
use pinchline::server::{Server, serve_connection};
use serde_json::Value;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::sync::Notify;
use tokio::time::timeout;

/// A transport that panics the first time hyper reads from it, as a bug in a connection task
/// would.
struct PanickingIo;

impl AsyncRead for PanickingIo {
    fn poll_read(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        _buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        panic!("test transport: simulated bug in a connection task");
    }
}

impl AsyncWrite for PanickingIo {
    fn poll_write(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        _buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        panic!("test transport: simulated bug in a connection task");
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

/// The log writer of a run, on stdout.
fn log_writer() -> io::Result<Log> {
    Log::to_stdout(Metrics::new().log_lines_dropped().clone())
}

#[tokio::test]
async fn panic_in_connection_task_drains_and_reports_failure() -> TestResult {
    let watch = Arc::new(install_panic_hook(log_writer()?));

    // The first request is answered only when the test lets the engine go, so it is in flight
    // when the panic happens and must still finish afterwards.
    let gate = Arc::new(Notify::new());
    let for_mock = Arc::clone(&gate);
    let mock = Mock::start(move |_| {
        let mut steps = read_then(vec![Step::WaitFor(Arc::clone(&for_mock))]);
        steps.extend(Step::response(
            200,
            &[("content-type", "application/json")],
            b"{\"done\":true}",
        ));
        steps
    });
    let toml = format!(
        "listen_addr = \"127.0.0.1:0\"\nadmin_addr = \"127.0.0.1:0\"\ndefault_pool = \"main\"\n\n\
         [pools.main]\nmodels = [\"m\"]\nupstreams = [\"http://{}\"]\nmax_in_flight = 4\n\n\
         [timeouts]\ndrain = \"60s\"\n\n[health_check]\nmode = \"off\"\n",
        mock.addr()
    );
    let server = Server::bind(Config::parse(&toml, &|_name: &str| None)?).await?;
    let addr = server.local_addr();
    let admin = server.admin_addr().ok_or("admin listener not bound")?;
    // Registered with the server's graceful shutdown now, started only once the request is
    // in flight.
    let doomed = serve_connection(PanickingIo, &server);
    let for_shutdown = Arc::clone(&watch);
    let serving = tokio::spawn(server.serve(async move { for_shutdown.requested().await }));

    let mut busy = RawClient::connect(addr).await?;
    busy.send(&chat_request(false)).await?;
    mock.wait_accepted(1, IO_TIMEOUT).await?;
    assert!(
        !watch.panicked(),
        "nothing has panicked before the connection is started"
    );
    assert_eq!(
        admin_get(&mut RawClient::connect(admin).await?, "/readyz").await?,
        200,
        "serving"
    );

    let panicked = tokio::spawn(doomed);
    let joined = timeout(IO_TIMEOUT, panicked)
        .await
        .map_err(|_late| "the connection task did not end")?;
    assert!(
        joined.is_err_and(|error| error.is_panic()),
        "the connection task ends by panicking"
    );

    timeout(IO_TIMEOUT, watch.requested())
        .await
        .map_err(|_late| "the hook did not request shutdown")?;
    assert!(watch.panicked(), "the watch reports the panic");

    // The drain is under way: not ready, still alive, and held open by the request in flight.
    timeout(IO_TIMEOUT, async {
        while admin_get(&mut RawClient::connect(admin).await?, "/readyz").await? != 503 {
            tokio::task::yield_now().await;
        }
        TestResult::Ok(())
    })
    .await
    .map_err(|_late| "the panic did not start the drain")??;
    assert_eq!(
        admin_get(&mut RawClient::connect(admin).await?, "/healthz").await?,
        200,
        "still alive"
    );
    assert!(
        !serving.is_finished(),
        "the request in flight holds the drain"
    );

    // The request that was in flight finishes untouched during the drain.
    gate.notify_one();
    let head = timeout(IO_TIMEOUT, busy.read_head())
        .await
        .map_err(|_late| "no response during the drain")??;
    let body = busy.read_body_content_length(&head).await?;
    assert_eq!(head.status, 200);
    assert_eq!(body, b"{\"done\":true}");

    timeout(IO_TIMEOUT, serving)
        .await
        .map_err(|_late| "serve did not return after the last request")??;
    assert!(watch.panicked(), "the failure is still reported at the end");
    Ok(())
}

/// The name of the test that is the body of the child process.
const CHILD_TEST: &str = "panic_hook_child_process";

/// Set only for the child process: the secret its first panic message is built from.
const CHILD_SECRET: &str = "PINCHLINE_TEST_PANIC_SECRET";

/// The message of the second panic of the child, as written in its `panic!`.
const LITERAL_MESSAGE: &str = "test: a literal panic message";

/// The exit code of a child that is still alive after its second panic.
const CHILD_SURVIVED: i32 = 3;

/// Lets the panic hook see one panic of a thread started for it.
fn panic_on_a_thread_of_its_own(panics: impl FnOnce() + Send + 'static) {
    // The join reports the panic itself, which is the point of the thread.
    let _ = thread::spawn(panics).join();
}

/// Does nothing unless [`panic_log_carries_only_a_literal_message`] started this process.
#[test]
fn panic_hook_child_process() -> TestResult {
    let Ok(secret) = std::env::var(CHILD_SECRET) else {
        return Ok(());
    };
    // The test harness may have left its own line open: the first JSON line starts on a new one.
    println!();
    let log = log_writer()?;
    tracing_subscriber::fmt()
        .json()
        .with_writer(log.clone())
        .log_internal_errors(false)
        .try_init()
        .map_err(|error| error.to_string())?;
    let _watch = install_panic_hook(log);
    panic_on_a_thread_of_its_own(move || panic!("cannot slice the prompt `{secret}`"));
    panic_on_a_thread_of_its_own(|| panic!("test: a literal panic message"));
    std::process::exit(CHILD_SURVIVED);
}

/// Reads `pipe` to its end on a thread, so that the child never blocks on a full pipe.
fn read_on_a_thread(mut pipe: impl Read + Send + 'static) -> mpsc::Receiver<io::Result<Vec<u8>>> {
    let (done, output) = mpsc::sync_channel(1);
    thread::spawn(move || {
        let mut bytes = Vec::new();
        let read = pipe.read_to_end(&mut bytes).map(|_| bytes);
        // Nobody listens any more once the test has given up on the child.
        let _ = done.send(read);
    });
    output
}

#[test]
fn panic_log_carries_only_a_literal_message() -> TestResult {
    let secret = format!("sk-sentinel-{}", std::process::id());
    let mut child = Command::new(std::env::current_exe()?)
        .args(["--exact", CHILD_TEST, "--nocapture"])
        .env(CHILD_SECRET, &secret)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    let pipes = [
        read_on_a_thread(child.stdout.take().ok_or("no stdout pipe")?),
        read_on_a_thread(child.stderr.take().ok_or("no stderr pipe")?),
    ];
    // Both pipes reach their end when the child exits.
    let deadline = Instant::now() + IO_TIMEOUT;
    let mut texts = Vec::new();
    for pipe in pipes {
        let Ok(read) = pipe.recv_timeout(deadline.saturating_duration_since(Instant::now())) else {
            child.kill()?;
            child.wait()?;
            return Err("the child process did not end".into());
        };
        texts.push(String::from_utf8_lossy(&read?).into_owned());
    }
    let status = child.wait()?;
    let [stdout, stderr] = <[String; 2]>::try_from(texts).map_err(|_texts| "two pipes")?;

    // Every expectation is checked before reporting, and none with `assert!`: see the module doc.
    let mut wrong = Vec::new();
    if status.code() != Some(1) {
        wrong.push(format!(
            "the child ended with {status}, not with exit code 1"
        ));
    }
    for (stream, text) in [("stdout", &stdout), ("stderr", &stderr)] {
        if text.contains(&secret) {
            wrong.push(format!(
                "the run-time message of the first panic is on {stream}"
            ));
        }
    }
    let events: Vec<Value> = stdout
        .lines()
        .filter_map(|line| serde_json::from_str(line).ok())
        .collect();
    for (name, message) in [
        ("process.panic.detected", None),
        ("process.panic.repeated", Some(Value::from(LITERAL_MESSAGE))),
    ] {
        let named: Vec<&Value> = events
            .iter()
            .filter(|event| event["fields"]["event.name"] == name)
            .collect();
        let [event] = named[..] else {
            wrong.push(format!("{} lines of {name}, not one", named.len()));
            continue;
        };
        let fields = &event["fields"];
        if !fields["code.file.path"]
            .as_str()
            .is_some_and(|path| path.ends_with(file!()))
        {
            wrong.push(format!("{name}: code.file.path does not name this file"));
        }
        if !fields["code.line.number"].is_u64() {
            wrong.push(format!("{name}: code.line.number is not a number"));
        }
        let logged = fields.get("panic.message");
        if logged != message.as_ref() {
            // The value is not shown: a wrong one could be the secret.
            wrong.push(format!(
                "{name}: panic.message is {}, expected {message:?}",
                if logged.is_some() {
                    "something else"
                } else {
                    "absent"
                }
            ));
        }
    }
    if wrong.is_empty() {
        Ok(())
    } else {
        let stderr = stderr.replace(&secret, "<secret>");
        Err(format!("{}\nchild stderr:\n{stderr}", wrong.join("\n")).into())
    }
}
