//! The log of a running proxy whose stdout is a pipe that nobody reads for a while.
//!
//! Either it is never read again and fills up, and the log queue behind it, or it is read again
//! just before the exit, and every line must come out.
//!
//! Every read and write of a client has a timeout, so a proxy that blocks fails the test.

use std::collections::BTreeSet;
use std::io::{BufRead, BufReader, PipeReader, Read};
use std::net::SocketAddr;
use std::process::{Command, Stdio};
use std::sync::mpsc;
use std::time::{Duration, Instant};

use super::support::{Connection, Running, SilentUpstream, answering_upstream, chat};
use super::{EVENT_TIMEOUT, TempFile, temp_config};

/// Keep-alive connections that send at once.
///
/// One alone is slow in a debug build, and a new one for each request would run out of ephemeral
/// ports.
const CONNECTIONS: usize = 16;
/// Requests each connection sends in a round, one after the other.
const ROUND: usize = 250;
/// Outer bound of filling the pipe and the log queue; it takes seconds.
const FILL_LIMIT: Duration = Duration::from_secs(30);

/// Refused on its path by the proxy itself, so it costs no upstream and leaves one log line.
const NOWHERE: &str = "GET /nowhere HTTP/1.1\r\nhost: t\r\n\r\n";

/// A configuration with both listeners and the drain window `drain`.
fn config(drain: &str, pools: &str) -> Result<TempFile, String> {
    temp_config(
        "blocked-stdout",
        &format!(
            "listen_addr = \"127.0.0.1:0\"\nadmin_addr = \"127.0.0.1:0\"\n\n{pools}\
             [timeouts]\ndrain = \"{drain}\"\n\n[limits]\nmax_connections = 64\n\n\
             [health_check]\nmode = \"off\"\n"
        ),
    )
}

/// The table of a pool `name` that serves the model of the same name on `upstream`.
fn pool(name: &str, upstream: SocketAddr) -> String {
    format!(
        "[pools.{name}]\nmodels = [\"{name}\"]\nupstreams = [\"http://{upstream}\"]\n\
         max_in_flight = 4\n\n"
    )
}

/// `GET path` on a connection of its own.
fn get(addr: SocketAddr, path: &str) -> Result<(u16, String), String> {
    Connection::open(addr)?.exchange(&format!("GET {path} HTTP/1.1\r\nhost: t\r\n\r\n"))
}

/// The count of dropped log lines that `/metrics` shows.
fn dropped(admin: SocketAddr) -> Result<u64, String> {
    Connection::open(admin)?.sample("pinchline_log_lines_dropped_total")
}

/// The connections that flood the proxy with requests, kept from one round to the next.
fn flooders(data: SocketAddr) -> Result<Vec<Connection>, String> {
    (0..CONNECTIONS).map(|_| Connection::open(data)).collect()
}

/// Sends `ROUND` refused requests on each connection, all connections at once.
fn round(connections: &mut [Connection]) -> Result<(), String> {
    std::thread::scope(|scope| {
        let senders: Vec<_> = connections
            .iter_mut()
            .map(|connection| {
                scope.spawn(move || {
                    for _ in 0..ROUND {
                        let (status, _) = connection.exchange(NOWHERE)?;
                        if status != 404 {
                            return Err(format!("a refused path answered {status}"));
                        }
                    }
                    Ok(())
                })
            })
            .collect();
        senders.into_iter().try_for_each(|sender| {
            sender
                .join()
                .map_err(|_panic| "a sender panicked".to_owned())?
        })
    })
}

/// Floods the proxy until it has dropped a log line: stdout and the log queue are then full.
fn fill_the_log_queue(data: SocketAddr, admin: SocketAddr) -> Result<(), String> {
    let mut connections = flooders(data)?;
    let start = Instant::now();
    while dropped(admin)? == 0 {
        if start.elapsed() > FILL_LIMIT {
            return Err(format!("no log line was dropped in {FILL_LIMIT:?}"));
        }
        round(&mut connections)?;
    }
    Ok(())
}

/// Starts the binary on `file` with a pipe as its stdout, and returns the read end.
fn spawn(file: &TempFile) -> Result<(Running, PipeReader), String> {
    let (reader, writer) = std::io::pipe().map_err(|e| e.to_string())?;
    let mut command = Command::new(env!("CARGO_BIN_EXE_pinchline"));
    command
        .args(["--config", file.path()?])
        .env_remove("RUST_LOG")
        .stdin(Stdio::null())
        .stdout(writer)
        .stderr(Stdio::null());
    let child = command.spawn().map_err(|e| e.to_string())?;
    // The command holds a write end too, and the pipe could never reach its end.
    drop(command);
    Ok((Running(child), reader))
}

/// The data and admin addresses, if `line` announces the listeners.
fn announced(line: &str) -> Option<(SocketAddr, SocketAddr)> {
    let log: serde_json::Value = serde_json::from_str(line).ok()?;
    let fields = &log["fields"];
    if fields["event.name"] != "server.listen.started" {
        return None;
    }
    let data = fields["server.address"].as_str()?.parse().ok()?;
    let admin = fields["admin.address"].as_str()?.parse().ok()?;
    Some((data, admin))
}

/// A proxy whose stdout nobody has read past the announcement of its listeners.
struct Unread {
    proxy: Running,
    data: SocketAddr,
    admin: SocketAddr,
    /// Kept open even if never read: with the read end closed, writes would fail, not block.
    stdout: BufReader<PipeReader>,
}

fn start_unread(file: &TempFile) -> Result<Unread, String> {
    let (proxy, reader) = spawn(file)?;
    let (tell, told) = mpsc::sync_channel(1);
    // A thread, so that a proxy that never announces fails the test instead of hanging it.
    std::thread::spawn(move || {
        let mut reader = BufReader::new(reader);
        let mut line = String::new();
        while reader.read_line(&mut line).is_ok_and(|read| read > 0) {
            if let Some(addresses) = announced(&line) {
                let _ = tell.send((addresses, reader));
                return;
            }
            line.clear();
        }
    });
    let ((data, admin), stdout) = told
        .recv_timeout(EVENT_TIMEOUT)
        .map_err(|_late| "the proxy never announced its listeners".to_owned())?;
    Ok(Unread {
        proxy,
        data,
        admin,
        stdout,
    })
}

/// Sends a request that `upstream` never answers and waits until it has got there.
fn in_flight(data: SocketAddr, upstream: &SilentUpstream) -> Result<Connection, String> {
    let mut client = Connection::open(data)?;
    client.send(&chat("silent"))?;
    upstream
        .accepted
        .recv_timeout(EVENT_TIMEOUT)
        .map_err(|_late| "the request never reached the upstream".to_owned())?;
    Ok(client)
}

// With nobody reading stdout the proxy goes on serving, on both listeners, and counts what it
// drops; a `SIGTERM` with a request still open drains and exits with success within the drain
// window, the flush grace and the bounded wait of the log, not hanging on the blocked pipe.
#[test]
fn blocked_stdout_keeps_serving_counts_drops_and_sigterm_exits_in_bound() -> Result<(), String> {
    const DRAIN: Duration = Duration::from_millis(500);
    let silent = SilentUpstream::start()?;
    let pools = pool("ok", answering_upstream()?) + &pool("silent", silent.addr);
    let file = config("500ms", &pools)?;
    let mut unread = start_unread(&file)?;

    fill_the_log_queue(unread.data, unread.admin)?;

    let proxied = Connection::open(unread.data)?.exchange(&chat("ok"))?;
    assert_eq!(proxied, (200, "ok".to_owned()), "a proxied request");
    assert_eq!(get(unread.admin, "/healthz")?.0, 200);
    assert_eq!(get(unread.admin, "/readyz")?.0, 200);
    assert!(dropped(unread.admin)? > 0);

    let mut open = in_flight(unread.data, &silent)?;
    let sent = Instant::now();
    unread.proxy.signal("TERM")?;
    let (status, _) = open.response()?;
    let exit = unread.proxy.exit()?;
    let took = sent.elapsed();

    assert_eq!(status, 503, "the open request is told of the shutdown");
    assert_eq!(exit.code(), Some(0), "{exit}");
    assert!(
        took <= DRAIN + Duration::from_secs(2),
        "the exit took {took:?}"
    );
    Ok(())
}

// A second signal ends the process with failure within a second, although the drain has 30 s to
// go and the last log lines cannot be written.
#[test]
fn blocked_stdout_second_signal_exits_within_1s() -> Result<(), String> {
    let silent = SilentUpstream::start()?;
    let file = config("30s", &pool("silent", silent.addr))?;
    let mut unread = start_unread(&file)?;

    fill_the_log_queue(unread.data, unread.admin)?;
    let open = in_flight(unread.data, &silent)?;

    unread.proxy.signal("TERM")?;
    // The second signal only once the first is being acted on: two pending ones merge into one.
    let start = Instant::now();
    while get(unread.admin, "/readyz")?.0 != 503 {
        if start.elapsed() > EVENT_TIMEOUT {
            return Err("`/readyz` never turned 503".to_owned());
        }
    }
    assert!(
        !unread.proxy.has_exited()?,
        "the open request holds the drain"
    );

    let sent = Instant::now();
    unread.proxy.signal("TERM")?;
    let exit = unread.proxy.exit()?;
    let took = sent.elapsed();

    assert_eq!(exit.code(), Some(1), "{exit}");
    assert!(took <= Duration::from_secs(1), "the exit took {took:?}");
    drop(open);
    Ok(())
}

// A `SIGTERM` loses nothing of what is still queued when the process is about to exit. Nobody reads
// stdout while the requests run, so nearly every line is, and the test reads on once the drain has
// cut the last request. Every request has then left its line, whole, with an id of its own, the one
// cut by the drain included, and the last line of the drain is there.
#[test]
fn readable_stdout_loses_no_line_on_sigterm_exit() -> Result<(), String> {
    // Over 3 MB of lines: many times what a pipe holds, so an exit that does not wait for the
    // writer loses most of them, and less than half of what the log queue holds, so none is
    // dropped.
    const ROUNDS: usize = 2;
    let silent = SilentUpstream::start()?;
    let file = config("500ms", &pool("silent", silent.addr))?;
    let Unread {
        mut proxy,
        data,
        admin,
        mut stdout,
    } = start_unread(&file)?;

    let mut connections = flooders(data)?;
    for _ in 0..ROUNDS {
        round(&mut connections)?;
    }
    let mut open = in_flight(data, &silent)?;
    assert_eq!(dropped(admin)?, 0, "nothing was dropped");
    proxy.signal("TERM")?;
    assert_eq!(open.response()?.0, 503);

    let (done, rest) = mpsc::sync_channel(1);
    // A thread, so that a proxy that never exits fails the test instead of hanging it.
    std::thread::spawn(move || {
        let mut text = String::new();
        // The pipe ends with the process.
        let read = stdout.read_to_string(&mut text);
        let _ = done.send(read.map(|_| text));
    });
    let text = rest
        .recv_timeout(EVENT_TIMEOUT)
        .map_err(|_late| "stdout never ended".to_owned())?
        .map_err(|e| format!("cannot read stdout: {e}"))?;
    let exit = proxy.exit()?;
    assert_eq!(exit.code(), Some(0), "{exit}");

    let logs = text
        .lines()
        .map(|line| {
            serde_json::from_str::<serde_json::Value>(line)
                .map_err(|e| format!("not a whole line: {line:?}: {e}"))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let named = |name: &str| {
        logs.iter()
            .filter(|log| log["fields"]["event.name"] == name)
            .collect::<Vec<_>>()
    };
    let access = named("http.request.completed");
    let requests = CONNECTIONS * ROUND * ROUNDS + 1;
    assert_eq!(access.len(), requests, "one line for every request");
    let ids: BTreeSet<u64> = access
        .iter()
        .filter_map(|log| log["fields"]["request.id"].as_u64())
        .collect();
    assert_eq!(ids.len(), requests, "each with an id of its own");
    let cut = access
        .iter()
        .filter(|log| log["fields"]["request.outcome"] == "shutdown")
        .count();
    assert_eq!(cut, 1, "the request cut by the drain");
    assert_eq!(named("server.drain.completed").len(), 1);
    Ok(())
}
