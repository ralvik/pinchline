//! A running proxy under signals: `SIGHUP` reloads its file, `SIGTERM` and `SIGINT` drain it.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener};
use std::process::{Command, Stdio};
use std::sync::mpsc;
use std::time::{Duration, Instant};

use super::support::{Running, SilentUpstream, connect, send_signal_to};
use super::{
    EVENT_TIMEOUT, Spawned, TempFile, event_index, event_named, quiet_config, temp_config,
};

/// Sends `signal` (`HUP`, `TERM`, ...) to the child with the system `kill`.
///
/// Only after `server.listen.started`: a signal that arrives before its handler is installed gets
/// the default action, which ends the process.
fn send_signal(proxy: &Spawned, signal: &str) -> Result<(), String> {
    send_signal_to(proxy.child.id(), signal)
}

/// A loopback port nothing listens on, for an upstream that is never reached.
fn unused_port() -> Result<u16, String> {
    let listener = TcpListener::bind("127.0.0.1:0").map_err(|e| e.to_string())?;
    Ok(listener.local_addr().map_err(|e| e.to_string())?.port())
}

/// The status of a `POST` for `model` sent to `addr` on a connection of its own.
///
/// Only the routing is looked at: a model that is routed reaches a dead upstream and gets a
/// `5xx`, one that is not gets `404`.
fn post_status(addr: SocketAddr, model: &str) -> Result<u16, String> {
    let body = format!("{{\"model\":\"{model}\"}}");
    let mut stream = connect(addr)?;
    stream
        .set_read_timeout(Some(EVENT_TIMEOUT))
        .map_err(|e| e.to_string())?;
    let request = format!(
        "POST /v1/chat/completions HTTP/1.1\r\nhost: t\r\ncontent-type: application/json\r\n\
         content-length: {}\r\nconnection: close\r\n\r\n{body}",
        body.len()
    );
    stream
        .write_all(request.as_bytes())
        .map_err(|e| e.to_string())?;
    let mut response = Vec::new();
    stream
        .read_to_end(&mut response)
        .map_err(|e| e.to_string())?;
    let text = String::from_utf8_lossy(&response);
    text.split_whitespace()
        .nth(1)
        .and_then(|code| code.parse().ok())
        .ok_or_else(|| format!("no status line in {text:?}"))
}

/// The configuration of `sighup` tests: one pool on `dead_port` serving `models`, checks off.
fn reloadable_config(dead_port: u16, models: &str, max_in_flight: u32) -> String {
    quiet_config(&format!(
        "[pools.chat]\nmodels = [{models}]\nupstreams = [\"http://127.0.0.1:{dead_port}\"]\n\
         max_in_flight = {max_in_flight}\n\n[health_check]\nmode = \"off\"\n"
    ))
}

/// Spawns the proxy on `config`, waits for its listener and returns it with the bound address.
fn serving(file: &TempFile) -> Result<(Spawned, SocketAddr), String> {
    let mut proxy = Spawned::spawn(&["--config", file.path()?])?;
    let started = proxy.wait_event("server.listen.started")?;
    let bound = started["fields"]["server.address"]
        .as_str()
        .unwrap_or_default()
        .parse()
        .map_err(|e| format!("server.address is not an address ({e}): {started}"))?;
    Ok((proxy, bound))
}

// A `SIGHUP` reads the file again and applies it. The listener is configured on port 0, so the
// reload also shows that the addresses are compared as configured, not as bound. The effect is read
// from the routing: a model that the file adds stops answering `404`.
#[test]
fn sighup_reloads_valid_file() -> Result<(), String> {
    let dead = unused_port()?;
    let file = temp_config("sighup-valid", &reloadable_config(dead, "\"m1\"", 4))?;
    let (mut proxy, bound) = serving(&file)?;
    assert_eq!(post_status(bound, "m2")?, 404, "m2 is not routed yet");

    std::fs::write(file.path()?, reloadable_config(dead, "\"m1\", \"m2\"", 4))
        .map_err(|e| e.to_string())?;
    send_signal(&proxy, "HUP")?;
    let completed = proxy.wait_event("config.reload.completed")?;

    assert_eq!(completed["level"], "INFO", "{completed}");
    assert_ne!(
        post_status(bound, "m2")?,
        404,
        "m2 is routed after the reload"
    );
    assert!(
        proxy.child.try_wait().map_err(|e| e.to_string())?.is_none(),
        "the process serves on"
    );
    Ok(())
}

// A file that does not validate is logged and refused, the old configuration keeps serving and the
// process lives. The refusal names the key and not its value.
#[test]
fn sighup_with_invalid_file_keeps_serving_and_logs_rejected() -> Result<(), String> {
    let dead = unused_port()?;
    let file = temp_config("sighup-invalid", &reloadable_config(dead, "\"m1\"", 4))?;
    let (mut proxy, bound) = serving(&file)?;

    // `max_in_flight = 0` is invalid, and the file also adds a model that must not take effect.
    std::fs::write(file.path()?, reloadable_config(dead, "\"m1\", \"m2\"", 0))
        .map_err(|e| e.to_string())?;
    send_signal(&proxy, "HUP")?;
    let rejected = proxy.wait_event("config.reload.rejected")?;

    assert_eq!(rejected["level"], "WARN", "{rejected}");
    assert!(
        rejected.to_string().contains("max_in_flight"),
        "the refusal names the key: {rejected}"
    );
    assert_eq!(
        post_status(bound, "m2")?,
        404,
        "the old configuration serves"
    );
    assert_ne!(post_status(bound, "m1")?, 404, "and still routes m1");
    assert!(
        proxy.child.try_wait().map_err(|e| e.to_string())?.is_none(),
        "the process serves on"
    );
    assert!(
        event_index(&proxy.logs, "config.reload.completed").is_err(),
        "no reload completed: {:?}",
        proxy.logs
    );
    Ok(())
}

// A termination signal drains and ends the process with success, whichever of the two it is.
// Nothing is in flight, so the drain ends at once; the exit code is what tells a drain apart
// from the default action of the signal, which would end the process without one.
#[test]
fn sigterm_and_sigint_drain_and_exit_0() -> Result<(), String> {
    for signal in ["TERM", "INT"] {
        let dead = unused_port()?;
        let file = temp_config("signal-drain", &reloadable_config(dead, "\"m1\"", 4))?;
        let (mut proxy, _bound) = serving(&file)?;

        send_signal(&proxy, signal)?;
        proxy.wait_event("server.drain.started")?;
        proxy.wait_event("server.drain.completed")?;
        let code = proxy.finish()?;

        assert_eq!(
            code, 0,
            "SIG{signal}: stderr: {}, logs: {:?}",
            proxy.stderr, proxy.logs
        );
    }
    Ok(())
}

// A second signal gives up on the drain: the process ends with failure at once, long before the
// `drain` window. A request that never gets an answer keeps the first drain open, and the second
// signal is sent only once the drain is known to be running.
#[test]
fn second_sigterm_exits_immediately() -> Result<(), String> {
    let upstream = SilentUpstream::start()?;
    let pools = format!(
        "[pools.chat]\nmodels = [\"m1\"]\nupstreams = [\"http://{}\"]\nmax_in_flight = 4\n\n\
         [timeouts]\ndrain = \"30s\"\n\n[health_check]\nmode = \"off\"\n",
        upstream.addr
    );
    let file = temp_config("second-signal", &quiet_config(&pools))?;
    let (mut proxy, bound) = serving(&file)?;

    // The request is written and left unanswered; the client socket stays open to the end.
    let mut client = connect(bound)?;
    let body = "{\"model\":\"m1\",\"stream\":false}";
    client
        .write_all(
            format!(
                "POST /v1/chat/completions HTTP/1.1\r\nhost: t\r\n\
                 content-type: application/json\r\ncontent-length: {}\r\n\r\n{body}",
                body.len()
            )
            .as_bytes(),
        )
        .map_err(|e| e.to_string())?;
    upstream
        .accepted
        .recv_timeout(EVENT_TIMEOUT)
        .map_err(|_late| "the request never reached the upstream".to_owned())?;

    send_signal(&proxy, "TERM")?;
    proxy.wait_event("server.drain.started")?;
    assert!(
        proxy.child.try_wait().map_err(|e| e.to_string())?.is_none(),
        "the request in flight holds the drain open"
    );

    let second_sent = Instant::now();
    send_signal(&proxy, "TERM")?;
    let code = proxy.finish()?;

    assert_eq!(code, 1, "stderr: {}, logs: {:?}", proxy.stderr, proxy.logs);
    assert!(
        second_sent.elapsed() < Duration::from_secs(10),
        "the second signal ends the process at once, not at the end of the 30 s drain: {:?}",
        second_sent.elapsed()
    );
    // `finish` read both streams to their end, so a missing line is absent and not merely late.
    event_named(&proxy.logs, "process.signal.repeated")?;
    drop(client);
    Ok(())
}

// Both log streams go to one pipe whose reader goes away once the proxy is listening, as when a
// log collector dies. Every log line written after that fails with a broken pipe. The proxy must
// not take that as a reason to crash: it still drains, answers the request in flight with
// `503 server_shutdown` and exits with success. The upstream never answers, so the request is
// still in flight when the drain window ends; the signal is sent only once the proxy listens.
#[test]
fn drain_survives_a_broken_log_pipe() -> Result<(), String> {
    use std::os::unix::process::ExitStatusExt as _;

    let upstream = SilentUpstream::start()?;
    let pools = format!(
        "[pools.chat]\nmodels = [\"m1\"]\nupstreams = [\"http://{}\"]\nmax_in_flight = 4\n\n\
         [timeouts]\ndrain = \"500ms\"\n\n[health_check]\nmode = \"off\"\n",
        upstream.addr
    );
    let file = temp_config("broken-log-pipe", &quiet_config(&pools))?;

    let (reader, writer) = std::io::pipe().map_err(|e| e.to_string())?;
    let writer_for_stderr = writer.try_clone().map_err(|e| e.to_string())?;
    let mut command = Command::new(env!("CARGO_BIN_EXE_pinchline"));
    command
        .args(["--config", file.path()?])
        .stdin(Stdio::null())
        .stdout(writer)
        .stderr(writer_for_stderr);
    let child = command.spawn().map_err(|e| e.to_string())?;
    // The command holds the write ends too; with them open the pipe could never look broken.
    drop(command);
    let mut proxy = Running(child);

    // The reader thread ends at the listener announcement, and its end of the pipe with it.
    let (address, announced) = mpsc::sync_channel(1);
    std::thread::spawn(move || {
        for line in BufReader::new(reader).lines().map_while(Result::ok) {
            let bound = serde_json::from_str::<serde_json::Value>(&line)
                .ok()
                .filter(|log| {
                    log.pointer("/fields/event.name").and_then(|v| v.as_str())
                        == Some("server.listen.started")
                })
                .and_then(|log| {
                    log.pointer("/fields/server.address")
                        .and_then(|v| v.as_str().map(str::to_owned))
                });
            if let Some(bound) = bound {
                let _ = address.send(bound);
                return;
            }
        }
    });
    let bound: SocketAddr = announced
        .recv_timeout(EVENT_TIMEOUT)
        .map_err(|_late| "the proxy never announced its listener".to_owned())?
        .parse()
        .map_err(|e| format!("server.address is not an address: {e}"))?;

    let mut client = connect(bound)?;
    client
        .set_read_timeout(Some(EVENT_TIMEOUT))
        .map_err(|e| e.to_string())?;
    let body = "{\"model\":\"m1\",\"stream\":false}";
    client
        .write_all(
            format!(
                "POST /v1/chat/completions HTTP/1.1\r\nhost: t\r\n\
                 content-type: application/json\r\ncontent-length: {}\r\n\
                 connection: close\r\n\r\n{body}",
                body.len()
            )
            .as_bytes(),
        )
        .map_err(|e| e.to_string())?;
    upstream
        .accepted
        .recv_timeout(EVENT_TIMEOUT)
        .map_err(|_late| "the request never reached the upstream".to_owned())?;

    proxy.signal("INT")?;

    // What the client got is read first but judged last: a crashed proxy shows as an empty or
    // reset connection, and the exit status says why.
    let mut response = Vec::new();
    let read = client.read_to_end(&mut response);
    let answer = String::from_utf8_lossy(&response).into_owned();

    let status = proxy
        .exit()
        .map_err(|e| format!("{e}; the client got {answer:?}"))?;

    assert_eq!(
        status.signal(),
        None,
        "the proxy was killed by a signal ({status}); the client got {answer:?} ({read:?})"
    );
    assert_eq!(status.code(), Some(0), "exit status {status}");
    assert!(
        answer.starts_with("HTTP/1.1 503") && answer.contains("server_shutdown"),
        "the request in flight is answered with the shutdown error: {answer:?} ({read:?})"
    );
    Ok(())
}
