//! The proxy under a real `EMFILE`: it backs off and recovers.
//!
//! Out of file descriptors it pauses and says so, and it serves again once clients leave.

use std::net::SocketAddr;
use std::process::Command;
use std::time::Instant;

use serde_json::Value;

use super::support::{Connection, answering_upstream, chat, connect};
use super::{EVENT_TIMEOUT, Spawned, temp_config};

/// Open-file limit of the proxy, soft and hard.
///
/// The hard one too, or the proxy raises the soft one.
const FD_LIMIT: u32 = 64;

/// Clients of the flood, more than the proxy has descriptors.
///
/// Few enough to all fit in the listen backlog.
const CLIENTS: usize = 100;

/// Errors in a row after which every pause is the longest one.
///
/// The earlier pauses are 50, 100, 200, 400 and 800 ms; the longest is a second.
const ERRORS_AT_LONGEST_PAUSE: u64 = 6;

/// Log lines waited for between the two readings of the error counter.
///
/// They come about a second apart, so the window is long enough for the counter to move and for a
/// spinning loop to show.
const LINES_IN_WINDOW: usize = 3;

const RESOURCE_ERRORS: &str = "pinchline_accept_errors_total{kind=\"resource\"}";
const ACCEPTED: &str = "pinchline_connections_accepted_total";
const ACTIVE: &str = "pinchline_connections_active";

/// The accept failures of the data listener among the lines read so far.
fn accept_failures(logs: &[Value]) -> impl Iterator<Item = &Value> {
    logs.iter().filter(|line| {
        line["fields"]["event.name"] == "server.accept.failed"
            && line["fields"]["listener.role"] == "data"
    })
}

/// Takes the lines that have already arrived, without waiting for more.
fn read_pending_lines(proxy: &mut Spawned) {
    // Bounded, so that a proxy that logs without pause cannot hold the test here.
    for _ in 0..1024 {
        if !matches!(proxy.pump(Instant::now()), Ok(true)) {
            break;
        }
    }
}

/// Waits until more than `seen` accept failures of the data listener have been read.
fn wait_accept_failure(proxy: &mut Spawned, seen: usize) -> Result<Value, String> {
    let deadline = Instant::now() + EVENT_TIMEOUT;
    loop {
        if let Some(line) = accept_failures(&proxy.logs).nth(seen) {
            return Ok(line.clone());
        }
        if !proxy.pump(deadline)? {
            return Err(format!(
                "the process ended; logs: {:?}, stderr: {}",
                proxy.logs, proxy.stderr
            ));
        }
    }
}

/// Waits until the accept loop has reached its longest pause.
///
/// # Panics
///
/// Panics if the error counter is still short of it after [`EVENT_TIMEOUT`].
fn wait_longest_pause(admin: &mut Connection, proxy: &mut Spawned) -> Result<(), String> {
    let deadline = Instant::now() + EVENT_TIMEOUT;
    loop {
        let errors = admin.sample(RESOURCE_ERRORS)?;
        if errors >= ERRORS_AT_LONGEST_PAUSE {
            return Ok(());
        }
        assert!(
            Instant::now() < deadline,
            "only {errors} accept errors after {EVENT_TIMEOUT:?}"
        );
        read_pending_lines(proxy);
        let seen = accept_failures(&proxy.logs).count();
        wait_accept_failure(proxy, seen)?;
    }
}

#[test]
fn accept_under_real_emfile_backs_off_and_recovers() -> Result<(), String> {
    let upstream = answering_upstream()?;
    // The connection cap is far above the descriptor limit, so the limit is what stops the
    // accepts. The long idle timeout keeps the proxy from closing the silent clients itself.
    let config = format!(
        "listen_addr = \"127.0.0.1:0\"\nadmin_addr = \"127.0.0.1:0\"\n\n\
         [pools.chat]\nmodels = [\"m1\"]\nupstreams = [\"http://{upstream}\"]\n\
         max_in_flight = 4\n\n[limits]\nmax_connections = {}\n\n\
         [timeouts]\nclient_idle = \"10m\"\n\n[health_check]\nmode = \"off\"\n",
        2 * CLIENTS
    );
    let file = temp_config("emfile", &config)?;
    let mut command = Command::new("sh");
    command
        .arg("-c")
        // `ulimit -n` without `-S` or `-H` lowers both limits.
        .arg(format!("ulimit -n {FD_LIMIT} && exec \"$0\" \"$@\""))
        .arg(env!("CARGO_BIN_EXE_pinchline"))
        .args(["--config", file.path()?])
        .env_remove("RUST_LOG");
    // Killed and reaped on drop, so on every way out of this test.
    let mut proxy = Spawned::spawn_command(command)?;

    let started = proxy.wait_event("server.listen.started")?;
    let address = |field: &str| -> Result<SocketAddr, String> {
        started["fields"][field]
            .as_str()
            .and_then(|a| a.parse().ok())
            .ok_or_else(|| format!("no {field} in {started}"))
    };
    let data = address("server.address")?;
    let mut admin = Connection::open(address("admin.address")?)?;
    // Accepted while descriptors are free: once they run out the admin listener cannot accept
    // either, so every reading goes over this one connection.
    assert_eq!(
        admin.sample(RESOURCE_ERRORS)?,
        0,
        "no error before the load"
    );

    let flood_started = Instant::now();
    let clients = (0..CLIENTS)
        .map(|_| connect(data))
        .collect::<Result<Vec<_>, _>>()?;

    let first = wait_accept_failure(&mut proxy, 0)?;
    assert_eq!(first["level"], "WARN", "{first}");
    assert!(
        first["fields"]["error.message"]
            .as_str()
            // `EMFILE`, on Linux and macOS alike.
            .is_some_and(|m| m.contains("os error 24")),
        "the failure is the descriptor limit: {first}"
    );

    wait_longest_pause(&mut admin, &mut proxy)?;

    // Consecutive errors are now at least a second apart, however loaded the machine is (a pause
    // can run late, never early), so the time between the readings bounds the growth. A loop that
    // retries without pause would add thousands.
    let window_started = Instant::now();
    let before = admin.sample(RESOURCE_ERRORS)?;
    read_pending_lines(&mut proxy);
    let seen = accept_failures(&proxy.logs).count();
    wait_accept_failure(&mut proxy, seen + LINES_IN_WINDOW - 1)?;
    let after = admin.sample(RESOURCE_ERRORS)?;
    let window = window_started.elapsed();
    assert!(after > before, "the errors go on: {before} then {after}");
    assert!(
        after - before <= window.as_secs() + 1,
        "{} errors in {window:?}: the loop does not back off",
        after - before
    );

    // Lines are at least a second apart from the first one on, the fast early retries included.
    read_pending_lines(&mut proxy);
    let lines = accept_failures(&proxy.logs).count();
    let since_flood = flood_started.elapsed();
    assert!(
        u64::try_from(lines).map_err(|e| e.to_string())? <= since_flood.as_secs() + 1,
        "{lines} accept failures logged in {since_flood:?}"
    );
    let accepted = admin.sample(ACCEPTED)?;
    assert!(
        accepted < u64::from(FD_LIMIT),
        "clients are left waiting: {accepted} of {CLIENTS} accepted"
    );

    drop(clients);
    // The backlog is served in order, so an answer on a new connection means the loop has taken
    // every client that was waiting before it. The path is refused by the proxy itself and needs
    // no further descriptor.
    let (status, body) = Connection::open(data)?
        .exchange("GET /nowhere HTTP/1.1\r\nhost: t\r\nconnection: close\r\n\r\n")?;
    assert_eq!(status, 404, "{body}");
    let deadline = Instant::now() + EVENT_TIMEOUT;
    loop {
        let active = admin.sample(ACTIVE)?;
        if active == 0 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "{active} connections still open after their clients left"
        );
    }

    // A proxied request also needs a descriptor for its upstream connection.
    let (status, body) = Connection::open(data)?.exchange(&chat("m1"))?;
    assert_eq!((status, body.as_str()), (200, "ok"));
    assert!(
        proxy.child.try_wait().map_err(|e| e.to_string())?.is_none(),
        "the process is still alive"
    );
    Ok(())
}
