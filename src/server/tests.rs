//! Unit tests of the listeners and per-connection serving: the accept loop with a socket that can
//! or cannot be tuned (counters, permits, log line), the eviction of a stalled admin client and the
//! close of a data connection over an in-memory transport, the order of the first steps of the
//! drain, and, on Linux, the write stall `tuner` applies to accepted sockets.
//!
//! A failing `tune` is passed in because no real socket fails on demand; the accept loop itself
//! is the production code, over a real loopback listener.

use std::sync::OnceLock;

use hyper_util::rt::TokioTimer;
use tokio::time::timeout;
use tracing_subscriber::layer::{Context, Layer, SubscriberExt};

use super::*;
use crate::test_support::{
    Capture, eventually, minimal_config, run_bounded, run_bounded_io, subscribe,
};

async fn listener(permits: u32) -> io::Result<Listener> {
    let socket = TcpListener::bind("127.0.0.1:0").await?;
    let addr = socket.local_addr()?;
    Ok(Listener {
        socket,
        addr,
        permits: Arc::new(Semaphore::new(permits as usize)),
    })
}

/// Runs `accept_loop` until `check` finishes; the loop never returns by itself.
async fn run<T>(
    listener: &Listener,
    role: Role<'_>,
    tune: impl Fn(&TcpStream) -> io::Result<()>,
    check: impl Future<Output = T>,
) -> T {
    tokio::select! {
        never = accept_loop(listener, role, tune, |_stream, ()| async {}) => match never {},
        out = check => out,
    }
}

fn untunable(_: &TcpStream) -> io::Result<()> {
    Err(io::Error::from(io::ErrorKind::InvalidInput))
}

#[test]
fn an_untunable_data_socket_is_counted_other_and_not_accepted() -> io::Result<()> {
    run_bounded_io(|| async {
        let _log = Capture::start();
        let listener = listener(2).await?;
        let metrics = Metrics::new();
        let addr = listener.addr;
        run(&listener, Role::Data(&metrics), untunable, async {
            let client = TcpStream::connect(addr).await?;
            eventually("the tune error to be counted", || {
                metrics.accept_errors(AcceptKind::Other) == 1
            })
            .await;
            // Closed, not served: no connection was counted, and no permit leaked. The loop
            // holds one permit while it waits in `accept`, so a cap of two leaves exactly one.
            assert_eq!(metrics.connections_accepted(), 0, "not counted as accepted");
            assert_eq!(metrics.connections_active(), 0, "no active connection");
            assert_eq!(
                metrics.accept_errors(AcceptKind::Resource),
                0,
                "not a resource error"
            );
            assert_eq!(
                listener.permits.available_permits(),
                1,
                "the failed connection's permit went back"
            );
            let mut buf = [0_u8; 1];
            client.readable().await?;
            assert_eq!(
                client.try_read(&mut buf)?,
                0,
                "the server closed the socket"
            );
            Ok(())
        })
        .await
    })
}

#[test]
fn a_tuned_data_socket_is_counted_accepted() -> io::Result<()> {
    run_bounded_io(|| async {
        let _log = Capture::start();
        let listener = listener(2).await?;
        let metrics = Metrics::new();
        let addr = listener.addr;
        run(&listener, Role::Data(&metrics), |_| Ok(()), async {
            let _client = TcpStream::connect(addr).await?;
            eventually("the connection to be counted", || {
                metrics.connections_accepted() == 1
            })
            .await;
            assert_eq!(metrics.accept_errors(AcceptKind::Other), 0, "no error");
            Ok(())
        })
        .await
    })
}

#[test]
fn an_untunable_admin_socket_is_dropped_and_its_permit_returned() -> io::Result<()> {
    run_bounded_io(|| async {
        let _log = Capture::start();
        let listener = listener(2).await?;
        let addr = listener.addr;
        run(&listener, Role::Admin, untunable, async {
            let _client = TcpStream::connect(addr).await?;
            eventually(
                "the connection to be dropped, giving its permit back",
                || listener.permits.available_permits() == 1,
            )
            .await;
            Ok(())
        })
        .await
    })
}

#[test]
fn an_untunable_socket_is_logged_as_such_not_as_an_accept_failure() -> io::Result<()> {
    run_bounded_io(|| async {
        let (capture, _guard) = Capture::start();
        let listener = listener(2).await?;
        let metrics = Metrics::new();
        let addr = listener.addr;
        run(&listener, Role::Data(&metrics), untunable, async {
            let _client = TcpStream::connect(addr).await?;
            eventually("the tune error to be counted", || {
                metrics.accept_errors(AcceptKind::Other) == 1
            })
            .await;
            Ok::<(), io::Error>(())
        })
        .await?;

        let text = capture.text();
        let lines = capture.lines();
        // The capture is this test's own, so the last assertion below covers this test's
        // events only. The data listener is the one that logs the untuned socket.
        let line = lines
            .iter()
            .find(|line| {
                line["fields"]["event.name"] == "server.socket.untuned"
                    && line["fields"]["listener.role"] == "data"
            })
            .unwrap_or_else(|| panic!("no untuned-socket warning for the data listener in {text}"));
        assert_eq!(line["level"], "WARN", "{line}");
        let message = line["fields"]["message"].as_str().unwrap_or_default();
        assert!(message.contains("socket options"), "{message}");
        assert!(
            lines
                .iter()
                .all(|line| line["fields"]["event.name"] != "server.accept.failed"),
            "an untunable socket must not be reported as a failed accept: {text}"
        );
        Ok(())
    })
}

// Regression guard: an admin client that stops reading is evicted when the stall expires, not
// before. Time is paused and the transport is in memory, so only the stall clock can end the
// connection: fails if `admin_connection` serves the transport without `StallTimeoutIo`, because
// hyper then waits on the blocked write for good.
#[test]
fn an_admin_client_that_stops_reading_is_evicted() -> io::Result<()> {
    run_bounded(|| async {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        const STALL: Duration = Duration::from_secs(15);
        // Smaller than any response head, so the proxy's write blocks part way through it.
        const BUFFER: usize = 16;
        // Virtual time: only tells "never" from "late".
        const NEVER: Duration = Duration::from_secs(3600);

        let mut http = http1::Builder::new();
        http.half_close(false)
            .header_read_timeout(Duration::from_secs(60))
            .keep_alive(true)
            .timer(TokioTimer::new());
        // Held to the end: dropping it would start the graceful shutdown of the connection.
        let graceful = GracefulShutdown::new();
        let (mut client, transport) = tokio::io::duplex(BUFFER);
        let shared = Shared::new(&minimal_config(&["m"], &["http://127.0.0.1:1"], ""));
        let mut connection = tokio::spawn(admin_connection(
            transport,
            STALL,
            &http,
            &graceful,
            Arc::new(shared),
        ));
        let started = tokio::time::Instant::now();

        timeout(NEVER, async {
            client
                .write_all(b"GET /healthz HTTP/1.1\r\nhost: p\r\n\r\n")
                .await?;
            assert!(
                timeout(
                    STALL.saturating_sub(Duration::from_millis(1)),
                    &mut connection
                )
                .await
                .is_err(),
                "the connection ended before the stall expired"
            );
            (&mut connection).await?;
            let after = started.elapsed();
            assert!(
                after < STALL + Duration::from_millis(10),
                "evicted {after:?} after the request, expected at the {STALL:?} stall"
            );

            let mut received = Vec::new();
            client.read_to_end(&mut received).await?;
            assert_eq!(received.len(), BUFFER, "the response is cut short");
            assert!(received.starts_with(b"HTTP/1.1 200"), "{received:?}");
            Ok(())
        })
        .await
        .expect("the connection did not end: no eviction")
    })
}

// Every request below is answered, and the last one has no body or is read whole, so the connection
// has nothing to wait for once it has shut down. The client stays open and silent, and time is
// paused: a close that waited for it would move the clock. Half of the connections start with an
// answer given before the body was read, whose trace must not outlive the request after it.
#[test]
fn a_request_read_whole_closes_without_lingering() -> io::Result<()> {
    run_bounded(|| async {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        // Virtual time: only tells "never" from "late".
        const NEVER: Duration = Duration::from_secs(3600);
        // The model has no pool: answered after the whole body is read, without an engine.
        const LAST: &str = "POST /v1/x HTTP/1.1\r\nhost: p\r\nconnection: close\r\n\
            content-type: application/json\r\ncontent-length: 13\r\n\r\n{\"model\":\"x\"}";
        // No default pool either: answered without reading a body, because there is none.
        const BODYLESS: &str = "GET /v1/models HTTP/1.1\r\nhost: p\r\nconnection: close\r\n\r\n";
        const EARLY: &str = "POST /nowhere HTTP/1.1\r\nhost: p\r\ncontent-length: 5\r\n\r\nhello";

        for (what, requests, codes) in [
            ("one request", vec![LAST], vec!["model_not_found"]),
            (
                "after an early answer",
                vec![EARLY, LAST],
                vec!["path_not_allowed", "model_not_found"],
            ),
            ("a request without a body", vec![BODYLESS], vec!["no_route"]),
            (
                "a request without a body, after an early answer",
                vec![EARLY, BODYLESS],
                vec!["path_not_allowed", "no_route"],
            ),
        ] {
            let shared = Arc::new(Shared::new(&minimal_config(
                &["m"],
                &["http://127.0.0.1:1"],
                "",
            )));
            let graceful = GracefulShutdown::new();
            let (mut client, transport) = tokio::io::duplex(64 * 1024);
            let http = shared.snapshot.load().http.clone();
            let connection = data_connection(
                transport,
                Duration::from_secs(15),
                Arc::clone(&shared),
                &http,
                &graceful,
            );
            let started = tokio::time::Instant::now();

            let exchange = async {
                let mut received = String::new();
                for (request, code) in requests.iter().zip(&codes) {
                    client.write_all(request.as_bytes()).await?;
                    // One answer at a time, so that the second request is not pipelined.
                    while !received.contains(code) {
                        let mut buf = [0_u8; 1024];
                        let n = client.read(&mut buf).await?;
                        assert_ne!(n, 0, "{what}: closed before {code}, after {received:?}");
                        received.push_str(&String::from_utf8_lossy(&buf[..n]));
                    }
                }
                io::Result::Ok(received)
            };
            let ((), received) = timeout(NEVER, async { tokio::join!(connection, exchange) })
                .await
                .unwrap_or_else(|_| panic!("{what}: the connection did not end"));

            let received = received?;
            assert_eq!(
                received.matches("HTTP/1.1 404").count(),
                requests.len(),
                "{what}: {received}"
            );
            assert_eq!(
                started.elapsed(),
                Duration::ZERO,
                "{what}: the close waited for a silent client"
            );
            // Open until here: its end of file would end a linger at once.
            drop(client);
        }
        Ok(())
    })
}

/// Looks at the server from inside its `server.drain.started` event.
///
/// It notes the phase, and whether the data listener still takes a connection.
struct AtDrainStart {
    shared: Arc<Shared>,
    data: SocketAddr,
    seen: Arc<OnceLock<(Phase, bool)>>,
}

impl<S: tracing::Subscriber> Layer<S> for AtDrainStart {
    fn on_event(&self, event: &tracing::Event<'_>, _: Context<'_, S>) {
        if event.metadata().name() == "server.drain.started" {
            // The kernel completes the handshake, so this needs no poll of the accept loop.
            let accepts =
                std::net::TcpStream::connect_timeout(&self.data, Duration::from_secs(5)).is_ok();
            let _ = self.seen.set((self.shared.phase.get(), accepts));
        }
    }
}

// A client refused a connection must already find `/readyz` at `503`, so the phase turns before the
// data listener closes. No await separates the two, so a test outside the server could only race
// them; the event logged between them runs its subscriber on the serving thread, which holds the
// server there while it looks. Moving the event past either step fails this test too: the order
// then needs another point to be observed from.
#[test]
fn the_phase_turns_to_draining_before_the_data_listener_closes() -> io::Result<()> {
    run_bounded_io(|| async {
        let config = minimal_config(&["m"], &["http://127.0.0.1:1"], "");
        let server = Server::bind(config).await.map_err(io::Error::other)?;
        let seen = Arc::new(OnceLock::new());
        let _log = subscribe(tracing_subscriber::registry().with(AtDrainStart {
            shared: Arc::clone(server.shared()),
            data: server.local_addr(),
            seen: Arc::clone(&seen),
        }));

        timeout(Duration::from_secs(5), server.serve(async {})).await?;

        let &(phase, accepts) = seen.get().expect("the drain logs its start");
        assert!(accepts, "the data listener closed before the event");
        assert_eq!(phase, Phase::Draining, "the listener is about to close");
        Ok(())
    })
}

// `TCP_USER_TIMEOUT` is set, and readable back, on Linux only.
#[cfg(target_os = "linux")]
#[test]
fn tuner_applies_the_client_write_stall_of_the_snapshot_to_each_accepted_socket() -> io::Result<()>
{
    run_bounded_io(|| async {
        for seconds in [7_u64, 9] {
            let config = crate::test_support::minimal_config(
                &["m"],
                &["http://127.0.0.1:1"],
                &format!("[timeouts]\nclient_write_stall = \"{seconds}s\""),
            );
            let shared = Shared::new(&config);
            let listener = TcpListener::bind("127.0.0.1:0").await?;
            let _client = TcpStream::connect(listener.local_addr()?).await?;
            let (stream, _peer) = listener.accept().await?;

            tuner(&shared)(&stream)?;

            assert_eq!(
                socket2::SockRef::from(&stream).tcp_user_timeout()?,
                Some(Duration::from_secs(seconds)),
                "the stall of the snapshot"
            );
        }
        Ok(())
    })
}
