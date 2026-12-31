// A request waiting on its upstream when the upstream is ejected for lack of progress: with no
// response head yet, or with the SSE head in and no data chunk yet, it is answered `503
// upstream_ejected` with `Retry-After`, its upstream connection is reset, and the ejection records
// no failure for it; a stream that already sent its first chunk is never touched. Real loopback
// sockets, so the clock is never paused, and every wait is bounded.
//
// The ejection is three failures of other requests of the same upstream, reported on slots taken
// beside the waiting request: the third is a closure (`Failure::Broken`), since a `5xx` head would
// eject without terminating anybody. The pool has a second upstream, so a Healthy one remains and
// the client's retry has somewhere to go.

use std::io::{self, ErrorKind};
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Notify;
use tokio::task::JoinSet;

use super::{TestResult, bounded_io, serve, streaming_post, unary_post};
use crate::metrics::Outcome;
use crate::pool::{Failure, Reason, State, Upstream};
use crate::state::Shared;
use crate::test_support::{
    Behaviour, MiniUpstream, PoolRef, eventually, head_end, one_pool_config,
};

/// Outer bound of every wait on a socket; the events take milliseconds.
const IO_TIMEOUT: Duration = Duration::from_secs(5);

/// The 3 s of silence that make a failure count when the upstream has made progress, and a margin.
const SILENCE: Duration = Duration::from_millis(3_200);

const SSE_HEAD: &[u8] = b"HTTP/1.1 200 OK\r\ncontent-type: text/event-stream; charset=utf-8\r\n\
                          transfer-encoding: chunked\r\n\r\n";
const FIRST_CHUNK: &[u8] = b"9\r\ndata: 1\n\n\r\n";
const SECOND_CHUNK: &[u8] = b"9\r\ndata: 2\n\n\r\n0\r\n\r\n";
const UNARY_200: &[u8] = b"HTTP/1.1 200 OK\r\ncontent-type: application/json\r\n\
                           content-length: 13\r\nconnection: close\r\n\r\n{\"ok\":\"done\"}";
const UNARY_503: &[u8] = b"HTTP/1.1 503 Service Unavailable\r\ncontent-type: application/json\r\n\
                           content-length: 16\r\nconnection: close\r\n\r\n{\"error\":\"busy\"}";

/// What the engine does with a request after reading its head.
#[derive(Clone, Copy)]
enum Script {
    /// Nothing: no head, ever.
    Silent,
    /// The SSE head, and no data chunk, ever.
    HeadOnly,
    /// The SSE head and a first data chunk, then the rest when released.
    Stream,
    /// First connection holds back its response head until released and answers `200`; later ones
    /// answer `503`.
    UnaryAnd503,
}

/// What the engine saw, shared with its connection tasks.
#[derive(Default)]
struct Seen {
    requests: AtomicUsize,
    heads_sent: AtomicUsize,
    closed: AtomicUsize,
    reset: AtomicUsize,
    finished: AtomicUsize,
    release: Notify,
}

/// An upstream on a loopback port that runs one [`Script`] and watches its connections. A
/// connection the engine does not end itself is counted once, by how the proxy ended it: `reset`
/// for an `ECONNRESET` on the engine's read (the zero-linger drop), `closed` for an EOF or any
/// other read error. A failed write ends the connection uncounted; `finished` counts the responses
/// the engine completed.
struct Engine {
    addr: SocketAddr,
    seen: Arc<Seen>,
    task: tokio::task::JoinHandle<()>,
}

impl Engine {
    async fn start(script: Script) -> Self {
        let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .await
            .expect("a loopback port can be bound");
        let addr = listener
            .local_addr()
            .expect("a bound listener has a local address");
        let seen = Arc::new(Seen::default());
        let shared = Arc::clone(&seen);
        let task = tokio::spawn(async move {
            // Dropped with the accept loop, which aborts the connections it holds.
            let mut connections = JoinSet::new();
            let mut next_index = 0_usize;
            while let Ok((stream, _peer)) = listener.accept().await {
                let index = next_index;
                next_index += 1;
                connections.spawn(connection(stream, index, script, Arc::clone(&shared)));
            }
        });
        Self { addr, seen, task }
    }

    fn requests(&self) -> usize {
        self.seen.requests.load(Ordering::SeqCst)
    }

    fn heads_sent(&self) -> usize {
        self.seen.heads_sent.load(Ordering::SeqCst)
    }

    fn closed(&self) -> usize {
        self.seen.closed.load(Ordering::SeqCst)
    }

    fn reset(&self) -> usize {
        self.seen.reset.load(Ordering::SeqCst)
    }

    fn finished(&self) -> usize {
        self.seen.finished.load(Ordering::SeqCst)
    }

    /// Lets a [`Script::Stream`] go on after its first chunk; the permit waits if it is early.
    fn release(&self) {
        self.seen.release.notify_one();
    }
}

impl Drop for Engine {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// Reads one request head, runs `script`, and watches the connection until it ends.
async fn connection(mut stream: TcpStream, index: usize, script: Script, seen: Arc<Seen>) {
    let mut request = Vec::new();
    let mut buf = [0_u8; 1024];
    while head_end(&request).is_none() {
        match stream.read(&mut buf).await {
            Ok(0) => {
                seen.closed.fetch_add(1, Ordering::SeqCst);
                return;
            }
            Err(error) => {
                count_error(&seen, &error);
                return;
            }
            Ok(n) => request.extend_from_slice(&buf[..n]),
        }
    }
    seen.requests.fetch_add(1, Ordering::SeqCst);
    if matches!(script, Script::UnaryAnd503) && index > 0 {
        if stream.write_all(UNARY_503).await.is_ok() && stream.shutdown().await.is_ok() {
            seen.finished.fetch_add(1, Ordering::SeqCst);
        }
        return;
    }
    let first = match script {
        Script::Silent | Script::UnaryAnd503 => None,
        Script::HeadOnly => Some(SSE_HEAD.to_vec()),
        Script::Stream => Some([SSE_HEAD, FIRST_CHUNK].concat()),
    };
    if let Some(bytes) = first {
        if stream.write_all(&bytes).await.is_err() {
            return;
        }
        seen.heads_sent.fetch_add(1, Ordering::SeqCst);
    }
    let tail = match script {
        Script::UnaryAnd503 => UNARY_200,
        _ => SECOND_CHUNK,
    };
    let (mut reader, mut writer) = stream.into_split();
    tokio::select! {
        () = seen.release.notified() => {
            if writer.write_all(tail).await.is_ok() && writer.shutdown().await.is_ok() {
                seen.finished.fetch_add(1, Ordering::SeqCst);
            }
        }
        () = until_ended(&mut reader, &seen) => {}
    }
}

/// Reads and discards until the proxy ends the connection, and counts how it ended.
async fn until_ended(reader: &mut tokio::net::tcp::OwnedReadHalf, seen: &Seen) {
    let mut buf = [0_u8; 1024];
    loop {
        match reader.read(&mut buf).await {
            Ok(0) => {
                seen.closed.fetch_add(1, Ordering::SeqCst);
                return;
            }
            Ok(_) => {}
            Err(error) => {
                count_error(seen, &error);
                return;
            }
        }
    }
}

/// Counts a failed read: `ECONNRESET` is a reset, any other error a close.
fn count_error(seen: &Seen, error: &io::Error) {
    let counter = if error.kind() == ErrorKind::ConnectionReset {
        &seen.reset
    } else {
        &seen.closed
    };
    counter.fetch_add(1, Ordering::SeqCst);
}

/// A pool `main` of the `engine` and a healthy upstream, in that order, so the first request goes
/// to the engine (both are idle and the rotation starts at the first).
fn shared_for(
    engine: &Engine,
    healthy: &MiniUpstream,
) -> Result<Arc<Shared>, Box<dyn std::error::Error>> {
    let config = one_pool_config(
        "\"m\"",
        &format!("\"http://{}\", \"http://{}\"", engine.addr, healthy.addr()),
        "max_in_flight = 4\nmax_queue_depth = 0",
        "default_pool = \"main\"",
    )?;
    Ok(Arc::new(Shared::new(&config)))
}

/// Ejects the engine's upstream, the first of the pool, for `no_progress`: three requests on it
/// fail, the last with a closure, on slots taken beside the one request that waits (the cap of 4
/// is spent). Returns the engine's upstream.
fn eject_the_engine(shared: &Shared) -> Result<Arc<Upstream>, Box<dyn std::error::Error>> {
    let pool = PoolRef::of(shared, 0);
    let engine = Arc::clone(&pool.upstreams()[0]);
    let healthy = &pool.upstreams()[1];
    let mut failing = Vec::new();
    for _ in 0..3 {
        // The retry pick leaves the other upstream out: always on the engine's.
        failing.push(
            pool.try_pick_excluding(healthy)
                .map_err(|error| format!("a slot on the engine: {error}"))?,
        );
    }
    for mut slot in failing {
        slot.record_failure(Failure::Broken);
    }
    assert_eq!(
        engine.state(),
        State::Ejected,
        "three silent failures eject"
    );
    assert_eq!(engine.ejections(Reason::NoProgress), 1);
    assert!(
        !PoolRef::of(shared, 0).state().fail_static(),
        "the healthy upstream keeps the pool in normal mode"
    );
    Ok(engine)
}

/// Asserts `503 upstream_ejected` with one `Retry-After`, and what a terminated request leaves.
fn assert_terminated(
    answer: &super::Answer,
    shared: &Shared,
    engine: &Upstream,
    what: &str,
) -> TestResult {
    assert_eq!(answer.status, 503, "{what}: status");
    assert_eq!(answer.code()?, "upstream_ejected", "{what}: code");
    assert_eq!(
        answer.retry_after.len(),
        1,
        "{what}: {:?}",
        answer.retry_after
    );
    let seconds: u8 = answer.retry_after[0].parse()?;
    assert!(
        seconds >= 1,
        "{what}: Retry-After is a delay, got {seconds}"
    );
    assert_eq!(
        shared.requests(Outcome::UpstreamEjected),
        1,
        "{what}: its outcome"
    );
    assert_eq!(
        engine.ejections(Reason::NoProgress),
        1,
        "{what}: it recorded no failure of its own, so no second ejection"
    );
    assert_eq!(engine.in_flight(), 0, "{what}: every slot is back");
    assert_eq!(
        engine.active_streams(),
        0,
        "{what}: no stream was ever counted"
    );
    Ok(())
}

// A request that has dispatched and waits for the response head when its upstream is ejected for
// lack of progress gets `503` with `Retry-After`, and the connection to the engine is reset at
// once, not left to the 60 s of `ttft`.
#[test]
fn request_awaiting_the_head_gets_503_when_its_upstream_is_ejected() -> TestResult {
    bounded_io(|| async {
        let engine = Engine::start(Script::Silent).await;
        let healthy = MiniUpstream::start(Behaviour::Respond200).await;
        let shared = shared_for(&engine, &healthy)?;
        let driver = async {
            eventually("the engine to read the request", || engine.requests() == 1).await;
            eject_the_engine(&shared)
        };

        let (answer, ejected) = tokio::time::timeout(IO_TIMEOUT, async {
            tokio::join!(serve(&shared, streaming_post()), driver)
        })
        .await
        .map_err(|_elapsed| "the waiting request was not answered: it waits for its `ttft`")?;

        let (answer, ejected) = (answer?, ejected?);
        assert_terminated(&answer, &shared, &ejected, "waiting for the head")?;
        eventually("the engine's connection to be reset", || {
            engine.reset() == 1
        })
        .await;
        assert_eq!(engine.closed(), 0, "reset, not an orderly close");
        assert_eq!(
            engine.requests(),
            1,
            "the request was never sent anywhere else"
        );
        assert_eq!(healthy.accepted(), 0, "and not retried by the proxy");
        Ok(())
    })
}

// The same during the SSE header hold, with the SSE head received and no data chunk yet.
#[test]
fn request_in_header_hold_gets_503_when_its_upstream_is_ejected() -> TestResult {
    bounded_io(|| async {
        let engine = Engine::start(Script::HeadOnly).await;
        let healthy = MiniUpstream::start(Behaviour::Respond200).await;
        let shared = shared_for(&engine, &healthy)?;
        let entered_hold = Arc::new(tokio::sync::Notify::new());
        let signal = Arc::clone(&entered_hold);
        // Fires inside `Awaiting::prime`, after `race_head` has already returned the SSE head, so
        // the ejection is guaranteed to land in the header hold rather than racing the wait for the
        // head.
        PoolRef::of(&shared, 0).state().on_header_hold(move || {
            signal.notify_one();
        });
        let driver = async {
            entered_hold.notified().await;
            assert_eq!(engine.heads_sent(), 1, "the SSE head reached the proxy");
            eject_the_engine(&shared)
        };

        let (answer, ejected) = tokio::time::timeout(IO_TIMEOUT, async {
            tokio::join!(serve(&shared, streaming_post()), driver)
        })
        .await
        .map_err(|_elapsed| "the held request was not answered: it waits for its `ttft`")?;

        let (answer, ejected) = (answer?, ejected?);
        assert_terminated(&answer, &shared, &ejected, "holding the head")?;
        eventually("the engine's connection to be reset", || {
            engine.reset() == 1
        })
        .await;
        assert_eq!(engine.closed(), 0, "reset, not an orderly close");
        assert_eq!(healthy.accepted(), 0, "not retried by the proxy");
        Ok(())
    })
}

// `ProxyBody` past its first data chunk never listens. A stream that has started is still relayed
// to its end after its upstream is ejected, with nothing cut and nothing added.
#[test]
fn started_streams_survive_the_ejection_of_their_upstream() -> TestResult {
    bounded_io(|| async {
        let engine = Engine::start(Script::Stream).await;
        let healthy = MiniUpstream::start(Behaviour::Respond200).await;
        let shared = shared_for(&engine, &healthy)?;
        let target = Arc::clone(&PoolRef::of(&shared, 0).upstreams()[0]);
        let driver = async {
            eventually("the stream to start", || target.active_streams() == 1).await;
            // The stream made progress with its first chunk, so a failure counts only after 3 s of
            // silence: a fixed constant of the proxy, waited in real time.
            tokio::time::sleep(SILENCE).await;
            let ejected = eject_the_engine(&shared)?;
            // The wait for a notification that must not come: the stream is not touched.
            tokio::time::sleep(Duration::from_millis(200)).await;
            assert_eq!(engine.reset(), 0, "the engine's connection is not reset");
            assert_eq!(engine.closed(), 0, "nor closed");
            assert_eq!(target.active_streams(), 1, "the stream is still going on");
            engine.release();
            Ok::<_, Box<dyn std::error::Error>>(ejected)
        };

        let (answer, ejected) = tokio::time::timeout(IO_TIMEOUT + SILENCE, async {
            tokio::join!(serve(&shared, streaming_post()), driver)
        })
        .await
        .map_err(|_elapsed| "the stream did not end")?;

        let (answer, ejected) = (answer?, ejected?);
        let body = String::from_utf8_lossy(&answer.body);
        assert_eq!(answer.status, 200);
        assert!(body.contains("data: 1"), "the first chunk: {body:?}");
        assert!(body.contains("data: 2"), "the rest of the stream: {body:?}");
        assert!(
            !body.contains("error") && !body.contains("ejected"),
            "no error frame, nothing added: {body:?}"
        );
        assert_eq!(
            engine.finished(),
            1,
            "the engine ended its response on its own"
        );
        assert_eq!(engine.reset(), 0, "and the proxy never reset it");
        assert_eq!(engine.closed(), 0, "nor closed it");
        assert_eq!(shared.requests(Outcome::Completed), 1);
        assert_eq!(shared.requests(Outcome::UpstreamEjected), 0);
        // Not `Ejected` any more, and rightly so: the stream's second chunk is progress, which
        // restores an upstream that no connect failure put out. The ejection did happen:
        // `eject_the_engine` checked it, and counted once.
        assert_eq!(ejected.ejections(Reason::NoProgress), 1, "ejected once");
        assert_eq!(ejected.in_flight(), 0);
        assert_eq!(
            ejected.active_streams(),
            0,
            "the stream is given back at its end"
        );
        Ok(())
    })
}

// A `no_progress` ejection completed by a `5xx` response head takes the upstream out of rotation
// without moving `ejection_epoch`, so non-streaming requests already waiting for a response head
// from that upstream complete normally and restore it when their `200` body arrives.
#[test]
fn a_5xx_completed_ejection_lets_waiting_unary_requests_complete() -> TestResult {
    bounded_io(|| async {
        let engine = Engine::start(Script::UnaryAnd503).await;
        let healthy = MiniUpstream::start(Behaviour::Respond200).await;
        let shared = shared_for(&engine, &healthy)?;
        let pool = PoolRef::of(&shared, 0);
        let target = Arc::clone(&pool.upstreams()[0]);
        let peer = Arc::clone(&pool.upstreams()[1]);

        let driver = async {
            eventually("the waiting unary request to reach the engine", || {
                engine.requests() == 1
            })
            .await;
            assert_eq!(target.in_flight(), 1);

            // Two prior silent failures bring `silent` to 2; the third comes through the full
            // `serve` -> `stream::HeldBody::start` (`503` -> `Failure::ServerError`) path below.
            let mut prior = Vec::new();
            for _ in 0..2 {
                prior.push(
                    pool.try_pick_excluding(&peer)
                        .map_err(|error| format!("a slot on the engine: {error}"))?,
                );
            }
            for mut slot in prior {
                slot.record_failure(Failure::Broken);
            }
            assert_eq!(target.state(), State::Healthy, "two failures do not eject");

            // Keep `peer` busier than `target` (2 > 1) so the `503` request lands on `target`.
            let mut filler = Vec::new();
            for _ in 0..2 {
                filler.push(
                    pool.try_pick_excluding(&target)
                        .map_err(|error| format!("a filler slot on peer: {error}"))?,
                );
            }
            let third = serve(&shared, unary_post()).await?;
            assert_eq!(third.status, 503, "the third failure came from a real 503");
            assert_eq!(
                target.state(),
                State::Ejected,
                "ejected on the third failure"
            );
            assert_eq!(target.ejections(Reason::NoProgress), 1);
            assert!(
                !pool.state().fail_static(),
                "peer stays Healthy, so the pool remains in normal mode"
            );
            drop(filler);

            // New traffic now bypasses the ejected upstream and lands on `peer`, proving `target` is
            // out of rotation while giving the waiting request plenty of polls to stay alive.
            let bypassed = serve(&shared, unary_post()).await?;
            assert_eq!(bypassed.status, 200);
            assert_eq!(
                healthy.accepted(),
                1,
                "new traffic routed to the Healthy peer"
            );
            assert_eq!(engine.reset(), 0, "the waiting request was never reset");
            assert_eq!(engine.closed(), 0, "nor closed");
            assert_eq!(
                target.in_flight(),
                1,
                "the waiting unary request still holds its slot"
            );

            engine.release();
            Ok::<(), Box<dyn std::error::Error>>(())
        };

        let (answer, result) = tokio::time::timeout(IO_TIMEOUT, async {
            tokio::join!(serve(&shared, unary_post()), driver)
        })
        .await
        .map_err(|_elapsed| "the waiting unary request did not complete")?;

        result?;
        let answer = answer?;
        assert_eq!(answer.status, 200, "the waiting unary request completed");
        assert_eq!(answer.body, br#"{"ok":"done"}"#);
        assert_eq!(shared.requests(Outcome::UpstreamEjected), 0);
        assert_eq!(engine.reset(), 0);
        assert_eq!(engine.closed(), 0);
        assert_eq!(target.in_flight(), 0);
        assert_eq!(
            target.state(),
            State::Healthy,
            "completing its 200 response is progress and restores the upstream"
        );
        Ok(())
    })
}
