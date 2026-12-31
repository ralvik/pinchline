//! The engine and client processes: what they do and the line protocol that drives them.
//!
//! A command is one line on stdin, a reply one line on stdout that starts with [`PREFIX`]. The end
//! of stdin ends the process, so none outlives the test that started it.

use std::io::{BufRead as _, Write as _};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use tokio::sync::{Notify, Semaphore, mpsc};
use tokio::task::JoinSet;
use tokio::time::{MissedTickBehavior, interval, timeout};

use crate::common::{Mock, RawClient, Step, TestResult, chat_request, read_then};

/// Which of the two processes this is; unset in the test process.
pub const ROLE_ENV: &str = "PINCHLINE_SOAK_ROLE";
pub const KIND_ENV: &str = "PINCHLINE_SOAK_KIND";
/// Chunks per second of a healthy stream, for an engine.
pub const RATE_ENV: &str = "PINCHLINE_SOAK_CHUNK_RATE";
/// Address of the proxy, for the clients.
pub const ADDR_ENV: &str = "PINCHLINE_SOAK_ADDR";
/// Streams to open, for the clients.
pub const COUNT_ENV: &str = "PINCHLINE_SOAK_COUNT";

/// Marks a reply, which shares stdout with the lines of the test harness.
pub const PREFIX: &str = "SOAK ";

/// Payload of one chunk of a healthy stream, about the size of one token event.
pub const HEALTHY_CHUNK: usize = 200;
/// Bytes of one write towards a stalled client.
///
/// Large, so that the buffers fill at once.
const STALLED_CHUNK: usize = 16 * 1024;
/// The size line of the chunk a stalled stream never finishes.
///
/// Inside one huge chunk the frames of the proxy follow the size of its read buffer, not that of
/// the engine's writes.
const ENDLESS_CHUNK: &[u8] = b"ffffffff\r\n";
/// Data bytes announced by [`ENDLESS_CHUNK`].
const ENDLESS_CHUNK_BYTES: usize = 0xffff_ffff;
/// The event that opens a stalled stream before its engine floods it.
const FIRST_EVENT: &[u8] = b"data: {\"n\":1}\n\n";
/// `SO_RCVBUF` of a stalled client and `SO_SNDBUF` of its engine.
///
/// Both ends of the load generator share the kernel's TCP memory with the proxy, so they are kept
/// small; what the proxy's own sockets hold does not depend on them.
const LOAD_BUFFER: u32 = 32 * 1024;
/// Streams being opened at once.
///
/// Well under the listen backlogs, so that no `SYN` is dropped.
const OPENING: usize = 128;
/// Bound on opening one stream, and on any one read of an open one.
const STREAM_LIMIT: Duration = Duration::from_mins(1);

/// What the streams of a run do.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    /// The engine sends at a steady rate and the client reads everything.
    Healthy,
    /// The client stops reading after the first event and the engine floods.
    Stalled,
}

impl Kind {
    pub fn name(self) -> &'static str {
        match self {
            Self::Healthy => "healthy",
            Self::Stalled => "stalled",
        }
    }

    fn parse(name: &str) -> TestResult<Self> {
        match name {
            "healthy" => Ok(Self::Healthy),
            "stalled" => Ok(Self::Stalled),
            other => Err(format!("unknown kind `{other}`").into()),
        }
    }
}

/// Runs the role named in the environment; returns at once when there is none.
pub fn run_child() -> TestResult {
    let Ok(role) = std::env::var(ROLE_ENV) else {
        return Ok(());
    };
    let kind = Kind::parse(&std::env::var(KIND_ENV)?)?;
    pinchline::server::raise_nofile(u64::MAX)?;
    // The harness may have left its own line open.
    println!();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    match role.as_str() {
        "engine" => {
            let rate = std::env::var(RATE_ENV)?.parse()?;
            runtime.block_on(engine(kind, rate))
        }
        "clients" => {
            let addr = std::env::var(ADDR_ENV)?.parse()?;
            let count = std::env::var(COUNT_ENV)?.parse()?;
            runtime.block_on(clients(kind, addr, count))
        }
        other => Err(format!("unknown role `{other}`").into()),
    }
}

/// The lines of stdin; the process ends when they do.
fn commands() -> mpsc::Receiver<String> {
    let (sender, receiver) = mpsc::channel(4);
    std::thread::spawn(move || {
        for line in std::io::stdin().lock().lines() {
            let Ok(line) = line else { break };
            if sender.blocking_send(line).is_err() {
                break;
            }
        }
        std::process::exit(0);
    });
    receiver
}

fn reply(text: &str) -> TestResult {
    let mut out = std::io::stdout().lock();
    writeln!(out, "{PREFIX}{text}")?;
    Ok(out.flush()?)
}

async fn engine(kind: Kind, rate: u32) -> TestResult {
    let gate = Arc::new(Notify::new());
    let mut builder = Mock::builder();
    let steps = match kind {
        Kind::Healthy => read_then(vec![
            Step::SseHead,
            Step::Emit {
                total: usize::MAX,
                chunk: HEALTHY_CHUNK,
                per_second: rate,
            },
            Step::Hold,
        ]),
        Kind::Stalled => {
            builder = builder.send_buffer(LOAD_BUFFER);
            read_then(vec![
                Step::SseHead,
                Step::Chunk(FIRST_EVENT.to_vec()),
                Step::WaitFor(Arc::clone(&gate)),
                Step::Raw(ENDLESS_CHUNK.to_vec()),
                Step::EmitRaw {
                    total: ENDLESS_CHUNK_BYTES,
                    chunk: STALLED_CHUNK,
                    per_second: 0,
                },
                Step::Hold,
            ])
        }
    };
    let mock = builder.start(move |_| steps.clone());

    let mut commands = commands();
    reply(&format!("listening {}", mock.addr()))?;
    let mut notifier = JoinSet::new();
    while let Some(command) = commands.recv().await {
        match command.as_str() {
            "stats" => reply(&format!(
                "stats {} {}",
                mock.open_connections(),
                mock.bytes_emitted()
            ))?,
            "go" => {
                let gate = Arc::clone(&gate);
                notifier.spawn(async move {
                    // A notification reaches only who is already waiting, so it is repeated.
                    let mut ticker = interval(Duration::from_millis(100));
                    ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
                    loop {
                        ticker.tick().await;
                        gate.notify_waiters();
                    }
                });
                reply("going")?;
            }
            // Ends the notifications, so that a stream opened later waits for the next `go`.
            "halt" => {
                notifier.shutdown().await;
                reply("halted")?;
            }
            other => return Err(format!("unknown engine command `{other}`").into()),
        }
    }
    Ok(())
}

/// What the clients saw, one counter of received payload bytes per stream.
struct Fleet {
    received: Vec<AtomicU64>,
    open: AtomicUsize,
    failed: AtomicUsize,
    cut: AtomicUsize,
    first_error: Mutex<Option<String>>,
}

impl Fleet {
    fn note(&self, counter: &AtomicUsize, error: String) {
        counter.fetch_add(1, Ordering::Relaxed);
        self.first_error
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get_or_insert(error);
    }
}

async fn open_stream(kind: Kind, addr: SocketAddr) -> Result<RawClient, String> {
    let fail = |step: &str, error: std::io::Error| format!("{step}: {error}");
    let mut client = match kind {
        Kind::Healthy => RawClient::connect(addr).await,
        Kind::Stalled => RawClient::connect_with_recv_buffer(addr, LOAD_BUFFER).await,
    }
    .map_err(|error| fail("connect", error))?;
    client.set_timeout(STREAM_LIMIT);
    client
        .send(&chat_request(true))
        .await
        .map_err(|error| fail("send", error))?;
    let head = client
        .read_head()
        .await
        .map_err(|error| fail("head", error))?;
    if head.status != 200 {
        return Err(format!("status {}", head.status));
    }
    match client.read_chunk().await {
        Ok(Some(_)) => Ok(client),
        Ok(None) => Err("the stream ended before its first chunk".to_owned()),
        Err(error) => Err(fail("first chunk", error)),
    }
}

async fn one_stream(
    kind: Kind,
    addr: SocketAddr,
    index: usize,
    opening: Arc<Semaphore>,
    fleet: Arc<Fleet>,
) {
    let permit = opening
        .acquire()
        .await
        .expect("the opening semaphore is never closed");
    let mut client = match timeout(STREAM_LIMIT, open_stream(kind, addr)).await {
        Ok(Ok(client)) => client,
        Ok(Err(error)) => return fleet.note(&fleet.failed, error),
        Err(_late) => return fleet.note(&fleet.failed, "not open in time".to_owned()),
    };
    drop(permit);
    fleet.open.fetch_add(1, Ordering::Relaxed);
    if kind == Kind::Stalled {
        // Holds the socket, unread, until the task is aborted.
        std::future::pending::<()>().await;
    }
    loop {
        match client.read_chunk().await {
            Ok(Some(data)) => {
                let bytes = u64::try_from(data.len()).expect("a chunk length fits in u64");
                fleet.received[index].fetch_add(bytes, Ordering::Relaxed);
            }
            Ok(None) => return fleet.note(&fleet.cut, "the stream ended".to_owned()),
            Err(error) => return fleet.note(&fleet.cut, error.to_string()),
        }
    }
}

async fn clients(kind: Kind, addr: SocketAddr, count: usize) -> TestResult {
    let fleet = Arc::new(Fleet {
        received: (0..count).map(|_| AtomicU64::new(0)).collect(),
        open: AtomicUsize::new(0),
        failed: AtomicUsize::new(0),
        cut: AtomicUsize::new(0),
        first_error: Mutex::new(None),
    });
    let opening = Arc::new(Semaphore::new(OPENING));
    let mut streams = JoinSet::new();
    for index in 0..count {
        streams.spawn(one_stream(
            kind,
            addr,
            index,
            Arc::clone(&opening),
            Arc::clone(&fleet),
        ));
    }

    let mut commands = commands();
    let mut mark = vec![0_u64; count];
    reply("started")?;
    while let Some(command) = commands.recv().await {
        match command.as_str() {
            "mark" => {
                for (seen, received) in mark.iter_mut().zip(&fleet.received) {
                    *seen = received.load(Ordering::Relaxed);
                }
                reply("marked")?;
            }
            // open, failed, cut, the fewest bytes any stream received since the mark, the bytes
            // of all since the mark, then the first error.
            "stats" => {
                let mut least = u64::MAX;
                let mut since = 0_u64;
                for (seen, received) in mark.iter().zip(&fleet.received) {
                    let new = received.load(Ordering::Relaxed) - seen;
                    least = least.min(new);
                    since += new;
                }
                let error = fleet
                    .first_error
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .clone()
                    .unwrap_or_default();
                reply(&format!(
                    "stats {} {} {} {least} {since} {error}",
                    fleet.open.load(Ordering::Relaxed),
                    fleet.failed.load(Ordering::Relaxed),
                    fleet.cut.load(Ordering::Relaxed),
                ))?;
            }
            "leave" => {
                streams.shutdown().await;
                reply("left")?;
            }
            other => return Err(format!("unknown client command `{other}`").into()),
        }
    }
    Ok(())
}
