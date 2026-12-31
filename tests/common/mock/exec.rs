//! Script execution: runs the steps of a connection in order, with the writers and pacers.

use std::io;
use std::net::Shutdown;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use socket2::SockRef;
use tokio::net::TcpStream;
use tokio::time::{Instant, Interval, MissedTickBehavior, interval};

use super::super::{PATTERN_PERIOD, encode_chunk, pattern};
use super::codec::{read_body, read_head, reason};
use super::conn::{ConnShared, lock};
use super::{CloseHow, Closed, FirstEnd, MockShared, Step};

/// Payload of a single SSE comment ping chunk, shared by `Step::Ping` and `Step::EmitPings`.
const PING_CHUNK: &[u8] = b": ping\n\n";

pub(super) enum ScriptEnd {
    PeerClosed,
    Malformed,
    Write(io::ErrorKind),
}

/// Runs `steps`; false when the connection ended or failed before the last of them.
pub(super) async fn run_script(
    conn: &ConnShared,
    stream: &Arc<TcpStream>,
    steps: Vec<Step>,
    shared: &MockShared,
) -> bool {
    let mut last_head = Vec::new();
    for step in steps {
        let closes = matches!(step, Step::Close(_));
        match run_step(conn, stream, step, &mut last_head, shared).await {
            Ok(()) => conn.update(|state| state.steps_completed += 1),
            Err(ScriptEnd::Write(kind)) => {
                conn.update(|state| state.write_error = Some(kind));
                return false;
            }
            Err(ScriptEnd::PeerClosed | ScriptEnd::Malformed) => return false,
        }
        if closes {
            return true;
        }
    }
    true
}

async fn run_step(
    conn: &ConnShared,
    stream: &TcpStream,
    step: Step,
    last_head: &mut Vec<u8>,
    shared: &MockShared,
) -> Result<(), ScriptEnd> {
    match step {
        Step::ReadHead => {
            let head = read_head(conn).await?;
            last_head.clone_from(&head);
            conn.update(|state| state.request_head.extend_from_slice(&head));
            Ok(())
        }
        Step::ReadBody(len) => {
            let body = read_body(conn, len, last_head).await?;
            conn.update(|state| state.request_body.extend_from_slice(&body));
            Ok(())
        }
        Step::Head { status, headers } => {
            let mut out = format!("HTTP/1.1 {status} {}\r\n", reason(status));
            for (name, value) in &headers {
                out.extend([name, ": ", value, "\r\n"]);
            }
            out.push_str("\r\n");
            write_all(conn, stream, out.as_bytes()).await
        }
        Step::SseHead => {
            let head = "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream; charset=utf-8\r\n\
                        transfer-encoding: chunked\r\n\r\n";
            write_all(conn, stream, head.as_bytes()).await
        }
        Step::Body(bytes) | Step::Raw(bytes) => write_all(conn, stream, &bytes).await,
        Step::Chunk(data) => write_chunk(conn, stream, &data, shared).await,
        Step::EndChunks => write_all(conn, stream, b"0\r\n\r\n").await,
        Step::Ping => write_chunk(conn, stream, PING_CHUNK, shared).await,
        Step::WaitFor(notify) => {
            notify.notified().await;
            Ok(())
        }
        Step::Hold => {
            conn.wait(|state| state.closed.map(|_| ())).await;
            Ok(())
        }
        Step::NeverRead => {
            conn.never_read.store(true, Ordering::Release);
            conn.wake_monitor.notify_one();
            Ok(())
        }
        Step::Close(how) => {
            close_locally(conn, stream, how);
            Ok(())
        }
        Step::Emit {
            total,
            chunk,
            per_second,
        } => emit(conn, stream, total, chunk, per_second, shared).await,
        Step::EmitRaw {
            total,
            chunk,
            per_second,
        } => emit_raw(conn, stream, total, chunk, per_second).await,
        Step::EmitPings { count, interval } => {
            let chunks = std::iter::repeat_n(PING_CHUNK, count);
            emit_paced(conn, stream, chunks, interval, shared).await
        }
    }
}

fn close_locally(conn: &ConnShared, stream: &TcpStream, how: CloseHow) {
    let socket = SockRef::from(stream);
    // Best effort: on a socket the peer already reset these fail, and the close still happens.
    let _ = match how {
        CloseHow::Fin => socket.shutdown(Shutdown::Write),
        CloseHow::Reset => socket.set_linger(Some(Duration::ZERO)),
    };
    // Releasing the shared handle lets the fd close when this task ends.
    lock(&conn.stream).take();
    conn.update(|state| {
        state.local = Some(how);
        state.closed.get_or_insert(Closed {
            at: Instant::now(),
            first: FirstEnd::Local,
        });
    });
    conn.wake_monitor.notify_one();
}

async fn write_all(
    conn: &ConnShared,
    stream: &TcpStream,
    mut data: &[u8],
) -> Result<(), ScriptEnd> {
    while !data.is_empty() {
        stream
            .writable()
            .await
            .map_err(|err| ScriptEnd::Write(err.kind()))?;
        match stream.try_write(data) {
            Ok(n) => {
                conn.note_written(n);
                data = &data[n..];
            }
            Err(err) if err.kind() == io::ErrorKind::WouldBlock => {}
            Err(err) => return Err(ScriptEnd::Write(err.kind())),
        }
    }
    Ok(())
}

async fn write_chunk(
    conn: &ConnShared,
    stream: &TcpStream,
    data: &[u8],
    shared: &MockShared,
) -> Result<(), ScriptEnd> {
    write_all(conn, stream, &encode_chunk(data)).await?;
    shared.chunks_emitted.fetch_add(1, Ordering::Relaxed);
    Ok(())
}

/// The pacer of the emitting steps: the first tick is immediate, and a late tick delays the
/// next ones instead of bursting.
fn delayed_ticker(period: Duration) -> Interval {
    let mut ticker = interval(period);
    ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
    ticker
}

/// Waits for the next tick of a paced step, if it is paced, and fails once the connection has
/// ended, so that an emitting step writes nothing after the close.
async fn next_write(conn: &ConnShared, ticker: Option<&mut Interval>) -> Result<(), ScriptEnd> {
    if let Some(ticker) = ticker {
        tokio::select! {
            _ = ticker.tick() => {}
            () = conn.wait(|state| state.closed.map(|_| ())) => {}
        }
    }
    // Checked after the wait: `select!` may pick the tick when the close is ready too, and an
    // unpaced step does not wait at all.
    if lock(&conn.state).closed.is_some() {
        return Err(ScriptEnd::PeerClosed);
    }
    Ok(())
}

async fn emit(
    conn: &ConnShared,
    stream: &TcpStream,
    total: usize,
    chunk: usize,
    per_second: u32,
    shared: &MockShared,
) -> Result<(), ScriptEnd> {
    assert!(chunk > 0, "Step::Emit needs a chunk size above zero");
    let mut ticker = (per_second > 0)
        .then(|| delayed_ticker(Duration::from_secs_f64(1.0 / f64::from(per_second))));
    let mut remaining = total;
    while remaining > 0 {
        next_write(conn, ticker.as_mut()).await?;
        let len = remaining.min(chunk);
        write_chunk(conn, stream, &vec![b'x'; len], shared).await?;
        remaining -= len;
    }
    Ok(())
}

async fn emit_paced(
    conn: &ConnShared,
    stream: &TcpStream,
    chunks: impl IntoIterator<Item = &[u8]>,
    period: Duration,
    shared: &MockShared,
) -> Result<(), ScriptEnd> {
    let mut ticker = (!period.is_zero()).then(|| delayed_ticker(period));
    for chunk in chunks {
        next_write(conn, ticker.as_mut()).await?;
        write_chunk(conn, stream, chunk, shared).await?;
    }
    Ok(())
}

async fn emit_raw(
    conn: &ConnShared,
    stream: &TcpStream,
    total: usize,
    chunk: usize,
    per_second: u32,
) -> Result<(), ScriptEnd> {
    assert!(chunk > 0, "Step::EmitRaw needs a chunk size above zero");
    // A pattern period longer than one write, so that a write starting at any offset is one
    // contiguous slice of it.
    let source = pattern(0, chunk + PATTERN_PERIOD);
    let mut ticker = (per_second > 0)
        .then(|| delayed_ticker(Duration::from_secs_f64(1.0 / f64::from(per_second))));
    let mut offset = 0;
    while offset < total {
        next_write(conn, ticker.as_mut()).await?;
        let len = (total - offset).min(chunk);
        let start = offset % PATTERN_PERIOD;
        write_all(conn, stream, &source[start..start + len]).await?;
        offset += len;
    }
    Ok(())
}
