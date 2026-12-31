//! The state of one accepted connection, and the monitoring of its socket for the end.

use std::io;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use socket2::SockRef;
use tokio::io::Interest;
use tokio::net::TcpStream;
use tokio::sync::Notify;
use tokio::time::Instant;

use super::CloseHow;

pub(super) fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    // A poisoned lock only means another test task panicked; the data is still readable.
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Waits until `check` returns `Some`, re-running it after every wake-up of `notify`.
///
/// The `Notified` future is registered before `check` runs, so a notification sent in
/// between is not lost.
pub(super) async fn wait_state<T>(notify: &Notify, mut check: impl FnMut() -> Option<T>) -> T {
    loop {
        let notified = notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if let Some(value) = check() {
            return value;
        }
        notified.await;
    }
}

/// How a connection first ended, as seen by the mock.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FirstEnd {
    /// A read returned zero: the peer sent `FIN`.
    Eof,
    /// A read failed.
    Error(io::ErrorKind),
    /// The mock closed it with `Step::Close`.
    Local,
}

/// The first end of a connection and when the mock task saw it.
#[derive(Clone, Copy, Debug)]
pub struct Closed {
    /// Taken in the mock task at the instant the read returned, not at the test's wake-up.
    pub at: Instant,
    /// What the read saw.
    pub first: FirstEnd,
}

/// How a connection ended, evaluated at the moment of the question.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CloseKind {
    /// The peer sent `FIN` and nothing else happened afterwards.
    Fin,
    /// The peer reset: as the first end, or as a pending reset after a `FIN`.
    Reset,
    /// The mock closed it with `Step::Close`.
    Local,
    /// Still open.
    Open,
}

/// Snapshot of what the mock saw on one connection.
#[derive(Clone, Debug)]
pub struct ConnRecord {
    /// When the mock accepted the connection.
    pub accepted_at: Instant,
    /// Exact bytes of every head read by `ReadHead`, concatenated.
    pub request_head: Vec<u8>,
    /// Exact bytes of every body read by `ReadBody`, concatenated.
    pub request_body: Vec<u8>,
    /// Bytes received that no step consumed.
    pub trailing: Vec<u8>,
    /// First end, if any.
    pub closed: Option<Closed>,
    /// How the mock closed it, if it did.
    pub local_close: Option<CloseHow>,
    /// Steps that ran to completion.
    pub steps_completed: usize,
    /// Kind of the error that stopped the script on a write, if any.
    pub write_error: Option<io::ErrorKind>,
    /// Bytes the socket accepted from the mock's writes on this connection, heads included.
    pub bytes_emitted: usize,
    /// When the last write that the socket accepted (even in part) returned.
    pub last_write_at: Option<Instant>,
    /// `SO_SNDBUF` of the accepted socket as the kernel reported it right after
    /// [`MockBuilder::send_buffer`](super::MockBuilder::send_buffer) set it; `None` when the
    /// builder did not set one.
    pub send_buffer: Option<usize>,
}

#[derive(Default)]
pub(super) struct ConnState {
    pub(super) inbox: Vec<u8>,
    pub(super) request_head: Vec<u8>,
    pub(super) request_body: Vec<u8>,
    pub(super) closed: Option<Closed>,
    pub(super) local: Option<CloseHow>,
    pub(super) late_error: Option<io::ErrorKind>,
    pub(super) steps_completed: usize,
    pub(super) write_error: Option<io::ErrorKind>,
    bytes_emitted: usize,
    last_write_at: Option<Instant>,
}

pub(super) struct ConnShared {
    accepted_at: Instant,
    send_buffer: Option<usize>,
    /// Dropped by the connection task on a local close, so that the socket really closes.
    pub(super) stream: Mutex<Option<Arc<TcpStream>>>,
    pub(super) state: Mutex<ConnState>,
    changed: Notify,
    pub(super) never_read: AtomicBool,
    pub(super) wake_monitor: Notify,
}

impl ConnShared {
    pub(super) fn new(stream: Arc<TcpStream>, send_buffer: Option<usize>) -> Self {
        Self {
            accepted_at: Instant::now(),
            send_buffer,
            stream: Mutex::new(Some(stream)),
            state: Mutex::new(ConnState::default()),
            changed: Notify::new(),
            never_read: AtomicBool::new(false),
            wake_monitor: Notify::new(),
        }
    }

    pub(super) fn update<T>(&self, change: impl FnOnce(&mut ConnState) -> T) -> T {
        let value = change(&mut lock(&self.state));
        self.changed.notify_waiters();
        value
    }

    pub(super) async fn wait<T>(&self, mut check: impl FnMut(&mut ConnState) -> Option<T>) -> T {
        wait_state(&self.changed, || check(&mut lock(&self.state))).await
    }

    fn record_end(&self, at: Instant, first: FirstEnd) {
        self.update(|state| {
            state.closed.get_or_insert(Closed { at, first });
        });
    }

    pub(super) fn open_stream(&self) -> Option<Arc<TcpStream>> {
        lock(&self.stream).clone()
    }

    fn is_closed_locally(&self) -> bool {
        lock(&self.state).local.is_some()
    }

    pub(super) fn record(&self) -> ConnRecord {
        let state = lock(&self.state);
        ConnRecord {
            accepted_at: self.accepted_at,
            request_head: state.request_head.clone(),
            request_body: state.request_body.clone(),
            trailing: state.inbox.clone(),
            closed: state.closed,
            local_close: state.local,
            steps_completed: state.steps_completed,
            write_error: state.write_error,
            bytes_emitted: state.bytes_emitted,
            last_write_at: state.last_write_at,
            send_buffer: self.send_buffer,
        }
    }

    /// Records `n` bytes accepted by the socket, without waking anyone: no step waits on it.
    pub(super) fn note_written(&self, n: usize) {
        let mut state = lock(&self.state);
        state.bytes_emitted += n;
        state.last_write_at = Some(Instant::now());
    }
}

/// Looks for a reset on a socket whose peer already sent `FIN`.
pub(super) fn pending_reset(conn: &ConnShared) -> bool {
    if lock(&conn.state).late_error.is_some() {
        return true;
    }
    let Some(stream) = conn.open_stream() else {
        return false;
    };
    let pending = match SockRef::from(&*stream).take_error() {
        Ok(Some(err)) => Some(err.kind()),
        Ok(None) | Err(_) => match stream.try_read(&mut [0_u8; 1]) {
            Err(err) if err.kind() != io::ErrorKind::WouldBlock => Some(err.kind()),
            Ok(_) | Err(_) => None,
        },
    };
    if let Some(kind) = pending {
        conn.update(|state| state.late_error = Some(kind));
    }
    pending.is_some()
}

/// Reads the socket beside the script and appends every byte to the inbox, where the steps
/// consume it; nothing is dropped here.
///
/// Runs until it sees the end, so a close is noticed even while the script is blocked.
pub(super) async fn monitor(conn: &ConnShared, stream: &TcpStream) {
    let mut buf = vec![0_u8; 16 * 1024];
    loop {
        if conn.is_closed_locally() {
            return;
        }
        if conn.never_read.load(Ordering::Acquire) {
            passive_monitor(conn, stream).await;
            return;
        }
        tokio::select! {
            () = conn.wake_monitor.notified() => {}
            ready = stream.readable() => {
                if let Err(err) = ready {
                    conn.record_end(Instant::now(), FirstEnd::Error(err.kind()));
                    break;
                }
                match stream.try_read(&mut buf) {
                    Ok(0) => {
                        conn.record_end(Instant::now(), FirstEnd::Eof);
                        break;
                    }
                    Ok(n) => conn.update(|state| state.inbox.extend_from_slice(&buf[..n])),
                    Err(err) if err.kind() == io::ErrorKind::WouldBlock => {}
                    Err(err) => {
                        conn.record_end(Instant::now(), FirstEnd::Error(err.kind()));
                        break;
                    }
                }
            }
        }
    }
    watch_late_error(conn, stream).await;
}

/// After `NeverRead`: detects the close without consuming a byte.
///
/// Cannot tell a `FIN` from a reset by itself; `close_kind` does that from the socket error.
async fn passive_monitor(conn: &ConnShared, stream: &TcpStream) {
    loop {
        match stream.ready(Interest::READABLE).await {
            Ok(ready) if ready.is_read_closed() || ready.is_error() => {
                conn.record_end(Instant::now(), FirstEnd::Eof);
                break;
            }
            Ok(_) => {
                // Unread data is waiting. Clearing the readiness (a would-block result does
                // that) makes the next wake-up a new event: the end of the connection.
                let _ = stream.try_io(Interest::READABLE, || {
                    Err::<(), _>(io::ErrorKind::WouldBlock.into())
                });
            }
            Err(err) => {
                conn.record_end(Instant::now(), FirstEnd::Error(err.kind()));
                break;
            }
        }
    }
    watch_late_error(conn, stream).await;
}

/// After the end is recorded, keeps the socket alive and records a reset that follows it.
///
/// Waits for the error readiness once; `Mock::close_kind` also checks synchronously, so a
/// platform that never raises that event only loses the early wake-up.
async fn watch_late_error(conn: &ConnShared, stream: &TcpStream) {
    if stream.ready(Interest::ERROR).await.is_ok() {
        pending_reset_on(conn, stream);
    }
    // The task must outlive the end: dropping the socket would erase the pending error.
    std::future::pending::<()>().await;
}

fn pending_reset_on(conn: &ConnShared, stream: &TcpStream) {
    if let Ok(Some(err)) = SockRef::from(stream).take_error() {
        conn.update(|state| state.late_error = Some(err.kind()));
    }
}
