//! The mock engine: a scriptable upstream on a raw `TcpListener` that records each connection
//! and can stop reading, write half a line, reset, and tell a `FIN` from a reset afterwards.

mod codec;
mod conn;
mod exec;
mod script;

use std::io;
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use socket2::SockRef;
use tokio::net::{TcpListener, TcpSocket, TcpStream};
use tokio::sync::Notify;
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::{error::Elapsed, timeout};

use conn::{ConnShared, lock, monitor, pending_reset, wait_state};
use exec::run_script;

pub use conn::{CloseKind, Closed, ConnRecord, FirstEnd};
#[allow(
    unused_imports,
    reason = "each integration test crate uses a different subset of the re-exports"
)]
pub use script::{BodyLen, CloseHow, Request, Step, read_request, read_then};

/// How long `Mock::close_kind` waits for a reset that may still be in flight after an EOF.
const RESET_SETTLE: Duration = Duration::from_millis(250);

/// Chooses the script of a connection from the request it has read.
type Chooser = Arc<dyn Fn(usize, &Request) -> Vec<Step> + Send + Sync>;

/// How a mock decides what a connection does.
enum Script {
    /// From the connection index alone, before anything is read.
    PerConnection(Box<dyn Fn(usize) -> Vec<Step> + Send + Sync>),
    /// From the connection index and the request, read first (`read_request`).
    PerRequest(Chooser),
}

/// What an accepted connection runs.
enum Work {
    Steps(Vec<Step>),
    ByRequest(usize, Chooser),
}

struct MockShared {
    conns: Mutex<Vec<Arc<ConnShared>>>,
    accepted: Notify,
    chunks_emitted: AtomicUsize,
}

impl MockShared {
    fn conn(&self, idx: usize) -> Option<Arc<ConnShared>> {
        lock(&self.conns).get(idx).cloned()
    }

    async fn wait_conn(&self, idx: usize) -> Arc<ConnShared> {
        wait_state(&self.accepted, || self.conn(idx)).await
    }
}

/// Options of a [`Mock`].
#[derive(Clone, Copy, Debug, Default)]
pub struct MockBuilder {
    recv_buffer: Option<u32>,
    send_buffer: Option<u32>,
    bind: Option<SocketAddr>,
}

impl MockBuilder {
    /// Sets `SO_RCVBUF` on the listener before it listens; accepted sockets inherit it.
    pub fn recv_buffer(mut self, bytes: u32) -> Self {
        self.recv_buffer = Some(bytes);
        self
    }

    /// Sets `SO_SNDBUF` on every accepted socket, before its script runs.
    ///
    /// The value the kernel then reports is in [`ConnRecord::send_buffer`]; Linux doubles the
    /// request, so compare with `>=`.
    pub fn send_buffer(mut self, bytes: u32) -> Self {
        self.send_buffer = Some(bytes);
        self
    }

    /// Binds `addr` instead of `127.0.0.1:0` (for example `[::1]:0`).
    pub fn bind_to(mut self, addr: SocketAddr) -> Self {
        self.bind = Some(addr);
        self
    }

    /// Binds `127.0.0.1:0` and starts accepting. `script` receives the connection index.
    pub fn start<F>(self, script: F) -> Mock
    where
        F: Fn(usize) -> Vec<Step> + Send + Sync + 'static,
    {
        self.try_start(script)
            .expect("the mock listener binds a loopback port")
    }

    /// Like [`MockBuilder::start`], but a socket that cannot be created or bound is an error.
    pub fn try_start<F>(self, script: F) -> io::Result<Mock>
    where
        F: Fn(usize) -> Vec<Step> + Send + Sync + 'static,
    {
        self.listen(Script::PerConnection(Box::new(script)))
    }

    /// Binds `127.0.0.1:0` and starts accepting. Each connection first reads a whole request
    /// (head and `content-length` body, recorded as by `read_request`), then runs the steps
    /// `script` returns for its index and that request.
    ///
    /// For an engine whose answer depends on what it is asked, such as a zombie that answers
    /// `GET /health` and stays silent on a generation request. The script has no `ReadHead` of
    /// its own to add: a second read would wait for a request that does not come.
    pub fn start_by_request<F>(self, script: F) -> Mock
    where
        F: Fn(usize, &Request) -> Vec<Step> + Send + Sync + 'static,
    {
        self.listen(Script::PerRequest(Arc::new(script)))
            .expect("the mock listener binds a loopback port")
    }

    fn listen(self, script: Script) -> io::Result<Mock> {
        let bind = self
            .bind
            .unwrap_or_else(|| SocketAddr::from((Ipv4Addr::LOCALHOST, 0)));
        let socket = if bind.is_ipv4() {
            TcpSocket::new_v4()?
        } else {
            TcpSocket::new_v6()?
        };
        if let Some(bytes) = self.recv_buffer {
            socket.set_recv_buffer_size(bytes)?;
        }
        socket.bind(bind)?;
        let listener = socket.listen(1024)?;
        let addr = listener
            .local_addr()
            .expect("a bound listener has a local address");
        let shared = Arc::new(MockShared {
            conns: Mutex::new(Vec::new()),
            accepted: Notify::new(),
            chunks_emitted: AtomicUsize::new(0),
        });
        let accept_task = tokio::spawn(accept_loop(
            listener,
            script,
            Arc::clone(&shared),
            self.send_buffer,
        ));
        Ok(Mock {
            addr,
            shared,
            accept_task,
        })
    }
}

/// A scriptable engine on a raw listener. Dropping it closes everything it opened.
#[derive(Debug)]
pub struct Mock {
    addr: SocketAddr,
    shared: Arc<MockShared>,
    accept_task: JoinHandle<()>,
}

impl std::fmt::Debug for MockShared {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MockShared").finish_non_exhaustive()
    }
}

impl Drop for Mock {
    fn drop(&mut self) {
        // Aborting the accept task drops its `JoinSet`, which aborts every connection task.
        self.accept_task.abort();
    }
}

impl Mock {
    /// Mock with default options; see [`MockBuilder::start`].
    pub fn start<F>(script: F) -> Mock
    where
        F: Fn(usize) -> Vec<Step> + Send + Sync + 'static,
    {
        Self::builder().start(script)
    }

    /// Mock with default options that chooses its script from the request; see
    /// [`MockBuilder::start_by_request`].
    pub fn start_by_request<F>(script: F) -> Mock
    where
        F: Fn(usize, &Request) -> Vec<Step> + Send + Sync + 'static,
    {
        Self::builder().start_by_request(script)
    }

    /// Options for a mock.
    pub fn builder() -> MockBuilder {
        MockBuilder::default()
    }

    /// Address of the listener.
    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    /// Snapshot of every accepted connection, in accept order.
    pub fn connections(&self) -> Vec<ConnRecord> {
        lock(&self.shared.conns)
            .iter()
            .map(|conn| conn.record())
            .collect()
    }

    /// Connections with no first end yet (neither the peer's nor the mock's).
    pub fn open_connections(&self) -> usize {
        self.connections()
            .iter()
            .filter(|record| record.closed.is_none())
            .count()
    }

    /// HTTP chunks written so far by `Chunk`, `Ping`, `Emit` and `EmitPings`.
    pub fn chunks_emitted(&self) -> usize {
        self.shared.chunks_emitted.load(Ordering::Relaxed)
    }

    /// Bytes the sockets accepted from the mock's writes so far, over every connection.
    pub fn bytes_emitted(&self) -> usize {
        self.connections()
            .iter()
            .map(|record| record.bytes_emitted)
            .sum()
    }

    /// Waits until at least `count` connections have been accepted.
    ///
    /// # Errors
    /// `Elapsed` when they have not arrived within `limit`.
    pub async fn wait_accepted(&self, count: usize, limit: Duration) -> Result<(), Elapsed> {
        timeout(
            limit,
            wait_state(&self.shared.accepted, || {
                (lock(&self.shared.conns).len() >= count).then_some(())
            }),
        )
        .await
    }

    /// Waits for the first end of connection `idx` (accepted or not yet).
    ///
    /// `Closed::at` was taken in the mock task when the read returned, so a measurement
    /// "the upstream closed within 50 ms" does not include the test's own scheduling.
    ///
    /// # Errors
    /// `Elapsed` when the connection has no first end within `limit`.
    pub async fn wait_closed(&self, idx: usize, limit: Duration) -> Result<Closed, Elapsed> {
        timeout(limit, async {
            let conn = self.shared.wait_conn(idx).await;
            conn.wait(|state| state.closed).await
        })
        .await
    }

    /// `SO_RCVBUF` of the accepted socket `idx`, as the kernel reports it.
    ///
    /// # Errors
    /// The connection is unknown, already closed locally, or the option cannot be read.
    pub fn accepted_recv_buffer(&self, idx: usize) -> io::Result<usize> {
        let stream = self
            .shared
            .conn(idx)
            .and_then(|conn| conn.open_stream())
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "no open connection"))?;
        SockRef::from(&*stream).recv_buffer_size()
    }

    /// `SO_SNDBUF` of the accepted socket `idx`, as the kernel reports it now.
    ///
    /// # Errors
    /// The connection is unknown, already closed locally, or the option cannot be read.
    pub fn accepted_send_buffer(&self, idx: usize) -> io::Result<usize> {
        let stream = self
            .shared
            .conn(idx)
            .and_then(|conn| conn.open_stream())
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "no open connection"))?;
        SockRef::from(&*stream).send_buffer_size()
    }

    /// How connection `idx` ended, evaluated now.
    ///
    /// Call it when the exchange is already over at the other end: for a proxy test, when the
    /// whole response has reached the client. That matters because hyper's client sends its own
    /// `FIN` as soon as a `Connection: close` response is complete, and an unmarked drop of the
    /// upstream socket then produces a reset right after that `FIN`. A first read of zero would
    /// call that `Fin`; here an EOF is `Fin` only if no reset is pending on the socket.
    ///
    /// A reset is reported once, to whichever call on the socket comes first. When the script was
    /// writing as the reset arrived, its write can take the `ECONNRESET` and the monitor's read
    /// then sees a plain EOF, so after an EOF a script stopped by a `ConnectionReset` write error
    /// is `Reset`. A `BrokenPipe` write error is not taken as proof. Once the peer's `FIN` is in,
    /// Linux reports a reset as `EPIPE`, whether the peer chose it or its kernel sent it only
    /// because the mock kept writing after an orderly close: counting the error would call that
    /// close `Reset`, and a test would pass although the proxy closed with `FIN`.
    ///
    /// After an EOF the method then checks the pending socket error and a probe read, and if
    /// neither shows a reset it waits for the monitor's error event for up to `RESET_SETTLE` before
    /// answering `Fin`. The wait ends at once on the event; it is never a fixed sleep, but a clean
    /// `FIN` does cost the full `RESET_SETTLE`. Linux reports a pending reset after a `FIN` as
    /// `EPIPE`, other systems as a connection reset; all of them count.
    ///
    /// A pending error does not say who caused the reset either. It is trusted on a condition the
    /// caller provides: if no byte of the mock reaches the peer after its close, the mock cannot
    /// have drawn the reset, so it is the peer's own. A script still writing then can make the
    /// answer wrong both ways: a single write after an orderly close leaves the error pending and
    /// reads as `Reset`, and a reset the peer chose after its `FIN`, if a write takes it, reads
    /// as `Fin`. On macOS a write after an orderly close can fail and still leave a reset
    /// pending, read as `Reset`.
    ///
    /// Any read error as first end is `Reset`. An unknown connection is `Open`.
    pub async fn close_kind(&self, idx: usize) -> CloseKind {
        let Some(conn) = self.shared.conn(idx) else {
            return CloseKind::Open;
        };
        let (local, closed, write_error) = {
            let state = lock(&conn.state);
            (state.local, state.closed, state.write_error)
        };
        if local.is_some() {
            return CloseKind::Local;
        }
        match closed {
            None => CloseKind::Open,
            Some(Closed {
                first: FirstEnd::Error(_),
                ..
            }) => CloseKind::Reset,
            Some(Closed {
                first: FirstEnd::Eof | FirstEnd::Local,
                ..
            }) => {
                if write_error == Some(io::ErrorKind::ConnectionReset) || pending_reset(&conn) {
                    return CloseKind::Reset;
                }
                let late = timeout(
                    RESET_SETTLE,
                    conn.wait(|state| state.late_error.map(|_| ())),
                )
                .await;
                if late.is_ok() || pending_reset(&conn) {
                    CloseKind::Reset
                } else {
                    CloseKind::Fin
                }
            }
        }
    }
}

async fn accept_loop(
    listener: TcpListener,
    script: Script,
    shared: Arc<MockShared>,
    send_buffer: Option<u32>,
) {
    // Owned here so that aborting this task aborts every connection task too.
    let mut tasks = JoinSet::new();
    loop {
        let stream = match listener.accept().await {
            Ok((stream, _)) => stream,
            Err(err)
                if matches!(
                    err.kind(),
                    io::ErrorKind::ConnectionAborted
                        | io::ErrorKind::ConnectionReset
                        | io::ErrorKind::Interrupted
                ) =>
            {
                continue;
            }
            Err(_) => return,
        };
        let send_buffer = send_buffer.map(|bytes| {
            let socket = SockRef::from(&stream);
            socket
                .set_send_buffer_size(usize::try_from(bytes).expect("a u32 fits in usize"))
                .and_then(|()| socket.send_buffer_size())
                .expect("SO_SNDBUF can be set and read on an accepted loopback socket")
        });
        let stream = Arc::new(stream);
        let conn = Arc::new(ConnShared::new(Arc::clone(&stream), send_buffer));
        let idx = {
            let mut conns = lock(&shared.conns);
            conns.push(Arc::clone(&conn));
            conns.len() - 1
        };
        shared.accepted.notify_waiters();
        let work = match &script {
            Script::PerConnection(script) => Work::Steps(script(idx)),
            Script::PerRequest(choose) => Work::ByRequest(idx, Arc::clone(choose)),
        };
        tasks.spawn(run_connection(conn, stream, work, Arc::clone(&shared)));
    }
}

async fn run_connection(
    conn: Arc<ConnShared>,
    stream: Arc<TcpStream>,
    work: Work,
    shared: Arc<MockShared>,
) {
    // One future, script first: a `NeverRead` at the head of the script takes effect before
    // the monitor reads its first byte.
    tokio::join!(
        run_work(&conn, &stream, work, &shared),
        monitor(&conn, &stream)
    );
}

async fn run_work(conn: &ConnShared, stream: &Arc<TcpStream>, work: Work, shared: &MockShared) {
    match work {
        Work::Steps(steps) => {
            run_script(conn, stream, steps, shared).await;
        }
        Work::ByRequest(idx, choose) => {
            if !run_script(conn, stream, read_request(), shared).await {
                return;
            }
            let request = {
                let state = lock(&conn.state);
                Request {
                    head: state.request_head.clone(),
                    body: state.request_body.clone(),
                }
            };
            run_script(conn, stream, choose(idx, &request), shared).await;
        }
    }
}
