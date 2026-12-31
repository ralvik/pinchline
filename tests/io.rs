//! Socket tuning, the upstream transport and the public types of the client stall wrapper.
//!
//! Real loopback sockets, one current-thread runtime, time never paused, no sleeps. How a
//! connection ended (`FIN` versus reset, including a reset that follows a `FIN`) is read by the
//! scriptable mock of `tests/common`, which was proven against the kernel in `tests/mock.rs`.

mod common;

use std::io::{self, IoSlice};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll, Wake, Waker};
use std::time::Duration;

use common::{CloseKind, ConfigBuilder, IO_TIMEOUT, Mock, Step, TestResult};
use pinchline::config::Config;
use pinchline::io::{
    CleanMark, StallMark, StallTimeoutIo, UpstreamIo, tune_downstream, tune_upstream,
};
use pinchline::state::LookupLimit;
use socket2::SockRef;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpSocket, TcpStream};
use tokio::time::timeout;

const KIB: usize = 1024;

/// A connected loopback pair: (client side, accepted side).
async fn loopback_pair() -> io::Result<(TcpStream, TcpStream)> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let (client, accepted) = tokio::join!(TcpStream::connect(addr), listener.accept());
    Ok((client?, accepted?.0))
}

/// Keepalive timings: idle 15 s, interval 5 s, 3 probes. Read back only where the platform exposes
/// them.
#[cfg(any(target_os = "linux", target_os = "macos"))]
fn assert_keepalive_timings(sock: &SockRef<'_>) -> TestResult {
    assert_eq!(sock.tcp_keepalive_time()?, Duration::from_secs(15));
    assert_eq!(sock.tcp_keepalive_interval()?, Duration::from_secs(5));
    assert_eq!(sock.tcp_keepalive_retries()?, 3);
    Ok(())
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
#[expect(clippy::unnecessary_wraps, reason = "same signature on every platform")]
fn assert_keepalive_timings(_sock: &SockRef<'_>) -> TestResult {
    Ok(())
}

/// `SO_RCVBUF` of an upstream socket is 128 KiB as asked for, within the kernel's rounding.
///
/// The floor and the ceiling bound the value from both sides (Linux reports double what was
/// set). Not observable on macOS: the default of a new socket is also 128 KiB, so a missing
/// `setsockopt` passes before `connect`; and a connected socket there is autotuned to values
/// near 400 KB whatever was set, so the ceiling holds only before `connect`. On Linux the size
/// stays as set, and the exact check also tells the setsockopt from the (different) default.
fn assert_rcvbuf_is_the_tuned_one(sock: &SockRef<'_>, connected: bool) -> TestResult {
    let rcvbuf = sock.recv_buffer_size()?;
    assert!(rcvbuf >= 128 * KIB, "SO_RCVBUF below its floor: {rcvbuf}");
    if !connected || cfg!(target_os = "linux") {
        assert!(
            rcvbuf <= 2 * 128 * KIB,
            "SO_RCVBUF above its ceiling: {rcvbuf}"
        );
    }
    #[cfg(target_os = "linux")]
    assert_eq!(rcvbuf, 2 * 128 * KIB, "SO_RCVBUF is not the value set");
    Ok(())
}

// The options of the client-facing socket, read back from the kernel.
#[tokio::test]
async fn tune_downstream_applies_its_socket_options() -> TestResult {
    let (_client, accepted) = loopback_pair().await?;
    let stall = Duration::from_secs(7);

    tune_downstream(&accepted, stall)?;

    assert!(accepted.nodelay()?, "TCP_NODELAY");
    let sock = SockRef::from(&accepted);
    assert!(sock.keepalive()?, "SO_KEEPALIVE");
    assert_keepalive_timings(&sock)?;
    // Linux doubles the value it is given, other systems may round it: the floor is the value
    // asked for, the ceiling its double. Without the ceiling a larger buffer passes unnoticed.
    let sndbuf = sock.send_buffer_size()?;
    assert!(sndbuf >= 32 * KIB, "SO_SNDBUF: {sndbuf}");
    assert!(
        sndbuf <= 2 * 32 * KIB,
        "SO_SNDBUF above its ceiling: {sndbuf}"
    );
    #[cfg(target_os = "linux")]
    assert_eq!(sock.tcp_user_timeout()?, Some(stall), "TCP_USER_TIMEOUT");
    Ok(())
}

// Upstream column: the receive buffer is set on the unconnected socket, so the window scale
// negotiated by the handshake already reflects it.
#[tokio::test]
async fn tune_upstream_sets_rcvbuf_before_connect() -> TestResult {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let socket = TcpSocket::new_v4()?;

    tune_upstream(&socket)?;

    let sock = SockRef::from(&socket);
    assert_rcvbuf_is_the_tuned_one(&sock, false)?;
    assert!(sock.tcp_nodelay()?, "TCP_NODELAY");
    assert!(sock.keepalive()?, "SO_KEEPALIVE");
    assert_keepalive_timings(&sock)?;

    // The tuned socket still connects, and the option survives the handshake.
    let stream = socket.connect(listener.local_addr()?).await?;
    assert_rcvbuf_is_the_tuned_one(&SockRef::from(&stream), true)?;
    Ok(())
}

// The dial path itself must tune the socket: `tune_upstream` is also tested alone above, which
// says nothing about whether `upstream::connect` calls it.
#[tokio::test]
async fn upstream_connect_returns_a_tuned_socket() -> TestResult {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let toml = ConfigBuilder::new()
        .max_in_flight(4)
        .default_pool("main")
        .pool("main", &[], &[listener.local_addr()?])
        .build();
    let config = Config::parse(&toml, &|_name: &str| None)?;
    let upstream = config
        .pools
        .values()
        .next()
        .and_then(|pool| pool.upstreams.first())
        .ok_or("the configuration has no upstream")?;

    let lookups = LookupLimit::default();
    let (connected, _accepted) = tokio::join!(
        pinchline::upstream::connect(upstream, IO_TIMEOUT, &lookups),
        listener.accept()
    );
    let stream = connected?;

    let sock = SockRef::from(&stream);
    assert_rcvbuf_is_the_tuned_one(&sock, true)?;
    assert!(stream.nodelay()?, "TCP_NODELAY");
    assert!(sock.keepalive()?, "SO_KEEPALIVE");
    Ok(())
}

/// Whether the transport is marked clean before it is dropped.
#[derive(Clone, Copy, Debug)]
enum Mark {
    Unmarked,
    Marked,
}

/// Whether the transport sends its own `FIN` before it is dropped, as hyper's client does.
#[derive(Clone, Copy, Debug)]
enum Shutdown {
    DropOnly,
    FinFirst,
}

/// Drops an `UpstreamIo` over a loopback connection to a mock and says how the mock saw the
/// connection end.
async fn how_the_mock_saw_the_end(mark: Mark, shutdown: Shutdown) -> io::Result<CloseKind> {
    let mock = Mock::start(|_| vec![Step::Hold]);
    let stream = TcpStream::connect(mock.addr()).await?;
    mock.wait_accepted(1, IO_TIMEOUT).await?;

    let clean = CleanMark::new();
    let mut io = UpstreamIo::new(stream, clean.clone());
    if matches!(shutdown, Shutdown::FinFirst) {
        io.shutdown().await?;
    }
    if matches!(mark, Mark::Marked) {
        clean.mark();
    }
    drop(io);

    mock.wait_closed(0, IO_TIMEOUT).await?;
    Ok(mock.close_kind(0).await)
}

// Abort is the default, clean is the proven exception. An unmarked drop is a reset, also when a FIN
// went out first (a reset after a FIN is still a reset); a marked one is a plain FIN with no error
// left pending on the peer.
#[tokio::test]
async fn upstream_io_resets_unless_clean() -> TestResult {
    for shutdown in [Shutdown::DropOnly, Shutdown::FinFirst] {
        assert_eq!(
            how_the_mock_saw_the_end(Mark::Unmarked, shutdown).await?,
            CloseKind::Reset,
            "unmarked, {shutdown:?}"
        );
        assert_eq!(
            how_the_mock_saw_the_end(Mark::Marked, shutdown).await?,
            CloseKind::Fin,
            "marked, {shutdown:?}"
        );
    }
    Ok(())
}

/// Three slices of 18 bytes in all, small enough for one `writev` on an empty loopback socket.
const PARTS: [&[u8]; 3] = [b"first|", b"second|", b"third"];

/// An `UpstreamIo` over a loopback connection, with its clean mark and the peer's end.
async fn vectored_setup() -> io::Result<(UpstreamIo, CleanMark, TcpStream)> {
    let (client, accepted) = loopback_pair().await?;
    let clean = CleanMark::new();
    let io = UpstreamIo::new(client, clean.clone());
    Ok((io, clean, accepted))
}

/// Ends `io` cleanly and checks that the peer received [`PARTS`] whole and in order.
async fn assert_parts_arrive(
    mut io: UpstreamIo,
    clean: CleanMark,
    mut accepted: TcpStream,
) -> TestResult {
    io.shutdown().await?;
    clean.mark();
    drop(io);

    let mut received = Vec::new();
    timeout(IO_TIMEOUT, accepted.read_to_end(&mut received)).await??;
    assert_eq!(received, PARTS.concat(), "all bytes, in order");
    Ok(())
}

// Without the forwarding hyper flattens every chunk into its own buffer: the wrapper must advertise
// and perform vectored writes.
#[tokio::test]
async fn upstream_io_forwards_vectored_writes() -> TestResult {
    let (mut io, clean, accepted) = vectored_setup().await?;
    assert!(AsyncWrite::is_write_vectored(&io), "is_write_vectored");

    let mut slices = PARTS.map(IoSlice::new);
    let mut rest: &mut [IoSlice<'_>] = &mut slices;
    while !rest.is_empty() {
        let written =
            std::future::poll_fn(|cx| Pin::new(&mut io).poll_write_vectored(cx, rest)).await?;
        assert!(
            written > 0,
            "a vectored write that accepts nothing never ends"
        );
        IoSlice::advance_slices(&mut rest, written);
    }
    assert_parts_arrive(io, clean, accepted).await
}

// One `poll_write_vectored` must hand every slice to the kernel. A wrapper that forwards only the
// first slice still passes the looping test above (it just takes three calls), but then costs a
// syscall per chunk of hyper's queue. On an empty loopback socket the kernel takes all 18 bytes of
// a single `writev`, so one call writes them all.
#[tokio::test]
async fn upstream_io_writes_all_slices_in_one_vectored_call() -> TestResult {
    let (mut io, clean, accepted) = vectored_setup().await?;

    let slices = PARTS.map(IoSlice::new);
    let written =
        std::future::poll_fn(|cx| Pin::new(&mut io).poll_write_vectored(cx, &slices)).await?;

    assert!(
        written > PARTS[0].len(),
        "one call wrote {written} bytes, no more than the first slice ({})",
        PARTS[0].len()
    );
    assert_eq!(written, PARTS.concat().len(), "all three slices, one call");

    assert_parts_arrive(io, clean, accepted).await
}

// One mark, many handles: hyper's connection owns one end, the request holds the other.
#[test]
fn clean_mark_is_shared_between_clones() {
    let mark = CleanMark::new();
    assert!(!mark.is_set(), "a new mark is unset");
    assert!(!CleanMark::default().is_set());

    let clone = mark.clone();
    assert!(!clone.is_set());
    clone.mark();
    assert!(
        mark.is_set(),
        "set through the clone, seen through the original"
    );
    assert!(clone.is_set());

    let late = mark.clone();
    assert!(late.is_set(), "a clone taken afterwards sees it too");
    mark.mark();
    assert!(late.is_set(), "marking twice changes nothing");

    let other = CleanMark::new();
    assert!(!other.is_set(), "unrelated marks stay independent");
}

// Compile-time check that the transport is usable by hyper's `TokioIo`, which needs both
// traits and `Unpin`.
#[test]
fn upstream_io_is_a_tokio_transport() {
    fn assert_transport<T: AsyncRead + AsyncWrite + Unpin + Send + 'static>() {}
    assert_transport::<UpstreamIo>();
}

// One mark per client connection: the stall wrapper sets it, the request's timer reads it.
#[test]
fn stall_mark_is_shared_between_clones() {
    let mark = StallMark::new();
    assert!(!mark.is_set(), "a new mark is unset");
    assert!(!StallMark::default().is_set());

    let clone = mark.clone();
    assert!(!clone.is_set());
    clone.mark();
    assert!(
        mark.is_set(),
        "set through the clone, seen through the original"
    );
    assert!(clone.is_set());

    let late = mark.clone();
    assert!(late.is_set(), "a clone taken afterwards sees it too");
    mark.mark();
    assert!(late.is_set(), "marking twice changes nothing");

    let other = StallMark::new();
    assert!(!other.is_set(), "unrelated marks stay independent");
}

// Compile-time check that the wrapped client socket is still usable by hyper's `TokioIo` and by the
// connection task, spawned once per accepted connection.
#[test]
fn stall_timeout_io_is_a_tokio_transport() {
    fn assert_transport<T: AsyncRead + AsyncWrite + Unpin + Send + 'static>() {}
    assert_transport::<StallTimeoutIo<TcpStream>>();
}

const EARLY_RESPONSE: &[u8] = b"HTTP/1.1 413 Payload Too Large\r\ncontent-length: 3\r\n\r\n413";
const MAX_PRE_RST_WRITES: usize = 512;

struct CountingWaker(AtomicUsize);

impl CountingWaker {
    fn count(&self) -> usize {
        self.0.load(Ordering::Relaxed)
    }
}

impl Wake for CountingWaker {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

fn counting_waker() -> (Waker, Arc<CountingWaker>) {
    let counter = Arc::new(CountingWaker(AtomicUsize::new(0)));
    let waker = Waker::from(Arc::clone(&counter));
    (waker, counter)
}

/// Sends `early` from the peer, waits until it is buffered in the client's receive queue, and
/// resets the peer socket.
async fn reset_after_early_response(early: &[u8]) -> TestResult<UpstreamIo> {
    let (client, mut peer) = loopback_pair().await?;
    peer.write_all(early).await?;
    let mut peeked = vec![0_u8; early.len()];
    timeout(IO_TIMEOUT, async {
        loop {
            let n = client.peek(&mut peeked).await?;
            if n == 0 {
                return Err(io::Error::from(io::ErrorKind::UnexpectedEof));
            }
            if n == early.len() {
                return Ok(());
            }
            tokio::task::yield_now().await;
        }
    })
    .await??;
    peer.set_zero_linger()?;
    drop(peer);
    Ok(UpstreamIo::new(client, CleanMark::new()))
}

async fn poll_write_until_deferred(io: &mut UpstreamIo, payload: &[u8]) -> TestResult {
    timeout(IO_TIMEOUT, async {
        let mut pre_rst_writes = 0_usize;
        loop {
            let (waker, tally) = counting_waker();
            let mut cx = Context::from_waker(&waker);
            match Pin::new(&mut *io).poll_write(&mut cx, payload) {
                Poll::Ready(Ok(written)) => {
                    let count = tally.count();
                    if count > 0 {
                        assert_eq!(count, 1, "transition to deferred writes wakes once");
                        assert_eq!(written, payload.len(), "deferred write accepts full slice");
                        return Ok(());
                    }
                    pre_rst_writes += 1;
                    if pre_rst_writes > MAX_PRE_RST_WRITES {
                        return Err("peer-closed write never triggered deferral wake".into());
                    }
                    tokio::task::yield_now().await;
                }
                Poll::Ready(Err(err)) => {
                    return Err(format!("peer-closed write error not deferred: {err}").into());
                }
                Poll::Pending => tokio::task::yield_now().await,
            }
        }
    })
    .await?
}

async fn poll_writev_until_deferred(
    io: &mut UpstreamIo,
    slices: &[IoSlice<'_>],
    total: usize,
) -> TestResult {
    timeout(IO_TIMEOUT, async {
        let mut pre_rst_writes = 0_usize;
        loop {
            let (waker, tally) = counting_waker();
            let mut cx = Context::from_waker(&waker);
            match Pin::new(&mut *io).poll_write_vectored(&mut cx, slices) {
                Poll::Ready(Ok(written)) => {
                    let count = tally.count();
                    if count > 0 {
                        assert_eq!(count, 1, "transition to deferred writev wakes once");
                        assert_eq!(written, total, "deferred writev accepts all slices");
                        return Ok(());
                    }
                    pre_rst_writes += 1;
                    if pre_rst_writes > MAX_PRE_RST_WRITES {
                        return Err("peer-closed writev never triggered deferral wake".into());
                    }
                    tokio::task::yield_now().await;
                }
                Poll::Ready(Err(err)) => {
                    return Err(format!("peer-closed writev error not deferred: {err}").into());
                }
                Poll::Pending => tokio::task::yield_now().await,
            }
        }
    })
    .await?
}

/// Linux preserves `sk_receive_queue` ahead of `sk_err`; buffered bytes stay readable.
#[cfg(target_os = "linux")]
async fn assert_post_rst_read(io: &mut UpstreamIo) -> TestResult {
    let mut received = vec![0_u8; EARLY_RESPONSE.len()];
    timeout(IO_TIMEOUT, io.read_exact(&mut received)).await??;
    assert_eq!(
        received, EARLY_RESPONSE,
        "buffered early response bytes stay readable after peer RST"
    );
    Ok(())
}

/// On non-Linux (e.g. macOS/XNU) a peer RST may purge `so_rcv`: assert `read` completes without
/// hanging, returning data, EOF, or `ConnectionReset`.
#[cfg(not(target_os = "linux"))]
async fn assert_post_rst_read(io: &mut UpstreamIo) -> TestResult {
    let mut buf = [0_u8; 128];
    match timeout(IO_TIMEOUT, io.read(&mut buf)).await? {
        Ok(_) => Ok(()),
        Err(err) if err.kind() == io::ErrorKind::ConnectionReset => Ok(()),
        Err(err) => Err(err.into()),
    }
}

// A peer-closed write error latches `write_failed`, wakes once on the transition, suppresses later
// writes/flush/shutdown without waking again, and leaves buffered bytes readable on Linux.
#[tokio::test]
async fn upstream_io_defers_peer_closed_write_and_keeps_buffered_bytes() -> TestResult {
    let mut io = reset_after_early_response(EARLY_RESPONSE).await?;
    let payload = [b'a'; 4 * KIB];
    poll_write_until_deferred(&mut io, &payload).await?;

    // Subsequent writes, vectored writes, flush and shutdown succeed without waking again.
    let (waker, tally) = counting_waker();
    let mut cx = Context::from_waker(&waker);
    let poll = Pin::new(&mut io).poll_write(&mut cx, b"after");
    let Poll::Ready(Ok(written)) = poll else {
        return Err(format!("subsequent poll_write failed: {poll:?}").into());
    };
    assert_eq!(written, 5);
    assert_eq!(tally.count(), 0, "subsequent poll_write must not wake");

    let slices = PARTS.map(IoSlice::new);
    let parts_len = PARTS.concat().len();
    let (waker, tally) = counting_waker();
    let mut cx = Context::from_waker(&waker);
    let poll = Pin::new(&mut io).poll_write_vectored(&mut cx, &slices);
    let Poll::Ready(Ok(written)) = poll else {
        return Err(format!("subsequent poll_write_vectored failed: {poll:?}").into());
    };
    assert_eq!(written, parts_len);
    assert_eq!(tally.count(), 0, "subsequent writev must not wake");

    let (waker, tally) = counting_waker();
    let mut cx = Context::from_waker(&waker);
    let poll = Pin::new(&mut io).poll_flush(&mut cx);
    let Poll::Ready(Ok(())) = poll else {
        return Err(format!("subsequent poll_flush failed: {poll:?}").into());
    };
    assert_eq!(tally.count(), 0, "subsequent poll_flush must not wake");

    let (waker, tally) = counting_waker();
    let mut cx = Context::from_waker(&waker);
    let poll = Pin::new(&mut io).poll_shutdown(&mut cx);
    let Poll::Ready(Ok(())) = poll else {
        return Err(format!("subsequent poll_shutdown failed: {poll:?}").into());
    };
    assert_eq!(tally.count(), 0, "subsequent poll_shutdown must not wake");

    assert_post_rst_read(&mut io).await
}

// Deferral triggered through `poll_write_vectored` latches and wakes once, then accepts subsequent
// vectored writes and shutdowns without waking again.
#[tokio::test]
async fn upstream_io_defers_peer_closed_writev_and_wakes_once() -> TestResult {
    let mut vec_io = reset_after_early_response(EARLY_RESPONSE).await?;
    let first = [b'a'; 2 * KIB];
    let second = [b'b'; 2 * KIB];
    let vec_slices = [IoSlice::new(&first), IoSlice::new(&second)];
    let total = first.len() + second.len();
    poll_writev_until_deferred(&mut vec_io, &vec_slices, total).await?;

    let (waker, tally) = counting_waker();
    let mut cx = Context::from_waker(&waker);
    let poll = Pin::new(&mut vec_io).poll_write_vectored(&mut cx, &vec_slices);
    let Poll::Ready(Ok(written)) = poll else {
        return Err(format!("post-transition writev failed: {poll:?}").into());
    };
    assert_eq!(written, total);
    assert_eq!(tally.count(), 0, "post-transition writev must not wake");

    let (waker, tally) = counting_waker();
    let mut cx = Context::from_waker(&waker);
    let poll = Pin::new(&mut vec_io).poll_shutdown(&mut cx);
    let Poll::Ready(Ok(())) = poll else {
        return Err(format!("post-transition poll_shutdown failed: {poll:?}").into());
    };
    assert_eq!(tally.count(), 0, "post-transition shutdown must not wake");
    Ok(())
}

// Direct `poll_shutdown` on a peer-reset socket (before any write error) succeeds.
#[tokio::test]
async fn upstream_io_defers_direct_shutdown_on_peer_reset() -> TestResult {
    let mut shut_io = reset_after_early_response(EARLY_RESPONSE).await?;
    timeout(IO_TIMEOUT, shut_io.shutdown()).await??;
    Ok(())
}
