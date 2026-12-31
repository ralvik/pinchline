//! Upstream connections: resolve, dial, and speak HTTP/1.1.
//!
//! [`connect`] resolves DNS names under a [`LookupLimit`] and tries every returned address in
//! order, all under one connect deadline. A name that finds no permit free queues for one in FIFO
//! order. If the deadline passes while it waits, or the permit arrives at or after it, the attempt
//! is [`ConnectError::LookupShed`]; if it ran out of time later, in the lookup or the dials, it is
//! [`ConnectError::ConnectLocal`]. Either way the queue ate the time and the upstream is not to
//! blame. A name that found a permit free, and every IP literal, blames the upstream
//! ([`ConnectError::Connect`]) for a timeout. Refusals and other remote dial errors are
//! [`ConnectError::Connect`] either way. IP literals bypass the lookup limit without allocating.
//!
//! `dispatch` hands back the response head and its unread body. Every request gets a fresh
//! connection, closed after one exchange (`Connection: close`). The hyper connection driver is
//! never spawned: `dispatch` polls it next to the response future, and the `Conn` it returns
//! carries it on into the response body, which keeps polling it. Dropping the `Conn` therefore
//! closes the upstream socket in the same poll: with a `FIN` once the response is known to be
//! complete, with a reset otherwise (`io::UpstreamIo`).
//!
//! The request body is a `RequestBody`, whose one `Chunk` carries the body's budget
//! reservation into hyper's write queue, so the bytes stay charged until the socket takes the
//! last of them.

use std::convert::Infallible;
use std::future::poll_fn;
use std::io::{self, ErrorKind};
use std::net::{SocketAddr, ToSocketAddrs};
use std::pin::{Pin, pin};
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::{Buf, Bytes};
use http::header::{
    CONNECTION, CONTENT_LENGTH, EXPECT, HOST, HeaderMap, HeaderName, HeaderValue,
    PROXY_AUTHENTICATE, PROXY_AUTHORIZATION, TE, TRAILER, TRANSFER_ENCODING, UPGRADE,
};
use http::{Method, Request, StatusCode, Version};
use http_body::{Body, Frame, SizeHint};
use hyper::body::Incoming;
use hyper::client::conn::http1;
use hyper_util::rt::TokioIo;
use tokio::net::{TcpSocket, TcpStream};
use tokio::time::{Instant, timeout_at};

use crate::config::{Upstream, UpstreamHost};
use crate::io::{CleanMark, UpstreamIo, tune_upstream};
use crate::state::{BodyReservation, LookupLimit, LookupPermit};

/// Upper bound on hyper's per-stream client read buffer.
///
/// It caps what hyper holds of the upstream response before `ProxyBody` takes it. Raising it
/// raises the worst-case memory of every stalled stream by the same amount.
const MAX_BUF: usize = 64 * 1024;

/// `Keep-Alive`, which `http` has no constant for; hop-by-hop under RFC 9110 §7.6.1.
const KEEP_ALIVE: HeaderName = HeaderName::from_static("keep-alive");

/// `Proxy-Connection`, which `http` has no constant for; RFC 9110 §7.6.1 lists it among the
/// fields a proxy removes.
const PROXY_CONNECTION: HeaderName = HeaderName::from_static("proxy-connection");

/// `X-Conversation-Id`, stripped from forwarded requests.
///
/// llama.cpp matches this header case-insensitively, keeps generating even after a proxy `RST`
/// (breaking immediate cancellation on client disconnect), and keys an unauthenticated
/// resumable-stream session by its value.
const X_CONVERSATION_ID: HeaderName = HeaderName::from_static("x-conversation-id");

/// Fixed hop-by-hop headers removed in both directions besides those named in `Connection`.
const HOP_BY_HOP: [HeaderName; 9] = [
    CONNECTION,
    KEEP_ALIVE,
    PROXY_CONNECTION,
    PROXY_AUTHENTICATE,
    PROXY_AUTHORIZATION,
    TE,
    TRAILER,
    TRANSFER_ENCODING,
    UPGRADE,
];

/// Failure to reach an upstream, as [`connect`] reports it.
///
/// Separate from [`Error`] so that code recording a connect result or deciding a retry cannot be
/// handed a dispatch error. The `Display` text is fixed and never carries the upstream address or
/// request data.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, thiserror::Error)]
pub enum ConnectError {
    /// The upstream could not be reached.
    ///
    /// Covers remote refusal/reset, DNS failure or empty result, and a connect timeout of an
    /// attempt that did not queue for a lookup permit.
    #[error("upstream connection failed")]
    Connect,
    /// Connecting failed due to a local proxy resource limit.
    ///
    /// Covers a connect timeout in the lookup or the dial of an attempt that queued for a lookup
    /// permit, socket/option errors, and ephemeral port exhaustion; never counts toward upstream
    /// ejection.
    #[error("upstream connection failed locally")]
    ConnectLocal,
    /// Timed out waiting for a DNS lookup permit.
    ///
    /// Triggered when the connect deadline expires while queued for a lookup permit, or when the
    /// permit arrives at or after the deadline. The proxy is short of lookup capacity, not the
    /// upstream of health: unlike [`ConnectError::ConnectLocal`], it is answered `503` and never
    /// retried.
    #[error("lookup permit not granted in time")]
    LookupShed,
}

/// Failure of the HTTP exchange with an upstream, after the socket is connected.
///
/// The `Display` text is fixed and never carries the upstream address or request data.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, thiserror::Error)]
pub enum Error {
    /// The exchange broke before a response head arrived, or the head is not relayable.
    #[error("upstream protocol error")]
    Protocol,
}

/// hyper reports only failures of the exchange itself, after the socket was connected.
impl From<hyper::Error> for Error {
    fn from(_: hyper::Error) -> Self {
        Self::Protocol
    }
}

/// Target addresses of one connect attempt: a literal on the stack or a resolved list.
#[derive(Debug)]
enum Resolved {
    One(SocketAddr),
    Many(Vec<SocketAddr>),
}

impl Resolved {
    fn as_slice(&self) -> &[SocketAddr] {
        match self {
            Self::One(addr) => std::slice::from_ref(addr),
            Self::Many(addrs) => addrs.as_slice(),
        }
    }
}

/// Classification of one socket dial failure.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DialError {
    Local,
    Remote,
}

/// Whether a connect attempt queued for its lookup permit.
///
/// It decides whom a timeout blames: after a wait the time was lost to the queue, not to the
/// upstream.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Waited {
    No,
    Yes,
}

impl Waited {
    /// The error for a deadline that expired in the lookup or the dial.
    fn timeout_error(self) -> ConnectError {
        match self {
            Self::No => ConnectError::Connect,
            Self::Yes => ConnectError::ConnectLocal,
        }
    }
}

/// Returns `true` for local resource exhaustion errors rather than upstream faults.
///
/// Linux reports ephemeral port exhaustion as `EADDRNOTAVAIL` or `EAGAIN` (`WouldBlock`) on
/// non-blocking `connect`; `ENOMEM` maps to `OutOfMemory`.
fn is_local_error(kind: ErrorKind) -> bool {
    matches!(
        kind,
        ErrorKind::AddrNotAvailable | ErrorKind::WouldBlock | ErrorKind::OutOfMemory
    )
}

/// Runs a blocking DNS lookup with an acquired `permit`, keeping it until the OS call returns.
async fn resolve<F>(permit: LookupPermit, lookup: F) -> Result<Resolved, ConnectError>
where
    F: FnOnce() -> io::Result<Vec<SocketAddr>> + Send + 'static,
{
    // Move the permit into the blocking task so a timed-out `getaddrinfo` keeps its slot until
    // the OS thread frees it, preventing resolver stalls from starving body probes.
    let joined = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        lookup()
    })
    .await;
    match joined {
        Ok(Ok(addrs)) => {
            if addrs.is_empty() {
                Err(ConnectError::Connect)
            } else {
                Ok(Resolved::Many(addrs))
            }
        }
        Ok(Err(_io)) => Err(ConnectError::Connect),
        // Propagate panics rather than turning a bug into a local connect error, so the process
        // panic hook handles it cleanly.
        Err(err) if err.is_panic() => std::panic::resume_unwind(err.into_panic()),
        // A blocking task is not aborted: cancellation happens only when the runtime stops.
        Err(_cancelled) => Err(ConnectError::ConnectLocal),
    }
}

/// Takes a lookup permit and runs `lookup` on the blocking pool before `deadline`.
///
/// A permit free at once is taken without a timer, and a timeout in the lookup is
/// [`ConnectError::Connect`]. Otherwise the call queues in FIFO order, holding no thread. A
/// timeout while queued is [`ConnectError::LookupShed`], as is a permit that arrives at or after
/// `deadline`, which is returned without running the lookup. A timeout in the lookup after the
/// wait is [`ConnectError::ConnectLocal`] (see [`Waited`]). Dropping the future while queued
/// takes no permit.
///
/// # Errors
///
/// [`ConnectError::Connect`] if the lookup fails or finds no address, or the deadline expires in
/// an attempt whose permit was free at once. [`ConnectError::LookupShed`] if the deadline expires
/// while queued for the permit, or the permit is granted at or after it.
/// [`ConnectError::ConnectLocal`] if the deadline expires in the lookup of an attempt that
/// queued, or the blocking task was cancelled because the runtime is stopping.
async fn lookup_name<F>(
    deadline: Instant,
    lookups: &LookupLimit,
    lookup: F,
) -> Result<(Resolved, Waited), ConnectError>
where
    F: FnOnce() -> io::Result<Vec<SocketAddr>> + Send + 'static,
{
    let (permit, waited) = if let Some(permit) = lookups.try_acquire() {
        (permit, Waited::No)
    } else {
        let permit = timeout_at(deadline, lookups.acquire())
            .await
            .map_err(|_elapsed| ConnectError::LookupShed)?;
        // `timeout_at` polls the wait before the timer, so a grant that arrives with the deadline
        // already past still wins; the lookup would only be cut at once, holding a thread.
        if Instant::now() >= deadline {
            return Err(ConnectError::LookupShed);
        }
        (permit, Waited::Yes)
    };
    let resolved = timeout_at(deadline, resolve(permit, lookup))
        .await
        .unwrap_or_else(|_elapsed| Err(waited.timeout_error()))?;
    Ok((resolved, waited))
}

/// Opens, tunes, and connects a TCP socket to `addr`, classifying local vs remote failures.
async fn dial(addr: SocketAddr) -> Result<TcpStream, DialError> {
    let socket = if addr.is_ipv4() {
        TcpSocket::new_v4().map_err(|_err| DialError::Local)?
    } else {
        TcpSocket::new_v6().map_err(|_err| DialError::Local)?
    };
    tune_upstream(&socket).map_err(|_err| DialError::Local)?;
    match socket.connect(addr).await {
        Ok(stream) => Ok(stream),
        Err(err) if is_local_error(err.kind()) => Err(DialError::Local),
        Err(_remote) => Err(DialError::Remote),
    }
}

/// Dials every address in `addrs` in order until one connects.
///
/// Caller guarantees `addrs` is non-empty (`resolve` turns an empty DNS answer into
/// [`ConnectError::Connect`]). Returns [`ConnectError::ConnectLocal`] only when every address
/// failed locally.
async fn dial_all<F, T>(
    addrs: &[SocketAddr],
    mut dial_fn: impl FnMut(SocketAddr) -> F,
) -> Result<T, ConnectError>
where
    F: Future<Output = Result<T, DialError>>,
{
    let mut saw_remote = false;
    for &addr in addrs {
        match dial_fn(addr).await {
            Ok(stream) => return Ok(stream),
            Err(DialError::Local) => {}
            Err(DialError::Remote) => saw_remote = true,
        }
    }
    if saw_remote {
        Err(ConnectError::Connect)
    } else {
        Err(ConnectError::ConnectLocal)
    }
}

/// Dials `addrs` with [`dial_all`] under the shared connect `deadline`.
///
/// # Errors
///
/// As [`dial_all`]; a deadline that expires first is [`Waited::timeout_error`] of `waited`.
async fn dial_until<F, T>(
    addrs: &[SocketAddr],
    deadline: Instant,
    waited: Waited,
    dial_fn: impl FnMut(SocketAddr) -> F,
) -> Result<T, ConnectError>
where
    F: Future<Output = Result<T, DialError>>,
{
    timeout_at(deadline, dial_all(addrs, dial_fn))
        .await
        .unwrap_or_else(|_elapsed| Err(waited.timeout_error()))
}

/// Roughly 30 years, tokio's own stand-in for a deadline that does not fit the clock.
const FAR_FUTURE: Duration = Duration::from_hours(24 * 365 * 30);

/// The instant `timeout` from now, or [`FAR_FUTURE`] if that overflows the clock.
///
/// Never panics, whatever `timeout`: `Instant + Duration` does, and `connect` is public.
fn deadline_after(timeout: Duration) -> Instant {
    let now = Instant::now();
    now.checked_add(timeout).unwrap_or_else(|| now + FAR_FUTURE)
}

/// Opens a tuned TCP connection to `upstream` within `timeout`.
///
/// IP literals are dialed directly without allocating or touching `lookups`. A DNS name takes a
/// lookup permit, queuing in FIFO order if none is free, resolves on the blocking pool, and every
/// returned address is tried in order. The wait, the lookup and the dials share one deadline of
/// `timeout`.
///
/// Dropping the future while it waits for a permit takes none.
///
/// # Errors
///
/// Returns [`ConnectError::Connect`] if DNS resolution fails or returns no addresses, all
/// addresses fail with at least one remote error, or the deadline expires in an attempt that found
/// a lookup permit free at once (or dialed an IP literal). Returns [`ConnectError::LookupShed`] if
/// the deadline expires while queued for a permit, or the permit is granted at or after it.
/// Returns [`ConnectError::ConnectLocal`] if socket creation or tuning fails on every address, or
/// every address fails with a local resource error (never counted toward ejection), or the
/// deadline expires in the lookup or the dials of an attempt that had to queue for a permit.
pub async fn connect(
    upstream: &Upstream,
    timeout: Duration,
    lookups: &LookupLimit,
) -> Result<TcpStream, ConnectError> {
    connect_with(upstream, deadline_after(timeout), lookups, dial).await
}

/// Connects like [`connect`], by the caller's `deadline` instead of a timeout from now.
///
/// For a caller that already holds one, such as a health check: a timeout recomputed
/// from it could end one timer tick after it.
///
/// # Errors
///
/// As [`connect`], with `deadline` in place of the instant `timeout` from now.
pub async fn connect_until(
    upstream: &Upstream,
    deadline: Instant,
    lookups: &LookupLimit,
) -> Result<TcpStream, ConnectError> {
    // Directly, with no async layer between, so this future is no larger than `connect`'s.
    connect_with(upstream, deadline, lookups, dial).await
}

/// `connect` with the deadline given and the dial injected; `connect` and `connect_until` pass
/// the real `dial`.
async fn connect_with<F, T>(
    upstream: &Upstream,
    deadline: Instant,
    lookups: &LookupLimit,
    dial_fn: impl FnMut(SocketAddr) -> F,
) -> Result<T, ConnectError>
where
    F: Future<Output = Result<T, DialError>>,
{
    let port = upstream.port();
    let (resolved, waited) = match upstream.host() {
        UpstreamHost::Ip(ip) => (Resolved::One(SocketAddr::new(*ip, port)), Waited::No),
        UpstreamHost::Name(name) => {
            // The closure must own the name for the blocking thread; `crate::config::HostName`
            // wraps `Arc<str>`, so cloning before acquiring a permit does not allocate.
            let host = name.clone();
            lookup_name(deadline, lookups, move || {
                let addrs = (host.as_str(), port).to_socket_addrs()?;
                Ok(addrs.collect())
            })
            .await?
        }
    };
    dial_until(resolved.as_slice(), deadline, waited, dial_fn).await
}

/// The buffered body of an upstream request, sent as a single [`Chunk`].
///
/// hyper drops a request body as soon as its last frame is queued, not when it is written, so the
/// reservation does not live here: it moves into the chunk, which hyper's write queue holds until
/// the socket has taken its last byte. An empty body yields no frame, and its reservation is
/// released at once since it pays for nothing.
#[derive(Debug)]
pub(crate) struct RequestBody {
    /// Taken by the one data frame; `None` once yielded, or from the start for an empty body.
    chunk: Option<Chunk>,
}

impl RequestBody {
    /// A body of `bytes`, charged to `reservation` until hyper has written them all.
    ///
    /// `None` is for a body that holds no budget, such as a light request.
    #[must_use]
    pub(crate) fn new(bytes: Bytes, reservation: Option<BodyReservation>) -> Self {
        let chunk = (!bytes.is_empty()).then(|| Chunk { bytes, reservation });
        Self { chunk }
    }

    fn len(&self) -> usize {
        self.chunk.as_ref().map_or(0, |chunk| chunk.bytes.len())
    }
}

impl Body for RequestBody {
    type Data = Chunk;
    type Error = Infallible;

    fn poll_frame(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Chunk>, Infallible>>> {
        Poll::Ready(
            self.get_mut()
                .chunk
                .take()
                .map(|chunk| Ok(Frame::data(chunk))),
        )
    }

    /// True once the chunk is yielded: hyper then ends the message with that chunk, without
    /// polling again.
    fn is_end_stream(&self) -> bool {
        self.chunk.is_none()
    }

    /// Exact, so hyper frames the body by the `Content-Length` that `to_upstream` sets.
    fn size_hint(&self) -> SizeHint {
        SizeHint::with_exact(u64::try_from(self.len()).unwrap_or(u64::MAX))
    }
}

/// Request body bytes and the budget reservation that pays for them.
///
/// hyper queues it as it is, without copying, because the connection uses vectored writes
/// (`writev(true)` in [`dispatch`]), and drops it from the queue once its last byte is written.
/// The reservation is released by that drop, never earlier.
pub(crate) struct Chunk {
    bytes: Bytes,
    /// Held for its `Drop`, which returns the bytes to the budget.
    reservation: Option<BodyReservation>,
}

impl std::fmt::Debug for Chunk {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Never print request payload bytes (prompts or PII).
        f.debug_struct("Chunk")
            .field("len", &self.bytes.len())
            .field("reserved", &self.reservation.is_some())
            .finish()
    }
}

/// Delegates to the `Bytes`: advancing is a pointer bump, and nothing is copied or allocated.
impl Buf for Chunk {
    fn remaining(&self) -> usize {
        self.bytes.remaining()
    }

    fn chunk(&self) -> &[u8] {
        self.bytes.chunk()
    }

    fn advance(&mut self, cnt: usize) {
        self.bytes.advance(cnt);
    }

    fn chunks_vectored<'a>(&'a self, dst: &mut [std::io::IoSlice<'a>]) -> usize {
        self.bytes.chunks_vectored(dst)
    }
}

/// Whether the hyper connection driver may still be polled.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum State {
    Running,
    /// Completed, with `Ok` or `Err`; hyper's connection must not be polled again.
    Finished,
}

/// The upstream connection of one request: owns its driver until the request ends.
///
/// The driver is kept after it finishes, because it owns the upstream transport: dropping it
/// before the clean mark is set would reset an exchange that succeeded.
///
/// The driver also owns hyper's write queue, and with it the [`Chunk`] of a body not yet fully
/// written. After an early response, or a failed write, the driver can finish with that chunk
/// still queued, so the body's reservation stays charged until this `Conn` is dropped at the end
/// of the request.
#[derive(Debug)]
pub(crate) struct Conn {
    // Boxed so `Exchange`, `ProxyBody`, and `proxy::handle` stay small on the stack:
    // `http1::Connection` is over 1 KiB and would otherwise pad every error reply and SSE
    // header-hold frame.
    driver: Box<http1::Connection<TokioIo<UpstreamIo>, RequestBody>>,
    state: State,
    pub(crate) clean: CleanMark,
}

impl Conn {
    /// Advances the connection's I/O; registers the waker unless the driver has finished.
    ///
    /// The driver's own result is never an outcome: a failure reaches the caller through
    /// the response future or the body, which hyper resolves or fails before it finishes.
    pub(crate) fn poll_driver(&mut self, cx: &mut Context<'_>) {
        if self.state == State::Running && Pin::new(&mut self.driver).poll(cx).is_ready() {
            self.state = State::Finished;
        }
    }
}

/// A response head from the upstream, its unread body, and the connection carrying them.
pub(crate) struct Exchange {
    /// Status and headers, with hop-by-hop headers removed and response version/`Content-Length`
    /// normalized.
    pub(crate) parts: http::response::Parts,
    /// Unread response body.
    pub(crate) body: Incoming,
    /// Connection that must outlive the body.
    pub(crate) conn: Conn,
}

impl std::fmt::Debug for Exchange {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Omit response headers so cookies or tokens never leak through `{:?}`.
        f.debug_struct("Exchange")
            .field("status", &self.parts.status)
            .field("header_count", &self.parts.headers.len())
            .field("conn", &self.conn)
            .finish_non_exhaustive()
    }
}

/// Sends `request` over `stream` as HTTP/1.1 and returns the normalized response head.
///
/// `request` carries its target in origin form, which is sent unchanged. Hop-by-hop headers,
/// `Expect` and every `X-Conversation-Id` are removed; `Host` is set to `host`, `Connection` to
/// `close`, and `Content-Length` from the buffered body. On the response, the version is
/// normalized to `HTTP/1.1` and duplicate `Content-Length` values are collapsed to a single
/// canonical integer. Dropping the returned future resets the connection and releases the body's
/// reservation, wherever hyper had got to in writing it.
///
/// # Errors
///
/// Returns [`Error::Protocol`] if the exchange fails before a response head arrives, if the
/// response status is `101 Switching Protocols`, if `Content-Length` is invalid or conflicting,
/// or if the response has a `Transfer-Encoding` other than the single coding `chunked`.
/// The connection is reset in all cases.
pub(crate) async fn dispatch(
    stream: TcpStream,
    request: Request<RequestBody>,
    host: &HeaderValue,
) -> Result<Exchange, Error> {
    let request = to_upstream(request, host);
    // Created here and nowhere else, so the transport and the body share this exchange's mark.
    let clean = CleanMark::new();
    let io = TokioIo::new(UpstreamIo::new(stream, clean.clone()));
    // Set, not left to hyper's guess from `is_write_vectored`: the other strategy copies each
    // chunk into hyper's own buffer and drops it there, which would release the body's
    // reservation before a byte is written.
    let (mut sender, driver) = http1::Builder::new()
        .max_buf_size(MAX_BUF)
        .writev(true)
        .handshake(io)
        .await?;
    let mut conn = Conn {
        driver: Box::new(driver),
        state: State::Running,
        clean,
    };

    // Driver first, then the response: a head the driver delivers in this very poll is taken
    // at once. A finished driver is skipped and only the response future is awaited, so a
    // driver error never replaces a response hyper has already read. Both are owned by
    // this future, so dropping it at an `.await` loses nothing and leaves nothing behind.
    let mut response = pin!(sender.send_request(request));
    let response = poll_fn(|cx| {
        conn.poll_driver(cx);
        response.as_mut().poll(cx)
    })
    .await?;

    let (mut parts, body) = response.into_parts();
    // The proxy speaks plain HTTP/1.1 (`Connection: close`, `Upgrade` stripped); an unsolicited
    // 101 cannot be completed and must not be relayed. `conn` drops unmarked, resetting the socket.
    if parts.status == StatusCode::SWITCHING_PROTOCOLS {
        return Err(Error::Protocol);
    }
    // Normalize to HTTP/1.1 so HTTP/1.1 clients get chunked framing for unknown-length bodies
    // instead of close-delimited HTTP/1.0; hyper still downgrades for HTTP/1.0 clients.
    parts.version = Version::HTTP_11;
    if parts.headers.contains_key(TRANSFER_ENCODING) {
        // Checked before the header is stripped as hop-by-hop: any other coding would reach the
        // client still encoded and unlabelled. `conn` is dropped unmarked, so the upstream is
        // reset.
        if !is_chunked_alone(&parts.headers) {
            return Err(Error::Protocol);
        }
        // RFC 9112 §6.3: an intermediary must drop `Content-Length` when `Transfer-Encoding` is
        // present. Enforced defensively here so the server side can never frame a chunked
        // response by a stray length header regardless of the hyper client's parser behaviour.
        parts.headers.remove(CONTENT_LENGTH);
    } else {
        normalize_content_length(&mut parts.headers)?;
    }
    strip_hop_by_hop(&mut parts.headers);
    // Callers (`ProxyBody` and `health`) own `CleanMark`: marking empty responses here would let
    // an empty `200 text/event-stream` that fails header hold close with a FIN instead of
    // resetting the upstream socket.
    Ok(Exchange { parts, body, conn })
}

/// Rewrites the proxy's request into what the upstream receives.
fn to_upstream(request: Request<RequestBody>, host: &HeaderValue) -> Request<RequestBody> {
    let (mut parts, body) = request.into_parts();
    // The upstream is always asked in HTTP/1.1: hyper would pass a client's HTTP/1.0
    // through.
    parts.version = Version::HTTP_11;

    let headers = &mut parts.headers;
    strip_hop_by_hop(headers);
    // The body is already buffered; there is nothing left to continue.
    headers.remove(EXPECT);
    // Remove every occurrence regardless of casing.
    headers.remove(X_CONVERSATION_ID);
    headers.remove(CONTENT_LENGTH);
    headers.insert(HOST, host.clone());
    headers.insert(CONNECTION, HeaderValue::from_static("close"));
    let len = body.len();
    if len > 0 || anticipates_content(&parts.method) {
        headers.insert(CONTENT_LENGTH, HeaderValue::from(len));
    }
    Request::from_parts(parts, body)
}

/// Whether `method` gets `Content-Length: 0` for an empty body (RFC 9110 §8.6).
///
/// These methods define no meaning for content, so an empty request is sent without a length.
/// `CONNECT` is already rejected at the request-target check in `proxy`.
fn anticipates_content(method: &Method) -> bool {
    !matches!(
        *method,
        Method::GET | Method::HEAD | Method::DELETE | Method::OPTIONS | Method::TRACE
    )
}

/// Whether every `Transfer-Encoding` value together names exactly one coding, `chunked`.
///
/// All field lines and list members count, compared without case; empty list members are
/// ignored (RFC 9110 §5.6.1). A header with no coding at all is not `chunked` either. Shared
/// by the request check in `proxy` and the response check in [`dispatch`].
pub(crate) fn is_chunked_alone(headers: &HeaderMap) -> bool {
    let mut codings = crate::header_tokens(headers, TRANSFER_ENCODING);
    codings
        .next()
        .is_some_and(|coding| coding.eq_ignore_ascii_case(b"chunked"))
        && codings.next().is_none()
}

/// Replaces a duplicate or comma-separated `Content-Length` list with its single canonical
/// integer value (RFC 9110 §8.6), or returns [`Error::Protocol`] if any token is invalid or
/// two tokens disagree.
///
/// hyper's client accepts identical comma-separated lengths (such as `22, 22`) and multiple
/// matching header lines, and skips `Content-Length` validation on `HEAD` / `204` / `304`;
/// forwarding duplicates or mismatched lengths violates RFC 9110 §8.6.
fn normalize_content_length(headers: &mut HeaderMap) -> Result<(), Error> {
    let mut values = headers.get_all(CONTENT_LENGTH).iter();
    let Some(first) = values.next() else {
        return Ok(());
    };
    let first_bytes = first.as_bytes();
    // Fast path: one header line that is already a canonical decimal integer.
    if values.next().is_none()
        && (first_bytes == b"0"
            || (!first_bytes.is_empty()
                && !first_bytes.starts_with(b"0")
                && first_bytes.iter().all(u8::is_ascii_digit)))
        && std::str::from_utf8(first_bytes).is_ok_and(|s| s.parse::<u64>().is_ok())
    {
        return Ok(());
    }
    let mut parsed: Option<u64> = None;
    for token in headers
        .get_all(CONTENT_LENGTH)
        .iter()
        .flat_map(|value| value.as_bytes().split(|&byte| byte == b','))
        .map(<[u8]>::trim_ascii)
    {
        if token.is_empty() || !token.iter().all(u8::is_ascii_digit) {
            return Err(Error::Protocol);
        }
        let Ok(text) = std::str::from_utf8(token) else {
            return Err(Error::Protocol);
        };
        let Ok(len) = text.parse::<u64>() else {
            return Err(Error::Protocol);
        };
        if let Some(prev) = parsed
            && prev != len
        {
            return Err(Error::Protocol);
        }
        parsed = Some(len);
    }
    let Some(len) = parsed else {
        return Err(Error::Protocol);
    };
    headers.insert(CONTENT_LENGTH, HeaderValue::from(len));
    Ok(())
}

/// Removes fixed hop-by-hop headers and every header named in `Connection`.
fn strip_hop_by_hop(headers: &mut HeaderMap) {
    // Collected first because the map cannot be changed while its values are borrowed. Tokens
    // are compared as bytes so that the usual `close` and `keep-alive` allocate nothing: only a
    // name outside the fixed list is parsed and kept. `close` is not on that list, so it is
    // remembered apart and removes a header only when named. Malformed tokens are ignored
    // because `HeaderMap` only stores valid `HeaderName`s, so they cannot match any header.
    let mut named: Vec<HeaderName> = Vec::new();
    let mut close_named = false;
    for token in crate::header_tokens(headers, CONNECTION) {
        if token.eq_ignore_ascii_case(b"close") {
            close_named = true;
        } else if !HOP_BY_HOP
            .iter()
            .any(|name| token.eq_ignore_ascii_case(name.as_str().as_bytes()))
            && let Ok(name) = HeaderName::from_bytes(token)
        {
            named.push(name);
        }
    }
    if close_named {
        headers.remove("close");
    }
    for name in named.iter().chain(HOP_BY_HOP.iter()) {
        headers.remove(name);
    }
}

/// Checked at compile time: these travel into the response body and the connection task.
const _: () = {
    const fn assert_send<T: Send>() {}
    assert_send::<Conn>();
    assert_send::<Exchange>();
    assert_send::<Error>();
    assert_send::<RequestBody>();
    assert_send::<Chunk>();
};

#[cfg(test)]
mod tests;
