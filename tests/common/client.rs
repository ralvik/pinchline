//! The raw HTTP/1.1 client: sends exact bytes and reads heads, bodies and chunks back, the way
//! hyper refuses to let a test see them.

use std::io;
use std::net::SocketAddr;
use std::time::Duration;

use socket2::SockRef;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpSocket, TcpStream};
use tokio::time::{Instant, MissedTickBehavior, interval, timeout};

use super::{IO_TIMEOUT, SizePadding, encode_chunk, find, parse_chunk_size};

/// A parsed response head.
#[derive(Clone, Debug)]
pub struct Head {
    /// Status code.
    pub status: u16,
    /// Headers in wire order, names lowercased.
    pub headers: Vec<(String, String)>,
    /// The exact bytes of the head, final blank line included.
    pub raw: Vec<u8>,
}

impl Head {
    /// Value of the first header called `name` (case-insensitive).
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(key, _)| key.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.as_str())
    }
}

/// A chat completion request for model `m`, streaming or not.
pub fn chat_request(stream: bool) -> Vec<u8> {
    let body = format!(r#"{{"model":"m","stream":{stream}}}"#);
    RawClient::request(
        "POST",
        "/v1/chat/completions",
        &[("host", "p"), ("content-type", "application/json")],
        Some(body.as_bytes()),
    )
}

/// A raw HTTP/1.1 client on a `TcpStream`. Reads are bounded by [`IO_TIMEOUT`] by default.
#[derive(Debug)]
pub struct RawClient {
    stream: TcpStream,
    /// Bytes read from the socket and not yet handed out.
    buf: Vec<u8>,
    io_timeout: Duration,
    /// When the first byte arrived from the socket, taken right after the read that got it.
    first_byte_at: Option<Instant>,
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

impl RawClient {
    /// Connects to `addr`.
    pub async fn connect(addr: SocketAddr) -> io::Result<Self> {
        Ok(Self::from_stream(TcpStream::connect(addr).await?))
    }

    /// Connects with `SO_RCVBUF` set before the handshake.
    ///
    /// Linux doubles the value it is given, other systems may round it: compare with `>=`.
    pub async fn connect_with_recv_buffer(addr: SocketAddr, bytes: u32) -> io::Result<Self> {
        let socket = if addr.is_ipv4() {
            TcpSocket::new_v4()?
        } else {
            TcpSocket::new_v6()?
        };
        socket.set_recv_buffer_size(bytes)?;
        Ok(Self::from_stream(socket.connect(addr).await?))
    }

    fn from_stream(stream: TcpStream) -> Self {
        Self {
            stream,
            buf: Vec::new(),
            io_timeout: IO_TIMEOUT,
            first_byte_at: None,
        }
    }

    /// Sets the timeout bound for subsequent reads on this client.
    pub fn set_timeout(&mut self, timeout: Duration) {
        self.io_timeout = timeout;
    }

    /// Address of the local end.
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.stream.local_addr()
    }

    /// `SO_RCVBUF` as the kernel reports it.
    pub fn recv_buffer_size(&self) -> io::Result<usize> {
        SockRef::from(&self.stream).recv_buffer_size()
    }

    /// A textual request. `body` adds `content-length`; no body adds none.
    pub fn request(
        method: &str,
        path: &str,
        headers: &[(&str, &str)],
        body: Option<&[u8]>,
    ) -> Vec<u8> {
        let mut out = format!("{method} {path} HTTP/1.1\r\n");
        for (name, value) in headers {
            out.extend([name, ": ", value, "\r\n"]);
        }
        if let Some(body) = body {
            out.extend(["content-length: ", &body.len().to_string(), "\r\n"]);
        }
        out.push_str("\r\n");
        let mut bytes = out.into_bytes();
        bytes.extend_from_slice(body.unwrap_or_default());
        bytes
    }

    /// A textual request with `transfer-encoding: chunked`, one chunk per element.
    pub fn request_chunked(
        method: &str,
        path: &str,
        headers: &[(&str, &str)],
        chunks: &[&[u8]],
    ) -> Vec<u8> {
        let mut out = format!("{method} {path} HTTP/1.1\r\n");
        for (name, value) in headers {
            out.extend([name, ": ", value, "\r\n"]);
        }
        out.push_str("transfer-encoding: chunked\r\n\r\n");
        let mut bytes = out.into_bytes();
        for chunk in chunks.iter().filter(|chunk| !chunk.is_empty()) {
            bytes.extend_from_slice(&encode_chunk(chunk));
        }
        bytes.extend_from_slice(b"0\r\n\r\n");
        bytes
    }

    /// Writes all of `bytes`.
    pub async fn send(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.stream.write_all(bytes).await
    }

    /// Writes some of `bytes` and returns how many the kernel took.
    pub async fn send_some(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.stream.write(bytes).await
    }

    /// Sends a byte every 100 ms, a tenth of the second a silent client is given.
    ///
    /// # Errors
    /// A write failed; it never returns otherwise.
    pub async fn trickle(&mut self) -> io::Error {
        let mut ticks = interval(Duration::from_millis(100));
        loop {
            ticks.tick().await;
            if let Err(err) = self.send(b"a").await {
                return err;
            }
        }
    }

    /// When the first byte of the connection arrived, if one has.
    ///
    /// Taken in the client right after the socket read that returned it, so it is the earliest
    /// instant the client can know of; a test uses it as the start of a slow read (`t0`).
    pub fn first_byte_at(&self) -> Option<Instant> {
        self.first_byte_at
    }

    /// Bytes read from the socket and not yet handed out.
    pub fn buffered(&self) -> usize {
        self.buf.len()
    }

    /// One read from the socket into the buffer; zero means end of file.
    async fn fill(&mut self) -> io::Result<usize> {
        let limit = self.io_timeout;
        let n = timeout(limit, self.stream.read_buf(&mut self.buf))
            .await
            .map_err(|_ignored| {
                io::Error::new(io::ErrorKind::TimedOut, format!("no data within {limit:?}"))
            })??;
        self.note_arrival(n);
        Ok(n)
    }

    fn note_arrival(&mut self, n: usize) {
        if n > 0 && self.first_byte_at.is_none() {
            self.first_byte_at = Some(Instant::now());
        }
    }

    /// Reads `total` bytes at a cadence: at most `slice` bytes leave the socket per tick of
    /// `every`, through one fixed buffer of `slice` bytes.
    ///
    /// The ticks are a cadence, not a wait for an event: the first one is immediate, and a late
    /// tick delays the next ones instead of bursting. Bytes already buffered by an earlier read
    /// count first, without a tick. Each socket read is bounded by the client's timeout.
    /// Cancel-safe: what was read stays buffered for the next read, so a test can stop a slow
    /// read and then collect everything with [`RawClient::read_until_end`].
    ///
    /// # Errors
    /// The connection ended before `total` bytes, or a read failed or timed out.
    pub async fn read_paced(
        &mut self,
        slice: usize,
        every: Duration,
        total: usize,
    ) -> io::Result<Vec<u8>> {
        assert!(slice > 0, "read_paced needs a slice above zero");
        let mut chunk = vec![0_u8; slice];
        let mut ticker = interval(every);
        ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let limit = self.io_timeout;
        while self.buf.len() < total {
            ticker.tick().await;
            let n = timeout(limit, self.stream.read(&mut chunk))
                .await
                .map_err(|_ignored| {
                    io::Error::new(io::ErrorKind::TimedOut, format!("no data within {limit:?}"))
                })??;
            if n == 0 {
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
            self.note_arrival(n);
            self.buf.extend_from_slice(&chunk[..n]);
        }
        Ok(self.buf.drain(..total).collect())
    }

    async fn read_line(&mut self) -> io::Result<Vec<u8>> {
        loop {
            if let Some(pos) = find(&self.buf, b"\r\n") {
                let mut line: Vec<u8> = self.buf.drain(..pos + 2).collect();
                line.truncate(pos);
                return Ok(line);
            }
            if self.fill().await? == 0 {
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
        }
    }

    /// Reads and parses a response head; bytes past it stay buffered.
    pub async fn read_head(&mut self) -> io::Result<Head> {
        let end = loop {
            if let Some(pos) = find(&self.buf, b"\r\n\r\n") {
                break pos + 4;
            }
            if self.fill().await? == 0 {
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
        };
        let raw: Vec<u8> = self.buf.drain(..end).collect();
        let text = std::str::from_utf8(&raw).map_err(|_ignored| invalid("head is not UTF-8"))?;
        let mut lines = text.trim_end_matches("\r\n").split("\r\n");
        let status = lines
            .next()
            .and_then(|line| line.split(' ').nth(1))
            .and_then(|code| code.parse().ok())
            .ok_or_else(|| invalid("bad status line"))?;
        let headers = lines
            .map(|line| {
                let (name, value) = line
                    .split_once(':')
                    .ok_or_else(|| invalid("header line without a colon"))?;
                Ok((name.trim().to_ascii_lowercase(), value.trim().to_owned()))
            })
            .collect::<io::Result<Vec<_>>>()?;
        Ok(Head {
            status,
            headers,
            raw,
        })
    }

    /// Reads exactly `n` bytes.
    pub async fn read_exact(&mut self, n: usize) -> io::Result<Vec<u8>> {
        while self.buf.len() < n {
            if self.fill().await? == 0 {
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
        }
        Ok(self.buf.drain(..n).collect())
    }

    /// Reads the body announced by `content-length` (none announced means empty).
    pub async fn read_body_content_length(&mut self, head: &Head) -> io::Result<Vec<u8>> {
        let len = match head.header("content-length") {
            Some(value) => value
                .parse()
                .map_err(|_ignored| invalid("content-length is not a number"))?,
            None => 0,
        };
        self.read_exact(len).await
    }

    /// Decodes one chunk; `None` after the terminating chunk and its trailers.
    pub async fn read_chunk(&mut self) -> io::Result<Option<Vec<u8>>> {
        let line = self.read_line().await?;
        let size = parse_chunk_size(&line, SizePadding::Trimmed)
            .map_err(|_ignored| invalid("chunk size is not UTF-8"))?
            .map_err(|_ignored| invalid("chunk size is not hex"))?;
        if size == 0 {
            while !self.read_line().await?.is_empty() {}
            return Ok(None);
        }
        let data = self.read_exact(size).await?;
        if self.read_exact(2).await? != b"\r\n" {
            return Err(invalid("chunk not followed by CRLF"));
        }
        Ok(Some(data))
    }

    /// Up to `max` bytes: what is buffered, else one read. Empty means end of file.
    pub async fn read_some(&mut self, max: usize) -> io::Result<Vec<u8>> {
        if self.buf.is_empty() {
            self.fill().await?;
        }
        let n = max.min(self.buf.len());
        Ok(self.buf.drain(..n).collect())
    }

    /// Reads until the connection ends, keeping what arrived before an error.
    ///
    /// The second element is the kind of the error that ended it, `None` for a clean `FIN`.
    pub async fn read_until_end(&mut self) -> (Vec<u8>, Option<io::ErrorKind>) {
        let end = loop {
            match self.fill().await {
                Ok(0) => break None,
                Ok(_) => {}
                Err(err) => break Some(err.kind()),
            }
        };
        (std::mem::take(&mut self.buf), end)
    }

    /// Reads until `FIN`.
    ///
    /// # Errors
    /// Any error that ends the connection other than a clean `FIN`; the bytes are lost, use
    /// [`RawClient::read_until_end`] to keep them.
    pub async fn read_to_end(&mut self) -> io::Result<Vec<u8>> {
        match self.read_until_end().await {
            (data, None) => Ok(data),
            (_, Some(kind)) => Err(kind.into()),
        }
    }

    /// Shuts down the write side: the peer sees `FIN`, reads stay possible.
    pub async fn half_close(&mut self) -> io::Result<()> {
        self.stream.shutdown().await
    }

    /// Normal close.
    ///
    /// The kernel sends a reset instead of `FIN` if unread data is still in the receive buffer.
    pub async fn close(mut self) -> io::Result<()> {
        self.stream.shutdown().await
    }

    /// Abortive close: zero linger, the peer sees a reset.
    ///
    /// A connection the peer has already reset is closed abortively by then, so it counts as
    /// done. That case needs handling because macOS refuses any `setsockopt` with `EINVAL` once
    /// both directions of the socket are shut, which a received reset does; Linux accepts it.
    ///
    /// # Errors
    /// The zero linger could not be set on a connection that was not already reset.
    pub fn close_abrupt(self) -> io::Result<()> {
        match self.stream.set_zero_linger() {
            Err(err) if err.kind() == io::ErrorKind::InvalidInput => {
                match self.stream.take_error() {
                    Ok(Some(pending)) if pending.kind() == io::ErrorKind::ConnectionReset => Ok(()),
                    _ => Err(err),
                }
            }
            other => other,
        }
    }
}
