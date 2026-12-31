//! Tools shared by the tests of a running proxy: signals, a bounded HTTP/1.1 connection and the
//! upstreams the proxy is pointed at.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::process::{Child, Command, ExitStatus};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, mpsc};
use std::time::{Duration, Instant};

use super::EVENT_TIMEOUT;

/// Sends `signal` to the process `pid` with the system `kill`.
pub(super) fn send_signal_to(pid: u32, signal: &str) -> Result<(), String> {
    let status = Command::new("kill")
        .arg(format!("-{signal}"))
        .arg(pid.to_string())
        .status()
        .map_err(|e| e.to_string())?;
    status
        .success()
        .then_some(())
        .ok_or_else(|| format!("kill -{signal} failed: {status}"))
}

/// A running proxy whose output nothing here reads, killed and reaped on drop.
pub(super) struct Running(pub(super) Child);

impl Running {
    pub(super) fn signal(&self, signal: &str) -> Result<(), String> {
        send_signal_to(self.0.id(), signal)
    }

    pub(super) fn has_exited(&mut self) -> Result<bool, String> {
        Ok(self.0.try_wait().map_err(|e| e.to_string())?.is_some())
    }

    /// Waits for the process to end on its own, without reading anything of it.
    pub(super) fn exit(&mut self) -> Result<ExitStatus, String> {
        let deadline = Instant::now() + EVENT_TIMEOUT;
        loop {
            if let Some(status) = self.0.try_wait().map_err(|e| e.to_string())? {
                return Ok(status);
            }
            if Instant::now() >= deadline {
                return Err("the proxy did not exit".to_owned());
            }
            // A child has no wait with a timeout, so its end is polled.
            std::thread::sleep(Duration::from_millis(10));
        }
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// Connects to `addr` within [`EVENT_TIMEOUT`].
pub(super) fn connect(addr: SocketAddr) -> Result<TcpStream, String> {
    TcpStream::connect_timeout(&addr, EVENT_TIMEOUT).map_err(|e| format!("connect {addr}: {e}"))
}

/// One side of an HTTP/1.1 connection with bounded reads and writes.
///
/// Bodies are framed by `content-length`.
pub(super) struct Connection(BufReader<TcpStream>);

impl Connection {
    fn new(stream: TcpStream) -> Result<Self, String> {
        stream
            .set_read_timeout(Some(EVENT_TIMEOUT))
            .and_then(|()| stream.set_write_timeout(Some(EVENT_TIMEOUT)))
            .map_err(|e| e.to_string())?;
        Ok(Self(BufReader::new(stream)))
    }

    pub(super) fn open(addr: SocketAddr) -> Result<Self, String> {
        Self::new(connect(addr)?)
    }

    pub(super) fn send(&mut self, message: &str) -> Result<(), String> {
        self.0
            .get_mut()
            .write_all(message.as_bytes())
            .map_err(|e| format!("not sent: {e}"))
    }

    /// The first line and the body of the next message.
    fn receive(&mut self) -> Result<(String, String), String> {
        let mut first = String::new();
        let mut length = 0;
        loop {
            let mut line = String::new();
            let read = self
                .0
                .read_line(&mut line)
                .map_err(|e| format!("no message within {EVENT_TIMEOUT:?}: {e}"))?;
            if read == 0 {
                return Err(format!("closed inside a head that began {first:?}"));
            }
            if line == "\r\n" {
                break;
            }
            if let Some((name, value)) = line.split_once(':')
                && name.eq_ignore_ascii_case("content-length")
            {
                length = value.trim().parse().map_err(|e| format!("{line}: {e}"))?;
            }
            if first.is_empty() {
                first = line;
            }
        }
        let mut body = vec![0; length];
        self.0
            .read_exact(&mut body)
            .map_err(|e| format!("no body: {e}"))?;
        Ok((first, String::from_utf8_lossy(&body).into_owned()))
    }

    /// The status and the body of the next response.
    pub(super) fn response(&mut self) -> Result<(u16, String), String> {
        let (first, body) = self.receive()?;
        let status = first
            .split(' ')
            .nth(1)
            .and_then(|code| code.parse().ok())
            .ok_or_else(|| format!("no status in {first:?}"))?;
        Ok((status, body))
    }

    /// Sends `request` and returns the status and body of the answer.
    pub(super) fn exchange(&mut self, request: &str) -> Result<(u16, String), String> {
        self.send(request)?;
        self.response()
    }

    /// The value of `series` in `/metrics`, read over this admin connection.
    pub(super) fn sample(&mut self, series: &str) -> Result<u64, String> {
        let (status, text) = self.exchange("GET /metrics HTTP/1.1\r\nhost: t\r\n\r\n")?;
        if status != 200 {
            return Err(format!("GET /metrics answered {status}"));
        }
        text.lines()
            .find_map(|line| line.strip_prefix(series)?.strip_prefix(' '))
            .and_then(|value| value.parse().ok())
            .ok_or_else(|| format!("no {series} in {text}"))
    }
}

/// A chat request for `model` that leaves the connection open.
pub(super) fn chat(model: &str) -> String {
    let body = format!("{{\"model\":\"{model}\"}}");
    format!(
        "POST /v1/chat/completions HTTP/1.1\r\nhost: t\r\ncontent-type: application/json\r\n\
         content-length: {}\r\n\r\n{body}",
        body.len()
    )
}

/// An upstream that answers every request `200 ok`.
pub(super) fn answering_upstream() -> Result<SocketAddr, String> {
    let listener = TcpListener::bind("127.0.0.1:0").map_err(|e| e.to_string())?;
    let addr = listener.local_addr().map_err(|e| e.to_string())?;
    // Ends with the test process.
    std::thread::spawn(move || {
        for stream in listener.incoming().map_while(Result::ok) {
            // A failure shows in the client of the proxy, which gets no `200`.
            let _ = Connection::new(stream).and_then(|mut connection| {
                connection.receive()?;
                connection
                    .send("HTTP/1.1 200 OK\r\ncontent-length: 2\r\nconnection: close\r\n\r\nok")
            });
        }
    });
    Ok(addr)
}

/// An upstream that accepts connections and never answers them, so a request sent through the
/// proxy stays in flight for as long as the test lasts.
pub(super) struct SilentUpstream {
    pub(super) addr: SocketAddr,
    pub(super) accepted: mpsc::Receiver<()>,
    stop: Arc<AtomicBool>,
}

impl SilentUpstream {
    pub(super) fn start() -> Result<Self, String> {
        let listener = TcpListener::bind("127.0.0.1:0").map_err(|e| e.to_string())?;
        listener.set_nonblocking(true).map_err(|e| e.to_string())?;
        let addr = listener.local_addr().map_err(|e| e.to_string())?;
        let (tell, accepted) = mpsc::sync_channel(8);
        let stop = Arc::new(AtomicBool::new(false));
        let stopped = Arc::clone(&stop);
        // Holds every accepted socket open until the test is over, then lets them go.
        std::thread::spawn(move || {
            let mut held = Vec::new();
            while !stopped.load(Ordering::Acquire) {
                match listener.accept() {
                    Ok((socket, _peer)) => {
                        held.push(socket);
                        let _ = tell.try_send(());
                    }
                    Err(_) => std::thread::sleep(Duration::from_millis(10)),
                }
            }
        });
        Ok(Self {
            addr,
            accepted,
            stop,
        })
    }
}

impl Drop for SilentUpstream {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
    }
}
