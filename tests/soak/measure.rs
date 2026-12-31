//! What is read from `/proc`, from `ss` and from the admin listener.

use std::collections::HashSet;
use std::io::{Read as _, Write as _};
use std::net::{SocketAddr, TcpStream};
use std::process::Command;
use std::time::{Duration, Instant};

use crate::common::TestResult;

/// How often [`wait_for`] looks again.
const POLL: Duration = Duration::from_millis(250);

/// Calls `check` until it returns a value; fails after `limit`.
///
/// `check` returns `Err` with what it saw, which the failure reports.
pub fn wait_for<T>(
    what: &str,
    limit: Duration,
    mut check: impl FnMut() -> TestResult<Result<T, String>>,
) -> TestResult<T> {
    let deadline = Instant::now() + limit;
    loop {
        match check()? {
            Ok(value) => return Ok(value),
            Err(seen) if Instant::now() > deadline => {
                return Err(format!("after {limit:?}, still not {what}: {seen}").into());
            }
            Err(_) => std::thread::sleep(POLL),
        }
    }
}

/// A `kB` field of `/proc/<pid>/status`, in bytes.
pub fn status_bytes(pid: u32, field: &str) -> TestResult<u64> {
    let status = std::fs::read_to_string(format!("/proc/{pid}/status"))?;
    let value = status
        .lines()
        .find_map(|line| line.strip_prefix(field)?.strip_prefix(':'))
        .and_then(|value| value.trim().strip_suffix("kB"))
        .ok_or_else(|| format!("no {field} for process {pid}"))?;
    Ok(value.trim().parse::<u64>()? * 1024)
}

pub fn descriptors(pid: u32) -> TestResult<usize> {
    Ok(std::fs::read_dir(format!("/proc/{pid}/fd"))?.count())
}

pub fn page_bytes() -> TestResult<u64> {
    let maps = std::fs::read_to_string("/proc/self/smaps")?;
    let kib: u64 = maps
        .lines()
        .find_map(|line| line.strip_prefix("KernelPageSize:"))
        .and_then(|value| value.trim().strip_suffix("kB"))
        .ok_or("no KernelPageSize in /proc/self/smaps")?
        .trim()
        .parse()?;
    Ok(kib * 1024)
}

/// TCP buffer memory of the whole host, in bytes.
///
/// `mem` of `/proc/net/sockstat` is host-wide, not limited to this network namespace, and counts
/// both ends of every connection, those of the load generator included.
pub fn kernel_tcp_bytes(page: u64) -> TestResult<u64> {
    let sockstat = std::fs::read_to_string("/proc/net/sockstat")?;
    let mut fields = sockstat
        .lines()
        .find_map(|line| line.strip_prefix("TCP:"))
        .ok_or("no TCP line in /proc/net/sockstat")?
        .split_whitespace();
    fields.find(|field| *field == "mem");
    let pages: u64 = fields.next().ok_or("no TCP mem in sockstat")?.parse()?;
    Ok(pages * page)
}

/// `net.ipv4.tcp_mem` in bytes: low, pressure and maximum.
pub fn tcp_mem_bytes(page: u64) -> TestResult<[u64; 3]> {
    let text = std::fs::read_to_string("/proc/sys/net/ipv4/tcp_mem")?;
    let pages = text
        .split_whitespace()
        .map(str::parse)
        .collect::<Result<Vec<u64>, _>>()?;
    let [low, pressure, max] = pages[..] else {
        return Err("tcp_mem does not hold three values".into());
    };
    Ok([low * page, pressure * page, max * page])
}

/// Kernel buffer memory of the proxy's own stream sockets, in bytes.
#[derive(Clone, Copy, Debug, Default)]
pub struct SocketMemory {
    /// Of the connections accepted from clients.
    pub client_side: u64,
    /// Of the connections to the engines.
    pub engine_side: u64,
}

impl SocketMemory {
    pub fn total(self) -> u64 {
        self.client_side + self.engine_side
    }
}

/// Reads with `ss` the buffer memory of the proxy's stream sockets.
///
/// Per socket it is `r + w + f` of `skmem`: data queued for reading, data queued for sending and
/// the memory reserved ahead of use. The socket structures themselves are slab memory and are
/// not counted.
///
/// # Errors
///
/// Fails if `ss` cannot run, or if either side does not list exactly `streams` sockets.
pub fn socket_memory(
    listen: SocketAddr,
    engines: &[SocketAddr],
    streams: usize,
) -> TestResult<SocketMemory> {
    let accepted = format!("sport = :{}", listen.port());
    let dialed = engines
        .iter()
        .map(|engine| format!("dport = :{}", engine.port()))
        .collect::<Vec<_>>()
        .join(" or ");
    Ok(SocketMemory {
        client_side: matching_socket_memory(&accepted, streams)?,
        engine_side: matching_socket_memory(&dialed, streams)?,
    })
}

/// The `r + w + f` sum over the established sockets that match `filter`, `count` of them.
fn matching_socket_memory(filter: &str, count: usize) -> TestResult<u64> {
    let output = Command::new("ss")
        .args(["-tmnHO", "state", "established", "("])
        .args(filter.split(' '))
        .arg(")")
        .output()
        .map_err(|error| format!("cannot run `ss` (package iproute2): {error}"))?;
    if !output.status.success() {
        let error = String::from_utf8_lossy(&output.stderr);
        return Err(format!("`ss` failed on `{filter}`: {error}").into());
    }
    let mut sockets = 0;
    let mut bytes = 0;
    for line in String::from_utf8(output.stdout)?.lines() {
        let memory = line
            .split_once("skmem:(")
            .and_then(|(_, rest)| rest.split_once(')'))
            .ok_or_else(|| format!("no skmem in `{line}`"))?
            .0;
        for field in memory.split(',') {
            let digits = field
                .find(|c: char| c.is_ascii_digit())
                .unwrap_or(field.len());
            let (name, value) = field.split_at(digits);
            if matches!(name, "r" | "w" | "f") {
                bytes += value.parse::<u64>()?;
            }
        }
        sockets += 1;
    }
    if sockets != count {
        return Err(format!("`ss` lists {sockets} sockets for `{filter}`, not {count}").into());
    }
    Ok(bytes)
}

/// Bytes queued in the proxy's own sockets.
#[derive(Clone, Copy, Debug, Default)]
pub struct Queued {
    /// Sent towards clients and not yet acknowledged.
    pub to_clients: u64,
    /// Received from engines and not yet read.
    pub from_engines: u64,
}

/// Sums the queues of the IPv4 sockets that process `pid` holds.
pub fn queued(pid: u32, listen: SocketAddr, engines: &[SocketAddr]) -> TestResult<Queued> {
    let mut inodes = HashSet::new();
    for entry in std::fs::read_dir(format!("/proc/{pid}/fd"))? {
        // A descriptor closed since the listing is not one of the sockets being summed.
        let Ok(target) = std::fs::read_link(entry?.path()) else {
            continue;
        };
        if let Some(inode) = target
            .to_str()
            .and_then(|name| name.strip_prefix("socket:["))
            .and_then(|name| name.strip_suffix(']'))
        {
            inodes.insert(inode.to_owned());
        }
    }
    let port = |address: &str| -> Option<u16> {
        u16::from_str_radix(address.rsplit_once(':')?.1, 16).ok()
    };
    let mut queued = Queued::default();
    for line in std::fs::read_to_string("/proc/net/tcp")?.lines().skip(1) {
        let fields: Vec<&str> = line.split_whitespace().collect();
        if fields.len() < 10 || !inodes.contains(fields[9]) {
            continue;
        }
        let (send, receive) = fields[4].split_once(':').ok_or("no queues")?;
        let remote = port(fields[2]).ok_or("no remote port")?;
        if engines.iter().any(|engine| engine.port() == remote) {
            queued.from_engines += u64::from_str_radix(receive, 16)?;
        } else if port(fields[1]) == Some(listen.port()) {
            queued.to_clients += u64::from_str_radix(send, 16)?;
        }
    }
    Ok(queued)
}

/// What `/metrics` says about open and ended streams.
#[derive(Debug)]
pub struct Scrape {
    pub connections: u64,
    pub in_flight: u64,
    /// Requests that have ended, whatever their outcome.
    pub ended: u64,
    /// The non-zero series of ended requests, for a failure message.
    pub outcomes: String,
}

/// Reads `/metrics` of the admin listener.
pub fn scrape(admin: SocketAddr) -> TestResult<Scrape> {
    let limit = Duration::from_secs(10);
    let mut stream = TcpStream::connect_timeout(&admin, limit)?;
    stream.set_read_timeout(Some(limit))?;
    stream.set_write_timeout(Some(limit))?;
    stream.write_all(b"GET /metrics HTTP/1.1\r\nhost: s\r\nconnection: close\r\n\r\n")?;
    let mut text = String::new();
    stream.read_to_string(&mut text)?;
    if !text.starts_with("HTTP/1.1 200") {
        return Err(format!("the scrape failed: {text}").into());
    }
    let sum = |name: &str| -> TestResult<u64> {
        let mut total = 0;
        let mut found = false;
        for line in text.lines() {
            let Some(rest) = line.strip_prefix(name) else {
                continue;
            };
            if !rest.starts_with([' ', '{']) {
                continue;
            }
            let value = rest.rsplit(' ').next().ok_or("a series has no value")?;
            total += value.parse::<u64>()?;
            found = true;
        }
        if found {
            Ok(total)
        } else {
            Err(format!("no series {name}").into())
        }
    };
    Ok(Scrape {
        connections: sum("pinchline_connections_active")?,
        in_flight: sum("pinchline_requests_in_flight")?,
        ended: sum("pinchline_requests_total")?,
        outcomes: text
            .lines()
            .filter(|line| line.starts_with("pinchline_requests_total{") && !line.ends_with(" 0"))
            .collect::<Vec<_>>()
            .join("; "),
    })
}
