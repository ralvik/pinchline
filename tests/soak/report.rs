//! The table a run prints and the per-stream slopes drawn from it.
#![expect(
    clippy::cast_precision_loss,
    reason = "byte and stream counts are far below the range where an f64 loses integers"
)]

use crate::measure::{Queued, SocketMemory};
use crate::roles::{HEALTHY_CHUNK, Kind};
use crate::scenario::Settings;

/// The readings of one opening and closing of `count` streams.
#[derive(Debug)]
pub struct Round {
    pub count: usize,
    /// Run again on the proxy of the round before.
    pub repeat: bool,
    pub resident_before: u64,
    /// Median over the plateau.
    pub resident_plateau: u64,
    /// `VmHWM`: the highest since the proxy started.
    pub resident_peak: u64,
    pub resident_after: u64,
    pub kernel_before: u64,
    pub kernel_plateau: u64,
    pub kernel_after: u64,
    pub sockets: SocketMemory,
    pub queued: Queued,
    pub descriptors_before: usize,
    pub descriptors_plateau: usize,
    pub descriptors_after: usize,
    /// Chunks per second and stream the clients received; zero for stalled streams.
    pub delivered: f64,
}

impl Round {
    /// Resident bytes the plateau added, per stream.
    pub fn per_stream_resident(&self) -> f64 {
        (self.resident_plateau as f64 - self.resident_before as f64) / self.count as f64
    }
}

/// Least-squares slope of `bytes` per stream, over first rounds only.
///
/// The intercept takes the fixed cost, so the slope is what one more stream costs.
pub fn slope(rounds: &[Round], bytes: impl Fn(&Round) -> u64) -> f64 {
    let points: Vec<(f64, f64)> = rounds
        .iter()
        .filter(|round| !round.repeat)
        .map(|round| (round.count as f64, bytes(round) as f64))
        .collect();
    let n = points.len() as f64;
    let mean_x = points.iter().map(|point| point.0).sum::<f64>() / n;
    let mean_y = points.iter().map(|point| point.1).sum::<f64>() / n;
    let covariance: f64 = points
        .iter()
        .map(|(x, y)| (x - mean_x) * (y - mean_y))
        .sum();
    let variance: f64 = points.iter().map(|(x, _)| (x - mean_x).powi(2)).sum();
    if variance > 0.0 {
        covariance / variance
    } else {
        0.0
    }
}

fn mib(bytes: u64) -> String {
    format!("{:.1}", bytes as f64 / (1024.0 * 1024.0))
}

/// `bytes` per stream of `round`, in KiB.
fn each(bytes: f64, round: &Round) -> String {
    format!("{:.1}", bytes / round.count as f64 / 1024.0)
}

type Cell = Box<dyn Fn(&Round) -> String>;

/// The lines of the table: a name and how to read it from a round.
fn rows() -> Vec<(&'static str, Cell)> {
    vec![
        (
            "proxy VmRSS before (MiB)",
            Box::new(|r| mib(r.resident_before)),
        ),
        (
            "proxy VmRSS plateau (MiB)",
            Box::new(|r| mib(r.resident_plateau)),
        ),
        (
            "proxy VmHWM since start (MiB)",
            Box::new(|r| mib(r.resident_peak)),
        ),
        (
            "proxy VmRSS after (MiB)",
            Box::new(|r| mib(r.resident_after)),
        ),
        (
            "proxy VmRSS added per stream (KiB)",
            Box::new(|r| format!("{:.1}", r.per_stream_resident() / 1024.0)),
        ),
        (
            "host kernel TCP before (MiB)",
            Box::new(|r| mib(r.kernel_before)),
        ),
        (
            "host kernel TCP plateau (MiB)",
            Box::new(|r| mib(r.kernel_plateau)),
        ),
        (
            "host kernel TCP after (MiB)",
            Box::new(|r| mib(r.kernel_after)),
        ),
        (
            "host sizing, with load, per stream (KiB)",
            Box::new(|r| each(r.kernel_plateau as f64 - r.kernel_before as f64, r)),
        ),
        (
            "proxy socket memory, client side (KiB)",
            Box::new(|r| each(r.sockets.client_side as f64, r)),
        ),
        (
            "proxy socket memory, engine side (KiB)",
            Box::new(|r| each(r.sockets.engine_side as f64, r)),
        ),
        (
            "proxy unacked to client per stream (KiB)",
            Box::new(|r| each(r.queued.to_clients as f64, r)),
        ),
        (
            "proxy unread from engine per stream (KiB)",
            Box::new(|r| each(r.queued.from_engines as f64, r)),
        ),
        (
            "proxy descriptors before",
            Box::new(|r| r.descriptors_before.to_string()),
        ),
        (
            "proxy descriptors plateau",
            Box::new(|r| r.descriptors_plateau.to_string()),
        ),
        (
            "proxy descriptors after",
            Box::new(|r| r.descriptors_after.to_string()),
        ),
        (
            "chunks/s received per stream",
            Box::new(|r| format!("{:.2}", r.delivered)),
        ),
    ]
}

pub fn print(kind: Kind, settings: Settings, tcp_mem: [u64; 3], rounds: &[Round]) {
    match kind {
        Kind::Healthy => eprintln!(
            "\n== healthy streams: {} chunks/s of {HEALTHY_CHUNK} bytes, {:?} plateau ==",
            settings.rate, settings.hold
        ),
        Kind::Stalled => eprintln!(
            "\n== stalled streams: client not reading, {:?} plateau ==",
            settings.hold
        ),
    }
    let rows = rows();
    let line = |name: &str, cell: &dyn Fn(&Round) -> String| {
        eprint!("{name:<43}");
        for round in rounds {
            eprint!("{:>14}", cell(round));
        }
        eprintln!();
    };
    line("streams", &|round| {
        let again = if round.repeat { " again" } else { "" };
        format!("{}{again}", round.count)
    });
    for (name, cell) in &rows {
        line(name, cell);
    }
    eprintln!(
        "an `again` column starts from the memory the allocator kept: compare its plateau, not \
         its increase"
    );
    eprintln!(
        "host kernel TCP counts every end of every connection, the load generator's included: it \
         sizes this test host, not the proxy. The proxy socket rows are the buffer memory of its \
         own sockets, without the socket structures (slab)."
    );
    eprintln!(
        "slope over the stream counts: proxy VmRSS {:.1} KiB/stream, host kernel TCP with load \
         {:.1} KiB/stream",
        slope(rounds, |round| round.resident_plateau) / 1024.0,
        slope(rounds, |round| round.kernel_plateau) / 1024.0,
    );
    let [low, pressure, max] = tcp_mem;
    eprintln!(
        "net.ipv4.tcp_mem: low {} MiB, pressure {} MiB, max {} MiB",
        mib(low),
        mib(pressure),
        mib(max)
    );
    if rounds.iter().any(|round| round.kernel_plateau >= pressure) {
        eprintln!(
            "WARNING: the kernel was under TCP memory pressure; its figures are lower than on a \
             host with a higher tcp_mem"
        );
    }
}
