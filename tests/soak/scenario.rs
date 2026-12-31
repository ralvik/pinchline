//! One measurement: the proxy between two engines and the clients, at several stream counts.
//!
//! Each count gets a proxy of its own, so that the difference between the counts is the cost of
//! the streams and not of memory the allocator kept from an earlier count. The largest count is
//! then run again on the same proxy: kept memory is reused by the second run, a leak adds to it.
//! Two engines share the streams, so that one engine address does not take an ephemeral port of
//! the proxy for every stream of both runs.

use std::time::{Duration, Instant};

use pinchline::server::nofile_target;
use rlimit::Resource;

use crate::common::{ConfigBuilder, TestResult};
use crate::measure::{
    Queued, descriptors, kernel_tcp_bytes, page_bytes, queued, scrape, socket_memory, status_bytes,
    tcp_mem_bytes, wait_for,
};
use crate::process::{Proxy, Worker};
use crate::report::{self, Round};
use crate::roles::{ADDR_ENV, COUNT_ENV, HEALTHY_CHUNK, KIND_ENV, Kind, RATE_ENV};

/// Ceiling on the resident set a healthy stream may add to the proxy.
const HEALTHY_RESIDENT_BOUND: u64 = 128 * 1024;
/// Ceiling on the resident set a stalled stream may add to the proxy.
const STALLED_RESIDENT_BOUND: u64 = 256 * 1024;
/// Ceiling on the resident set and the socket buffers of one stream together.
const STREAM_MEMORY_BOUND: u64 = 512 * 1024;
/// Ceiling on the second plateau of a proxy, in percent of its first.
const REPEAT_PERCENT: u64 = 110;
/// Fewer streams than this and the fixed cost of the proxy hides the cost per stream.
const MIN_STREAMS: usize = 400;
/// Long enough that no stalled client is evicted while the plateau is sampled.
const STALL: Duration = Duration::from_hours(1);
/// Pause before the resident set of an idle proxy is read.
const SETTLE: Duration = Duration::from_secs(5);
/// Bound on a change that follows from something already done.
///
/// Closing the streams is one.
const CHANGE_LIMIT: Duration = Duration::from_mins(2);

/// What the environment asks for.
#[derive(Clone, Copy, Debug)]
pub struct Settings {
    pub streams: usize,
    pub rate: u32,
    pub hold: Duration,
}

fn from_env<T: std::str::FromStr>(name: &str, default: T) -> TestResult<T> {
    match std::env::var(name) {
        Ok(text) => text
            .parse()
            .map_err(|_ignored| format!("{name} is not a number: `{text}`").into()),
        Err(_unset) => Ok(default),
    }
}

impl Settings {
    fn read() -> TestResult<Self> {
        let settings = Self {
            streams: from_env("STREAMS", 10_000)?,
            rate: from_env("SOAK_RATE", 30)?,
            hold: Duration::from_secs(from_env("SOAK_HOLD_SECS", 15)?),
        };
        if settings.streams < MIN_STREAMS {
            return Err(format!("STREAMS must be at least {MIN_STREAMS}").into());
        }
        if settings.rate == 0 || settings.hold < Duration::from_secs(3) {
            return Err("SOAK_RATE must be at least 1 and SOAK_HOLD_SECS at least 3".into());
        }
        let needed = nofile_target(u32::try_from(settings.streams)?);
        let (_, hard) = Resource::NOFILE.get()?;
        if hard < needed {
            return Err(format!(
                "STREAMS={} needs {needed} descriptors in the proxy, the hard limit is {hard}",
                settings.streams
            )
            .into());
        }
        Ok(settings)
    }
}

/// Bound on opening or stalling `count` streams.
fn ramp_limit(count: usize) -> Duration {
    CHANGE_LIMIT + Duration::from_millis(20) * u32::try_from(count).unwrap_or(u32::MAX)
}

/// Waits until every stream is open, and fails at the first one that is not going to be.
fn wait_open(clients: &mut Worker, count: usize) -> TestResult {
    wait_for("all streams open", ramp_limit(count), || {
        let stats = Stats::ask(clients)?;
        stats.intact()?;
        Ok(if stats.open == count {
            Ok(())
        } else {
            Err(format!("{} of {count} open", stats.open))
        })
    })
}

pub fn measure(kind: Kind) -> TestResult {
    if cfg!(debug_assertions) {
        return Err("the measurements are only meaningful with `cargo test --release`".into());
    }
    let settings = Settings::read()?;
    let page = page_bytes()?;
    let limits = tcp_mem_bytes(page)?;

    let mut rounds = Vec::new();
    let outcome = run_rounds(kind, settings, page, &mut rounds);
    // Printed before any failure is reported: the figures of the rounds that ended still count.
    if !rounds.is_empty() {
        report::print(kind, settings, limits, &rounds);
    }
    outcome?;
    check_bounds(kind, &rounds)
}

/// Asserts the memory bounds on the largest count and on its repeat.
#[expect(
    clippy::cast_precision_loss,
    reason = "byte and stream counts are far below the range where an f64 loses integers"
)]
fn check_bounds(kind: Kind, rounds: &[Round]) -> TestResult {
    let first = rounds
        .iter()
        .rfind(|round| !round.repeat)
        .ok_or("no first round was run")?;
    let again = rounds
        .iter()
        .find(|round| round.repeat)
        .ok_or("no repeat round was run")?;
    let resident_bound = match kind {
        Kind::Healthy => HEALTHY_RESIDENT_BOUND,
        Kind::Stalled => STALLED_RESIDENT_BOUND,
    };
    let added = first.per_stream_resident();
    let slope = report::slope(rounds, |round| round.resident_plateau);
    assert!(
        added < resident_bound as f64 && slope < resident_bound as f64,
        "a stream adds {added:.0} resident bytes (slope {slope:.0}), the bound is {resident_bound}"
    );
    let buffers = first.sockets.total() as f64 / first.count as f64;
    // The slope leaves out the fixed cost of the process, which the bound per stream is not about.
    assert!(
        slope + buffers < STREAM_MEMORY_BOUND as f64,
        "a stream costs {slope:.0} resident bytes and {buffers:.0} of socket buffers, the bound \
         on both is {STREAM_MEMORY_BOUND}"
    );
    assert!(
        again.resident_plateau * 100 <= first.resident_plateau * REPEAT_PERCENT,
        "the repeat plateau is {} bytes, over {REPEAT_PERCENT} % of the first, {}",
        again.resident_plateau,
        first.resident_plateau
    );
    Ok(())
}

fn run_rounds(kind: Kind, settings: Settings, page: u64, rounds: &mut Vec<Round>) -> TestResult {
    for count in [settings.streams / 4, settings.streams / 2, settings.streams] {
        let mut rig = Rig::start(kind, settings, count, page)?;
        rounds.push(rig.round(false)?);
        if count == settings.streams {
            rounds.push(rig.round(true)?);
        }
    }
    Ok(())
}

/// A proxy with its engines, idle between rounds.
struct Rig {
    kind: Kind,
    settings: Settings,
    count: usize,
    page: u64,
    engines: Vec<Worker>,
    engine_addrs: Vec<std::net::SocketAddr>,
    proxy: Proxy,
}

impl Rig {
    fn start(kind: Kind, settings: Settings, count: usize, page: u64) -> TestResult<Self> {
        let env = [
            (KIND_ENV, kind.name().to_owned()),
            (RATE_ENV, settings.rate.to_string()),
        ];
        let mut engines = vec![
            Worker::spawn("engine", &env)?,
            Worker::spawn("engine", &env)?,
        ];
        let engine_addrs = engines
            .iter_mut()
            .map(|engine| Ok(engine.expect("listening")?.parse()?))
            .collect::<TestResult<Vec<std::net::SocketAddr>>>()?;
        let config = config(kind, count, &engine_addrs)?;
        let proxy = Proxy::start(kind.name(), &config)?;
        let mut rig = Self {
            kind,
            settings,
            count,
            page,
            engines,
            engine_addrs,
            proxy,
        };
        rig.warm_up()?;
        Ok(rig)
    }

    fn clients(&self, count: usize) -> TestResult<Worker> {
        let mut clients = Worker::spawn(
            "clients",
            &[
                (KIND_ENV, self.kind.name().to_owned()),
                (ADDR_ENV, self.proxy.addr.to_string()),
                (COUNT_ENV, count.to_string()),
            ],
        )?;
        clients.expect("started")?;
        Ok(clients)
    }

    /// One stream opened and closed, so that what the proxy sets up lazily is part of its start.
    fn warm_up(&mut self) -> TestResult {
        let mut client = self.clients(1)?;
        wait_open(&mut client, 1)?;
        client.ask("leave", "left")?;
        self.wait_idle()
    }

    fn wait_idle(&mut self) -> TestResult {
        let admin = self.proxy.admin;
        wait_for("idle", CHANGE_LIMIT, || {
            let seen = scrape(admin)?;
            Ok(if seen.connections == 0 && seen.in_flight == 0 {
                Ok(())
            } else {
                Err(format!("{seen:?}"))
            })
        })
    }

    /// Open connections and bytes written, over both engines.
    fn engine_stats(&mut self) -> TestResult<(usize, u64)> {
        let mut open = 0;
        let mut written = 0;
        for engine in &mut self.engines {
            let reply = engine.ask("stats", "stats")?;
            let (connections, bytes) = reply.split_once(' ').ok_or("bad engine stats")?;
            open += connections.parse::<usize>()?;
            written += bytes.parse::<u64>()?;
        }
        Ok((open, written))
    }

    /// Floods the stalled streams until the engines can write no more.
    fn stall(&mut self) -> TestResult {
        let (_, start) = self.engine_stats()?;
        for engine in &mut self.engines {
            engine.ask("go", "going")?;
        }
        // Under memory pressure the kernel may let a trickle through, which is still a plateau.
        let trickle = 256 * u64::try_from(self.count)?;
        let mut last = start;
        let mut quiet = 0;
        wait_for("the engines blocked", ramp_limit(self.count), || {
            std::thread::sleep(Duration::from_secs(1));
            let (_, written) = self.engine_stats()?;
            quiet = if written > start && written - last <= trickle {
                quiet + 1
            } else {
                0
            };
            let seen = format!("{} bytes written in the last second", written - last);
            last = written;
            Ok(if quiet >= 3 { Ok(()) } else { Err(seen) })
        })?;
        // Streams of a later round must not be let through before all of them are open.
        for engine in &mut self.engines {
            engine.ask("halt", "halted")?;
        }
        Ok(())
    }

    /// Opens the streams, samples the plateau, closes them and checks what is left.
    fn round(&mut self, repeat: bool) -> TestResult<Round> {
        let count = self.count;
        let pid = self.proxy.pid();
        self.wait_idle()?;
        std::thread::sleep(SETTLE);
        let ended_before = scrape(self.proxy.admin)?.ended;
        let descriptors_before = wait_for("a stable descriptor count", CHANGE_LIMIT, || {
            let first = descriptors(pid)?;
            std::thread::sleep(Duration::from_millis(500));
            let second = descriptors(pid)?;
            Ok(if first == second {
                Ok(first)
            } else {
                Err(format!("{first} then {second}"))
            })
        })?;
        let resident_before = status_bytes(pid, "VmRSS")?;
        let kernel_before = kernel_tcp_bytes(self.page)?;

        let mut clients = self.clients(count)?;
        wait_open(&mut clients, count)?;
        match self.kind {
            Kind::Healthy => std::thread::sleep(SETTLE),
            Kind::Stalled => self.stall()?,
        }
        clients.ask("mark", "marked")?;
        let marked = Instant::now();
        let samples = usize::try_from(self.settings.hold.as_secs())?;
        let mut resident = Vec::with_capacity(samples);
        let mut kernel = Vec::with_capacity(samples);
        for _ in 0..samples {
            std::thread::sleep(Duration::from_secs(1));
            resident.push(status_bytes(pid, "VmRSS")?);
            kernel.push(kernel_tcp_bytes(self.page)?);
        }
        let stats = Stats::ask(&mut clients)?;
        let delivered = self.check_plateau(&stats, ended_before, marked.elapsed())?;
        let descriptors_plateau = wait_for("two descriptors per stream", CHANGE_LIMIT, || {
            let now = descriptors(pid)?;
            Ok(if now == descriptors_before + 2 * count {
                Ok(now)
            } else {
                Err(format!("{now} with {descriptors_before} idle"))
            })
        })?;
        let sockets = socket_memory(self.proxy.addr, &self.engine_addrs, count)?;
        let queued: Queued = queued(pid, self.proxy.addr, &self.engine_addrs)?;
        let resident_peak = status_bytes(pid, "VmHWM")?;

        clients.ask("leave", "left")?;
        drop(clients);
        self.wait_idle()?;
        wait_for("every engine connection closed", CHANGE_LIMIT, || {
            let (open, _) = self.engine_stats()?;
            Ok(if open == 0 {
                Ok(())
            } else {
                Err(format!("{open} open"))
            })
        })?;
        let descriptors_after = wait_for("the descriptors released", CHANGE_LIMIT, || {
            let now = descriptors(pid)?;
            Ok(if now == descriptors_before {
                Ok(now)
            } else {
                Err(format!("{now}, {descriptors_before} before the streams"))
            })
        })?;
        std::thread::sleep(SETTLE);

        Ok(Round {
            count,
            repeat,
            resident_before,
            resident_plateau: median(resident),
            resident_peak,
            resident_after: status_bytes(pid, "VmRSS")?,
            kernel_before,
            kernel_plateau: median(kernel),
            kernel_after: kernel_tcp_bytes(self.page)?,
            sockets,
            queued,
            descriptors_before,
            descriptors_plateau,
            descriptors_after,
            delivered,
        })
    }

    /// Checks that every stream is still open and none has ended.
    ///
    /// Healthy streams must also have received data at the configured rate during `elapsed`, the
    /// time since the mark. Returns the chunks per second and stream that the clients received,
    /// zero for stalled streams.
    #[expect(
        clippy::cast_precision_loss,
        reason = "byte and stream counts are far below the range where an f64 loses integers"
    )]
    fn check_plateau(
        &mut self,
        stats: &Stats,
        ended_before: u64,
        elapsed: Duration,
    ) -> TestResult<f64> {
        let count = self.count;
        stats.intact()?;
        let proxy = scrape(self.proxy.admin)?;
        let expected = u64::try_from(count)?;
        if proxy.connections != expected
            || proxy.in_flight != expected
            || proxy.ended != ended_before
        {
            return Err(format!(
                "not all {count} streams are open in the proxy: {} connections, {} in flight, \
                 {} requests ended ({ended_before} before the streams): {}",
                proxy.connections, proxy.in_flight, proxy.ended, proxy.outcomes
            )
            .into());
        }
        let (engine_open, _) = self.engine_stats()?;
        if engine_open != count {
            return Err(format!("{engine_open} engine connections open, not {count}").into());
        }
        if self.kind == Kind::Stalled {
            return Ok(0.0);
        }
        let rate = f64::from(self.settings.rate);
        let chunk = HEALTHY_CHUNK as f64;
        let delivered = stats.bytes as f64 / chunk / count as f64 / elapsed.as_secs_f64();
        if delivered < 0.9 * rate {
            return Err(format!(
                "the clients received {delivered:.2} chunks/s per stream, under 90 % of \
                 SOAK_RATE={rate}: this host cannot carry the load, lower SOAK_RATE or STREAMS"
            )
            .into());
        }
        let half = 0.5 * rate * chunk * elapsed.as_secs_f64();
        if (stats.least as f64) < half {
            return Err(format!(
                "a stream received {} bytes on the plateau, under half of the expected {:.0}",
                stats.least,
                2.0 * half
            )
            .into());
        }
        Ok(delivered)
    }
}

/// The configuration of the proxy for `count` streams.
fn config(kind: Kind, count: usize, engines: &[std::net::SocketAddr]) -> TestResult<String> {
    let cap = u32::try_from(count)?;
    let mut builder = ConfigBuilder::new()
        .default_pool("main")
        .pool("main", &["m"], engines)
        .max_in_flight(cap)
        .ttft(Duration::from_mins(5))
        .request_total(STALL)
        .inter_token_idle(Duration::from_mins(5));
    if kind == Kind::Stalled {
        builder = builder.client_write_stall(STALL);
    }
    builder = builder.max_connections(cap);
    // The builder knows no key for the admin listener.
    Ok(format!("admin_addr = \"127.0.0.1:0\"\n{}", builder.build()))
}

/// The reply of the clients to `stats`.
struct Stats {
    open: usize,
    failed: usize,
    cut: usize,
    /// Fewest bytes any stream received since the mark.
    least: u64,
    /// Bytes all streams received since the mark.
    bytes: u64,
    error: String,
}

impl Stats {
    fn ask(clients: &mut Worker) -> TestResult<Self> {
        let reply = clients.ask("stats", "stats")?;
        let mut fields = reply.splitn(6, ' ');
        let mut next = || fields.next().ok_or("bad client stats");
        Ok(Self {
            open: next()?.parse()?,
            failed: next()?.parse()?,
            cut: next()?.parse()?,
            least: next()?.parse()?,
            bytes: next()?.parse()?,
            error: next().unwrap_or_default().to_owned(),
        })
    }

    fn intact(&self) -> TestResult {
        if self.failed == 0 && self.cut == 0 {
            return Ok(());
        }
        Err(format!(
            "{} streams did not open and {} were cut, the first: {}",
            self.failed, self.cut, self.error
        )
        .into())
    }
}

fn median(mut samples: Vec<u64>) -> u64 {
    samples.sort_unstable();
    samples[samples.len() / 2]
}
