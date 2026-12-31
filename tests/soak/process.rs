//! Handles of the processes a run starts; dropping one kills it and reaps it.

use std::fs::File;
use std::io::{BufRead as _, BufReader, Write as _};
use std::net::SocketAddr;
use std::path::Path;
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::mpsc;
use std::time::{Duration, Instant};

use serde_json::Value;

use crate::common::TestResult;
use crate::roles::{PREFIX, ROLE_ENV};

/// Bound on one reply of an engine or client process, and on the start of the proxy.
const REPLY_LIMIT: Duration = Duration::from_secs(30);

/// An engine or client process.
pub struct Worker {
    name: &'static str,
    child: Child,
    stdin: ChildStdin,
    replies: mpsc::Receiver<String>,
}

impl Worker {
    /// Starts this test binary again as `role`, configured by `env`.
    pub fn spawn(role: &'static str, env: &[(&str, String)]) -> TestResult<Self> {
        let mut command = Command::new(std::env::current_exe()?);
        command
            .args(["--ignored", "--exact", "soak_child", "--nocapture"])
            .env(ROLE_ENV, role)
            .envs(env.iter().map(|(name, value)| (*name, value.as_str())))
            .stdin(Stdio::piped())
            .stdout(Stdio::piped());
        let mut child = command.spawn()?;
        let (Some(stdin), Some(stdout)) = (child.stdin.take(), child.stdout.take()) else {
            unreachable!("both were set to piped");
        };
        let (sender, replies) = mpsc::sync_channel(8);
        std::thread::spawn(move || {
            for line in BufReader::new(stdout).lines() {
                let Ok(line) = line else { break };
                if let Some(reply) = line.strip_prefix(PREFIX)
                    && sender.send(reply.to_owned()).is_err()
                {
                    break;
                }
            }
        });
        Ok(Self {
            name: role,
            child,
            stdin,
            replies,
        })
    }

    /// The next reply, which must start with `tag`; returns what follows it.
    pub fn expect(&mut self, tag: &str) -> TestResult<String> {
        let reply = self.replies.recv_timeout(REPLY_LIMIT).map_err(|error| {
            format!(
                "no `{tag}` reply from the {} process: {error} (its status: {:?})",
                self.name,
                self.child.try_wait()
            )
        })?;
        let rest = reply
            .strip_prefix(tag)
            .ok_or_else(|| format!("expected `{tag}` from {}, got `{reply}`", self.name))?;
        Ok(rest.trim_start().to_owned())
    }

    /// Sends `command` and returns what follows `tag` in the reply.
    pub fn ask(&mut self, command: &str, tag: &str) -> TestResult<String> {
        writeln!(self.stdin, "{command}")?;
        self.stdin.flush()?;
        self.expect(tag)
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        // Errors mean it has already ended.
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// The proxy, a release binary that logs to a file.
///
/// A file never blocks it as an unread pipe would.
pub struct Proxy {
    child: Child,
    watchdog: Child,
    pub addr: SocketAddr,
    pub admin: SocketAddr,
}

/// Kills and reaps a child that is not wrapped in a handle yet.
fn reap(child: &mut Child) {
    let _ = child.kill();
    let _ = child.wait();
}

impl Proxy {
    /// Starts the proxy on `config`.
    ///
    /// `tag` names its files in the build's temporary directory, which the next run overwrites.
    pub fn start(tag: &str, config: &str) -> TestResult<Self> {
        let dir = Path::new(env!("CARGO_TARGET_TMPDIR"));
        let config_path = dir.join(format!("soak-{tag}.toml"));
        let log_path = dir.join(format!("soak-{tag}.log"));
        std::fs::write(&config_path, config)?;
        let log = File::create(&log_path)?;
        let mut child = Command::new(env!("CARGO_BIN_EXE_pinchline"))
            .arg("--config")
            .arg(&config_path)
            .env("RUST_LOG", "info")
            .stdin(Stdio::null())
            .stdout(log)
            .spawn()?;
        // Drop does not run if the test process is killed; this shell sees its end of the pipe
        // close then, and takes the proxy with it. The shell ignores the signals a terminal sends
        // to the whole process group: the proxy takes `SIGHUP` as a reload, so it would outlive
        // a shell that died of it.
        let watchdog = Command::new("sh")
            .args([
                "-c",
                "trap '' HUP INT TERM; read -r _; kill -9 \"$1\" 2>/dev/null",
                "sh",
            ])
            .arg(child.id().to_string())
            .stdin(Stdio::piped())
            .spawn();
        let watchdog = match watchdog {
            Ok(watchdog) => watchdog,
            Err(error) => {
                reap(&mut child);
                return Err(error.into());
            }
        };
        let unset = SocketAddr::from(([0, 0, 0, 0], 0));
        let mut proxy = Self {
            child,
            watchdog,
            addr: unset,
            admin: unset,
        };
        (proxy.addr, proxy.admin) = proxy.listening(&log_path)?;
        Ok(proxy)
    }

    pub fn pid(&self) -> u32 {
        self.child.id()
    }

    /// Waits for the log line that announces the listeners.
    fn listening(&mut self, log: &Path) -> TestResult<(SocketAddr, SocketAddr)> {
        let deadline = Instant::now() + REPLY_LIMIT;
        loop {
            let text = std::fs::read_to_string(log)?;
            let line = text
                .lines()
                .filter_map(|line| serde_json::from_str::<Value>(line).ok())
                .find(|line| line["fields"]["event.name"] == "server.listen.started");
            if let Some(line) = line {
                let address = |key: &str| -> TestResult<SocketAddr> {
                    Ok(line["fields"][key]
                        .as_str()
                        .ok_or("an address is missing from the start line")?
                        .parse()?)
                };
                return Ok((address("server.address")?, address("admin.address")?));
            }
            if self.child.try_wait()?.is_some() || Instant::now() > deadline {
                return Err(format!("the proxy did not start:\n{text}").into());
            }
            std::thread::sleep(Duration::from_millis(20));
        }
    }
}

impl Drop for Proxy {
    fn drop(&mut self) {
        // The watchdog goes first: once the proxy is reaped its pid may name another process.
        reap(&mut self.watchdog);
        reap(&mut self.child);
    }
}
