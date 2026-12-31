//! Builder of the proxy configuration text the integration and chaos suites start from.

use std::fmt::Write as _;
use std::net::SocketAddr;
use std::time::Duration;

/// Minimal proxy configuration: one pool, every upstream in it, `max_in_flight = 64`.
///
/// `listen_addr` is `127.0.0.1:0` and there is no admin listener.
pub fn proxy_toml(upstreams: &[SocketAddr], max_body_bytes: u64) -> String {
    ConfigBuilder::new()
        .default_pool("main")
        .pool("main", &[], upstreams)
        .max_body_bytes(max_body_bytes)
        .build()
}

/// Formats a duration in the `<integer><ms|s>` syntax accepted by `config`.
fn format_duration(duration: Duration) -> String {
    if duration.subsec_millis() == 0 && duration.as_secs() > 0 {
        format!("{}s", duration.as_secs())
    } else {
        format!("{}ms", duration.as_millis())
    }
}

#[derive(Clone, Debug)]
struct PoolSpec {
    name: String,
    models: Vec<String>,
    upstreams: Vec<String>,
}

/// The keys of a `[health_check]` table the builder was asked to set; `None` keeps the default
/// of the configuration.
#[derive(Clone, Debug, Default)]
struct HealthSpec {
    mode: Option<String>,
    interval: Option<Duration>,
    timeout: Option<Duration>,
    http_path: Option<String>,
    api_key_env: Option<String>,
}

#[derive(Clone, Copy, Debug, Default)]
struct TimeoutOverrides {
    client_idle: Option<Duration>,
    request_body: Option<Duration>,
    connect: Option<Duration>,
    ttft: Option<Duration>,
    inter_token_idle: Option<Duration>,
    request_total: Option<Duration>,
    client_write_stall: Option<Duration>,
}

/// Builder of a multi-pool proxy configuration for the integration and chaos suites.
///
/// Without a `health_*` call the table is `[health_check]` with `mode = "off"`, so a suite that is
/// not about checks sees none: no check beside the traffic, and the trial free at once after a
/// promotion. The first `health_*` call replaces that table (it is never written
/// twice), and a key it does not set keeps its default of the configuration, so a test that
/// wants a check names its mode.
///
/// Every pool has `max_in_flight = 64` unless [`ConfigBuilder::max_in_flight`] says otherwise,
/// and the default queue unless [`ConfigBuilder::max_queue_depth`] and
/// [`ConfigBuilder::queue_timeout`] say otherwise. Without further calls: no `default_pool`, the default allowlist, `max_body_bytes` of 1 MiB,
/// the default global budget, the default `max_connections` and the default timeouts.
#[derive(Clone, Debug)]
pub struct ConfigBuilder {
    default_pool: Option<String>,
    prefixes: Option<Vec<String>>,
    pools: Vec<PoolSpec>,
    max_in_flight: u32,
    max_queue_depth: Option<u32>,
    queue_timeout: Option<Duration>,
    max_body_bytes: u64,
    budget_bytes: Option<u64>,
    max_connections: Option<u32>,
    timeouts: TimeoutOverrides,
    health: Option<HealthSpec>,
    /// `(pool, lines)`: the lines of `[pools.<pool>.health_check]`.
    pool_health: Vec<(String, String)>,
}

impl Default for ConfigBuilder {
    fn default() -> Self {
        Self {
            default_pool: None,
            prefixes: None,
            pools: Vec::new(),
            max_in_flight: 64,
            max_queue_depth: None,
            queue_timeout: None,
            max_body_bytes: 1024 * 1024,
            budget_bytes: None,
            max_connections: None,
            timeouts: TimeoutOverrides::default(),
            health: None,
            pool_health: Vec::new(),
        }
    }
}

impl ConfigBuilder {
    /// An empty builder.
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds pool `name` serving `models`, with `upstreams` in order.
    pub fn pool(mut self, name: &str, models: &[&str], upstreams: &[SocketAddr]) -> Self {
        self.pools.push(PoolSpec {
            name: name.to_owned(),
            models: models.iter().map(|model| (*model).to_owned()).collect(),
            upstreams: upstreams
                .iter()
                .map(|addr| format!("http://{addr}"))
                .collect(),
        });
        self
    }

    /// Adds pool `name` serving `models`, with raw upstream URLs in order.
    pub fn pool_urls(mut self, name: &str, models: &[&str], upstreams: &[&str]) -> Self {
        self.pools.push(PoolSpec {
            name: name.to_owned(),
            models: models.iter().map(|model| (*model).to_owned()).collect(),
            upstreams: upstreams.iter().map(|url| (*url).to_owned()).collect(),
        });
        self
    }

    /// Sets `default_pool`.
    pub fn default_pool(mut self, name: &str) -> Self {
        self.default_pool = Some(name.to_owned());
        self
    }

    /// Sets `allowed_path_prefixes`.
    pub fn prefixes(mut self, prefixes: &[&str]) -> Self {
        self.prefixes = Some(prefixes.iter().map(|prefix| (*prefix).to_owned()).collect());
        self
    }

    /// Sets `max_in_flight` of every pool, including the ones added later.
    pub fn max_in_flight(mut self, cap: u32) -> Self {
        self.max_in_flight = cap;
        self
    }

    /// Sets `max_queue_depth` of every pool, including the ones added later.
    pub fn max_queue_depth(mut self, depth: u32) -> Self {
        self.max_queue_depth = Some(depth);
        self
    }

    /// Sets `queue_timeout` of every pool, including the ones added later.
    pub fn queue_timeout(mut self, d: Duration) -> Self {
        self.queue_timeout = Some(d);
        self
    }

    /// Sets `limits.max_body_bytes`.
    pub fn max_body_bytes(mut self, bytes: u64) -> Self {
        self.max_body_bytes = bytes;
        self
    }

    /// Sets `limits.global_body_budget_bytes`.
    pub fn budget_bytes(mut self, bytes: u64) -> Self {
        self.budget_bytes = Some(bytes);
        self
    }

    /// Sets `limits.max_connections`.
    pub fn max_connections(mut self, connections: u32) -> Self {
        self.max_connections = Some(connections);
        self
    }

    /// Sets `timeouts.client_idle`.
    pub fn client_idle(mut self, d: Duration) -> Self {
        self.timeouts.client_idle = Some(d);
        self
    }

    /// Sets `timeouts.request_body`.
    pub fn request_body(mut self, d: Duration) -> Self {
        self.timeouts.request_body = Some(d);
        self
    }

    /// Sets `timeouts.connect`.
    pub fn connect_timeout(mut self, d: Duration) -> Self {
        self.timeouts.connect = Some(d);
        self
    }

    /// Sets `timeouts.ttft`.
    pub fn ttft(mut self, d: Duration) -> Self {
        self.timeouts.ttft = Some(d);
        self
    }

    /// Sets `timeouts.inter_token_idle`.
    pub fn inter_token_idle(mut self, d: Duration) -> Self {
        self.timeouts.inter_token_idle = Some(d);
        self
    }

    /// Sets `timeouts.request_total`.
    pub fn request_total(mut self, d: Duration) -> Self {
        self.timeouts.request_total = Some(d);
        self
    }

    /// Sets `timeouts.client_write_stall`, the client write stall clock.
    pub fn client_write_stall(mut self, d: Duration) -> Self {
        self.timeouts.client_write_stall = Some(d);
        self
    }

    fn health_mut(&mut self) -> &mut HealthSpec {
        self.health.get_or_insert_with(HealthSpec::default)
    }

    /// Sets `health_check.mode` (`generate`, `http` or `off`); see the type's note on the table.
    pub fn health_mode(mut self, mode: &str) -> Self {
        self.health_mut().mode = Some(mode.to_owned());
        self
    }

    /// Sets `health_check.interval`.
    pub fn health_interval(mut self, d: Duration) -> Self {
        self.health_mut().interval = Some(d);
        self
    }

    /// Sets `health_check.timeout`, which must not exceed the interval.
    pub fn health_timeout(mut self, d: Duration) -> Self {
        self.health_mut().timeout = Some(d);
        self
    }

    /// Sets `health_check.http_path`.
    pub fn health_http_path(mut self, path: &str) -> Self {
        self.health_mut().http_path = Some(path.to_owned());
        self
    }

    /// Sets `health_check.api_key_env`, the NAME of the environment variable holding the key.
    ///
    /// The variable must exist in the environment the configuration is parsed with, see
    /// `start_proxy_with_env`.
    pub fn health_api_key_env(mut self, name: &str) -> Self {
        self.health_mut().api_key_env = Some(name.to_owned());
        self
    }

    /// Adds the lines of `[pools.<pool>.health_check]`, the override of one pool, for example
    /// `canary_path = "/health_generate"`. The pool must have been added with
    /// [`ConfigBuilder::pool`].
    pub fn pool_health(mut self, pool: &str, lines: &str) -> Self {
        self.pool_health.push((pool.to_owned(), lines.to_owned()));
        self
    }

    /// The TOML text: top-level keys, pools (each with its health override, if any), `[limits]`,
    /// `[timeouts]` when configured, and one `[health_check]` table: the builder's, or
    /// `mode = "off"`.
    pub fn build(&self) -> String {
        let mut out = vec!["listen_addr = \"127.0.0.1:0\"\n".to_owned()];
        if let Some(name) = &self.default_pool {
            out.push(format!("default_pool = \"{name}\"\n"));
        }
        if let Some(prefixes) = &self.prefixes {
            let list = prefixes
                .iter()
                .map(|prefix| format!("\"{prefix}\""))
                .collect::<Vec<_>>()
                .join(", ");
            out.push(format!("allowed_path_prefixes = [{list}]\n"));
        }
        for pool in &self.pools {
            let models = pool
                .models
                .iter()
                .map(|model| format!("\"{model}\""))
                .collect::<Vec<_>>()
                .join(", ");
            let upstreams = pool
                .upstreams
                .iter()
                .map(|url| format!("\"{url}\""))
                .collect::<Vec<_>>()
                .join(", ");
            out.push(format!(
                "[pools.{}]\nmodels = [{models}]\nupstreams = [{upstreams}]\nmax_in_flight = {}\n",
                pool.name, self.max_in_flight
            ));
            if let Some(depth) = self.max_queue_depth {
                out.push(format!("max_queue_depth = {depth}\n"));
            }
            if let Some(wait) = self.queue_timeout {
                out.push(format!("queue_timeout = \"{}\"\n", format_duration(wait)));
            }
            for (_, lines) in self
                .pool_health
                .iter()
                .filter(|(name, _)| *name == pool.name)
            {
                out.push(format!("[pools.{}.health_check]\n{lines}\n", pool.name));
            }
        }
        out.push(format!(
            "[limits]\nmax_body_bytes = {}\n",
            self.max_body_bytes
        ));
        if let Some(bytes) = self.budget_bytes {
            out.push(format!("global_body_budget_bytes = {bytes}\n"));
        }
        if let Some(connections) = self.max_connections {
            out.push(format!("max_connections = {connections}\n"));
        }
        let timeout_entries = [
            ("client_idle", self.timeouts.client_idle),
            ("request_body", self.timeouts.request_body),
            ("connect", self.timeouts.connect),
            ("ttft", self.timeouts.ttft),
            ("inter_token_idle", self.timeouts.inter_token_idle),
            ("request_total", self.timeouts.request_total),
            ("client_write_stall", self.timeouts.client_write_stall),
        ];
        if timeout_entries.iter().any(|(_, value)| value.is_some()) {
            out.push("[timeouts]\n".to_owned());
            for (key, value) in timeout_entries {
                if let Some(duration) = value {
                    out.push(format!("{key} = \"{}\"\n", format_duration(duration)));
                }
            }
        }
        // Last, after every pool, and only once: a second `[health_check]` is a TOML error.
        out.push(match &self.health {
            None => "[health_check]\nmode = \"off\"\n".to_owned(),
            Some(spec) => spec.table(),
        });
        out.concat()
    }
}

impl HealthSpec {
    /// The `[health_check]` table with the keys that were set.
    fn table(&self) -> String {
        let mut out = String::from("[health_check]\n");
        if let Some(mode) = &self.mode {
            writeln!(out, "mode = \"{mode}\"").expect("writing to a String");
        }
        if let Some(interval) = self.interval {
            writeln!(out, "interval = \"{}\"", format_duration(interval))
                .expect("writing to a String");
        }
        if let Some(timeout) = self.timeout {
            writeln!(out, "timeout = \"{}\"", format_duration(timeout))
                .expect("writing to a String");
        }
        if let Some(path) = &self.http_path {
            writeln!(out, "http_path = \"{path}\"").expect("writing to a String");
        }
        if let Some(name) = &self.api_key_env {
            writeln!(out, "api_key_env = \"{name}\"").expect("writing to a String");
        }
        out
    }
}
