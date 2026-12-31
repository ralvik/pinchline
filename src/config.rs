//! Turns the TOML configuration file into a validated [`Config`].
//!
//! [`Config::parse`] and [`Config::load`] are the only ways to obtain a
//! `Config`: every value they return has passed full schema and cross-field
//! validation, so the rest of the proxy need not re-check it.
//!
//! The newtypes [`PoolName`], [`ModelName`] and [`Upstream`] validate
//! themselves through [`FromStr`], so they can only be built in a valid state.
//!
//! # Environment
//!
//! The only secrets are engine API keys, named in the file by `api_key_env`
//! and read through an [`EnvLookup`]. Callers pass [`process_env`] in
//! production and a closure in tests, so nothing here touches the process
//! environment on its own. The environment is read at load time only.
//!
//! # What never appears in errors and `Debug`
//!
//! A rejected input is never echoed: [`ParseError`] carries a fixed reason,
//! and [`Error`] holds the key path, not the value, because values may carry
//! credentials. TOML syntax errors keep the line and column but drop the
//! source snippet. API keys live in a sensitive `HeaderValue`, whose `Debug`
//! output is `Sensitive`.

mod health;
mod raw;
mod upstream;
mod validate;

use std::collections::BTreeMap;
use std::fmt;
use std::net::{IpAddr, SocketAddr};
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use raw::RawConfig;
use validate::validate;

/// Injected environment lookup, so tests never mutate the process environment.
///
/// Returns `None` for a variable that is unset or not valid UTF-8.
// `Sync` keeps the future of the async `Config::load` `Send` on the
// multi-threaded runtime, since the reference is held across an await.
pub type EnvLookup<'a> = &'a (dyn Fn(&str) -> Option<String> + Sync);

/// Reads the process environment; pass `&process_env` as the [`EnvLookup`].
///
/// This is the only place the configuration module touches the environment.
#[must_use]
pub fn process_env(key: &str) -> Option<String> {
    std::env::var(key).ok()
}

/// Why a name or an origin was rejected.
///
/// Carries a fixed reason and never the rejected input, which may hold
/// credentials. The config loader maps it to [`Error::Invalid`] with the key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParseError(&'static str);

impl ParseError {
    pub(crate) fn reason(&self) -> &'static str {
        self.0
    }
}

impl fmt::Display for ParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.0)
    }
}

impl std::error::Error for ParseError {}

/// Name of a pool: 1 to 32 characters from `[a-z0-9_-]`, except `-` alone.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct PoolName(String);

impl PoolName {
    /// The name as validated text.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl FromStr for PoolName {
    type Err = ParseError;

    /// Parses a pool name matching `[a-z0-9_-]{1,32}` other than `-`.
    ///
    /// # Errors
    ///
    /// Returns [`ParseError`] when `name` is empty, longer than 32 bytes,
    /// contains a character outside `[a-z0-9_-]`, or is exactly `-`.
    fn from_str(name: &str) -> Result<Self, ParseError> {
        if name == "-" {
            // The metrics label requests that have no pool with it.
            return Err(ParseError(
                "pool name \"-\" is reserved: it labels requests that have no pool",
            ));
        }
        let valid_chars = name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'-');
        // 32-byte cap keeps Prometheus pool labels short.
        if name.is_empty() || name.len() > 32 || !valid_chars {
            return Err(ParseError("pool name must match [a-z0-9_-]{1,32}"));
        }
        Ok(Self(name.to_owned()))
    }
}

/// Name of a model as clients send it: any non-empty string, kept verbatim.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ModelName(String);

impl ModelName {
    /// The name exactly as written in the configuration.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl FromStr for ModelName {
    type Err = ParseError;

    /// Parses a non-empty model name, keeping it verbatim.
    ///
    /// # Errors
    ///
    /// Returns [`ParseError`] when `name` is empty.
    fn from_str(name: &str) -> Result<Self, ParseError> {
        if name.is_empty() {
            return Err(ParseError("model names must not be empty"));
        }
        Ok(Self(name.to_owned()))
    }
}

impl fmt::Display for ModelName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl fmt::Display for PoolName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::borrow::Borrow<str> for PoolName {
    fn borrow(&self) -> &str {
        &self.0
    }
}

impl std::borrow::Borrow<str> for ModelName {
    fn borrow(&self) -> &str {
        &self.0
    }
}

/// Lower-cased `host:port` identity of an upstream, in one spelling.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct UpstreamId(String);

impl UpstreamId {
    /// The identity as `host:port` text.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for UpstreamId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::borrow::Borrow<str> for UpstreamId {
    fn borrow(&self) -> &str {
        &self.0
    }
}

/// A validated upstream origin of the form `http://host[:port]`.
///
/// Fields are read through accessors, so a value is always one accepted by
/// [`FromStr`]: an `http` origin with no credentials, path, query, trailing
/// slash, or fragment, a port in `1..=65535`, and an IP literal or DNS host.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub struct Upstream {
    identity: UpstreamId,
    host: UpstreamHost,
    port: u16,
}

impl Upstream {
    /// The `host:port` identity, used for duplicate detection and metrics labels.
    #[must_use]
    pub fn identity(&self) -> &UpstreamId {
        &self.identity
    }

    /// The host to connect to.
    #[must_use]
    pub fn host(&self) -> &UpstreamHost {
        &self.host
    }

    /// The TCP port; `80` when the origin names none.
    #[must_use]
    pub fn port(&self) -> u16 {
        self.port
    }
}

/// Host of an upstream: an IP literal or a DNS name.
///
/// `Name` is lower-cased and never resolved here; `Ip` has no zone id.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum UpstreamHost {
    /// An IPv4 or IPv6 literal.
    Ip(IpAddr),
    /// A DNS name, resolved at connect time.
    Name(HostName),
}

impl fmt::Display for UpstreamHost {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Ip(IpAddr::V6(ip)) => write!(f, "[{ip}]"),
            Self::Ip(ip) => write!(f, "{ip}"),
            Self::Name(name) => name.fmt(f),
        }
    }
}

/// A DNS host name, as written in the configuration.
///
/// Configuration parsing builds it lower-cased and validated. It is shared, so cloning is a
/// reference count: a connect hands the name to the blocking resolver before it knows it will get
/// a lookup permit, and that must not allocate per connect.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct HostName(Arc<str>);

impl HostName {
    /// Wraps a host name without validating it; callers must have already canonicalized it.
    fn from_canonical(name: &str) -> Self {
        Self(Arc::from(name))
    }

    /// The name as text.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for HostName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// A size limit in bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ByteLimit(u64);

impl ByteLimit {
    /// Creates a limit of `bytes` bytes without validating a range.
    ///
    /// Per-key bounds are enforced during configuration validation.
    #[must_use]
    pub const fn new(bytes: u64) -> Self {
        Self(bytes)
    }

    /// The limit in bytes.
    #[must_use]
    pub fn get(self) -> u64 {
        self.0
    }
}

/// The validated configuration of the proxy.
///
/// [`Config::parse`] and [`Config::load`] validate all fields and cross-field
/// constraints; because the fields are public, later edits are not re-validated.
/// `Debug` never shows an API key.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub struct Config {
    /// Address of the data-plane listener.
    pub listen_addr: SocketAddr,
    /// Address of the admin listener; `None` disables it.
    pub admin_addr: Option<SocketAddr>,
    /// Pool for requests whose model is missing or unknown.
    pub default_pool: Option<PoolName>,
    /// Request-path prefixes the proxy relays; never empty.
    pub allowed_path_prefixes: Vec<String>,
    /// The configured pools; never empty.
    pub pools: BTreeMap<PoolName, Pool>,
    /// Deadlines for connections and requests.
    pub timeouts: Timeouts,
    /// Connection, header and body bounds.
    pub limits: Limits,
    /// Time between health-check ticks; global, never per pool.
    pub health_interval: Duration,
    /// Bound on one check; never above `health_interval`.
    pub health_timeout: Duration,
    /// Non-fatal findings of the load; the caller should log them.
    pub warnings: Vec<Warning>,
}

/// A set of interchangeable upstreams serving the same models.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub struct Pool {
    /// Models routed to this pool; empty only for the default pool.
    pub models: Vec<ModelName>,
    /// The upstreams of the pool; never empty.
    pub upstreams: Vec<Upstream>,
    /// Per upstream; must not exceed the engine's real parallelism.
    pub max_in_flight: u32,
    /// Per pool; 0 sheds immediately.
    pub max_queue_depth: u32,
    /// Longest wait for a slot; valid even when `max_queue_depth` is 0.
    pub queue_timeout: Duration,
    /// The pool's effective active health check.
    pub health: Health,
}

/// Per-request and connection deadlines; parsing enforces `0 < d <= 24h` on each.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub struct Timeouts {
    /// Total budget for DNS lookup and TCP connect to an upstream.
    ///
    /// Covers waiting for a lookup permit, DNS resolution, and trying every
    /// resolved address.
    pub connect: Duration,
    /// Dispatch to first response head, or first data chunk for SSE.
    pub ttft: Duration,
    /// Longest gap between data chunks of an SSE response.
    pub inter_token_idle: Duration,
    /// Dispatch to response head, or to last byte for a non-SSE response.
    pub request_total: Duration,
    /// Longest blocked write to a client that makes no progress.
    pub client_write_stall: Duration,
    /// Wait for a request head on an idle or slow connection.
    pub client_idle: Duration,
    /// Head received to body fully buffered.
    pub request_body: Duration,
    /// Maximum time allowed to drain in-flight requests on shutdown.
    pub drain: Duration,
}

/// Connection, header, and request-body memory bounds.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub struct Limits {
    /// Concurrent client connections; at least 1.
    pub max_connections: u32,
    /// Largest request head, within 8 KiB to 1 MiB.
    pub max_header_bytes: ByteLimit,
    /// Largest request body; at least 1 and within the global budget.
    pub max_body_bytes: ByteLimit,
    /// Total memory all buffered request bodies may hold together.
    pub global_body_budget_bytes: ByteLimit,
}

/// A pool's active health check.
///
/// A mode never carries a field it does not use, so a combination such as a
/// canary under `http` cannot be built. `authorization` is a ready-made
/// `Bearer` value, marked sensitive so its `Debug` output is `Sensitive`;
/// `Off` has none.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum Health {
    /// No active check.
    Off,
    /// `GET path`, without a slot.
    Http {
        /// Path and query of the request.
        path: http::uri::PathAndQuery,
        /// Ready-made `Bearer` value, when an API key is configured.
        authorization: Option<http::HeaderValue>,
    },
    /// A canary request that proves the generation path works.
    Generate {
        /// The request to send.
        canary: Canary,
        /// Ready-made `Bearer` value, when an API key is configured.
        authorization: Option<http::HeaderValue>,
    },
}

/// The request of a `generate` check.
///
/// `Post` is sent as `application/json`.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum Canary {
    /// `GET path`.
    Get {
        /// Path and query of the request.
        path: http::uri::PathAndQuery,
    },
    /// `POST path` with a JSON body.
    Post {
        /// Path and query of the request.
        path: http::uri::PathAndQuery,
        /// Validated JSON body; default canaries are pre-serialized once at load.
        body: bytes::Bytes,
    },
}

/// A non-fatal finding of a successful load; its `Display` is a log line.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum Warning {
    /// A `generate` pool with no model nor canary fell back to `http`.
    HealthDegraded {
        /// The pool that fell back.
        pool: PoolName,
    },
}

impl fmt::Display for Warning {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::HealthDegraded { pool } => write!(
                f,
                "pool `{pool}`: health mode `generate` has no model to ask for, degraded to `http`"
            ),
        }
    }
}

/// Why a configuration file was rejected.
///
/// Never contains the rejected value, only the key and a fixed reason.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The file could not be read.
    #[error("cannot read {}: {source}", path.display())]
    Io {
        /// The path that was opened.
        path: PathBuf,
        /// The underlying I/O error.
        #[source]
        source: std::io::Error,
    },
    /// The text is not valid TOML for the schema.
    ///
    /// Covers an unknown or missing field and a wrong type.
    #[error("{0}")]
    Syntax(String),
    /// A value failed configuration validation.
    #[error("invalid value for `{key}`: {reason}")]
    Invalid {
        /// Dotted path of the offending key.
        key: String,
        /// Fixed description of the broken rule.
        reason: String,
    },
}

impl Error {
    /// Dotted path of the offending key; `None` unless the error is [`Error::Invalid`].
    #[must_use]
    pub fn key(&self) -> Option<&str> {
        match self {
            Self::Invalid { key, .. } => Some(key),
            Self::Io { .. } | Self::Syntax(_) => None,
        }
    }
}

/// The "expected ..." tail of a toml type-mismatch message, which names the
/// wanted type and, unlike the text before it, never embeds the offending value.
/// None when the format is not the one we know, so the caller stays generic.
fn expected_tail(raw: &str) -> Option<&str> {
    if !raw.starts_with("invalid type: ") {
        return None;
    }
    let (_, tail) = raw.rsplit_once(", expected ")?;
    // serde names the private struct it was filling; the operator wrote a table.
    if tail.starts_with("struct ") {
        return Some("a table");
    }
    // A long or quoted tail could still carry part of the value; 64 bytes fits
    // every type name serde produces.
    (tail.len() <= 64 && !tail.contains('`') && !tail.contains('"')).then_some(tail)
}

/// Builds a TOML error message with no source snippet and no input value.
/// toml's own `message()` can embed offending values (type mismatches), so
/// it is passed through only for kinds that name keys, never values.
fn syntax_message(e: &toml::de::Error, text: &str) -> String {
    let raw = e.message();
    let safe = if raw.starts_with("unknown field ")
        || raw.starts_with("missing field ")
        || raw.starts_with("duplicate key")
    {
        raw.to_owned()
    } else if let Some(tail) = expected_tail(raw) {
        format!("invalid value or syntax, expected {tail}")
    } else {
        "invalid value or syntax".to_owned()
    };
    match e.span() {
        Some(span) => {
            let mut line: usize = 1;
            let mut col: usize = 1;
            for (i, c) in text.char_indices() {
                if i >= span.start {
                    break;
                }
                if c == '\n' {
                    line = line.saturating_add(1);
                    col = 1;
                } else {
                    col = col.saturating_add(1);
                }
            }
            format!("TOML error at line {line}, column {col}: {safe}")
        }
        None => format!("TOML error: {safe}"),
    }
}

impl Config {
    /// Parses and validates a TOML document; API keys are read through `env`.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Syntax`] when `text` is not valid TOML for the schema
    /// (unknown or missing field, wrong type), and [`Error::Invalid`] when a
    /// value fails validation or an `api_key_env` variable is unusable.
    ///
    /// # Examples
    ///
    /// ```
    /// use pinchline::config::Config;
    ///
    /// let text = r#"
    /// listen_addr  = "0.0.0.0:8000"
    /// default_pool = "chat"
    ///
    /// [pools.chat]
    /// models        = ["meta-llama/Llama-3.3-70B-Instruct"]
    /// upstreams     = ["http://127.0.0.1:8001"]
    /// max_in_flight = 64
    /// "#;
    /// let config = Config::parse(text, &|_| None)?;
    /// assert_eq!(config.pools.len(), 1);
    ///
    /// let err = Config::parse("listen_addr = \"0.0.0.0:8000\"\n[pools.chat]", &|_| None);
    /// assert!(err.is_err());
    /// # Ok::<(), pinchline::config::Error>(())
    /// ```
    pub fn parse(text: impl AsRef<str>, env: EnvLookup<'_>) -> Result<Config, Error> {
        let text = text.as_ref();
        let raw: RawConfig =
            toml::from_str(text).map_err(|e| Error::Syntax(syntax_message(&e, text)))?;
        validate(raw, env)
    }

    /// Reads `path` without blocking the runtime, then parses and validates it.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Io`] when the file cannot be read, otherwise the
    /// errors of [`Config::parse`].
    ///
    /// # Examples
    ///
    /// ```no_run
    /// // `no_run`: the example needs a real file and an async runtime, which a
    /// // doctest has no business creating.
    /// use std::path::Path;
    /// use pinchline::config::{Config, process_env};
    ///
    /// # async fn run() -> Result<(), pinchline::config::Error> {
    /// let config = Config::load(Path::new("pinchline.toml"), &process_env).await?;
    /// println!("listening on {}", config.listen_addr);
    /// # Ok(())
    /// # }
    /// ```
    pub async fn load(path: impl AsRef<Path>, env: EnvLookup<'_>) -> Result<Config, Error> {
        let path = path.as_ref();
        let text = tokio::fs::read_to_string(path)
            .await
            .map_err(|source| Error::Io {
                path: path.to_path_buf(),
                source,
            })?;
        Config::parse(&text, env)
    }
}
