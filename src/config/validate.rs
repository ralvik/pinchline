//! Configuration validation rules and their built-in defaults and bounds.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::time::Duration;

use super::health::{GlobalHealth, resolve_pool_health, validate_global_health};
use super::raw::{RawConfig, RawLimits, RawPool, RawTimeouts};
use super::upstream::parse_upstreams;
use super::{
    ByteLimit, Config, EnvLookup, Error, Limits, ModelName, ParseError, Pool, PoolName, Timeouts,
    Upstream, UpstreamId, Warning,
};

// ---------------------------------------------------------------- defaults
//
// Timeout defaults assume a 2-8 GPU vLLM rack with 7B-70B models and 32k-100k
// contexts; tighter values kill legitimate requests under load.

// The OpenAI-compatible API lives under `/v1/`; `["/"]` opts in to every path.
const DEFAULT_ALLOWED_PATH_PREFIX: &str = "/v1/";

// Lookup-permit wait, DNS and TCP connect on a private network; a failure is
// retried once, so a long wait here would double the time to a `502`.
const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(2);
// Prefill of a 100k-token prompt alone can take 5-15 s; this leaves a wide
// margin before the first token.
const DEFAULT_TTFT_TIMEOUT: Duration = Duration::from_secs(60);
// Inter-token gaps of several seconds occur under heavy batching; 15 s tells a
// stall from a slow batch.
const DEFAULT_INTER_TOKEN_IDLE_TIMEOUT: Duration = Duration::from_secs(15);
// Bounds a non-streaming generation, which has no per-token progress to watch.
const DEFAULT_REQUEST_TOTAL_TIMEOUT: Duration = Duration::from_mins(5);
// With the 32 KiB progress threshold, this evicts a stalled client below about
// 2 KiB/s while writes are blocked.
const DEFAULT_CLIENT_WRITE_STALL_TIMEOUT: Duration = Duration::from_secs(15);
// Must exceed the idle time of client connection pools (Go's default is 90 s,
// NGINX's upstream keep-alive 60 s), or a client could reuse a connection the
// proxy is closing.
const DEFAULT_CLIENT_IDLE_TIMEOUT: Duration = Duration::from_mins(2);
// Generous for a body of up to `DEFAULT_MAX_BODY_BYTES` on a slow link, short
// enough to release a stalled sender's budget reservation.
const DEFAULT_REQUEST_BODY_TIMEOUT: Duration = Duration::from_secs(30);
// Lets typical streams finish on `SIGTERM`; long generations are cut, so raise
// it where that matters.
const DEFAULT_DRAIN_TIMEOUT: Duration = Duration::from_secs(30);

// Single-node concurrency headroom: 10,000 concurrent SSE streams.
const DEFAULT_MAX_CONNECTIONS: u32 = 10_000;
// Room for typical request heads including long `Authorization` and cookie
// headers, well above hyper's minimum buffer size.
const DEFAULT_MAX_HEADER_BYTES: u64 = 16 * 1024;
// Fits a long chat prompt as JSON while keeping per-request buffering small.
const DEFAULT_MAX_BODY_BYTES: u64 = 10 * 1024 * 1024;
// Worst-case buffered request memory, whatever the connection count; without
// it `max_connections` times `max_body_bytes` would be 100 GB.
const DEFAULT_GLOBAL_BODY_BUDGET_BYTES: u64 = 256 * 1024 * 1024;
// hyper panics below its minimum buffer size, so a smaller value must be
// rejected at load.
const MIN_HEADER_BYTES: u64 = 8 * 1024;
// Ceiling on per-connection header memory: without it a typo such as 10 GiB
// would let every connection reserve that much and risk OOM.
const MAX_HEADER_BYTES: u64 = 1024 * 1024;

// A short queue absorbs a burst without hiding overload; beyond it the proxy
// sheds with `503` to protect tail TTFT.
const DEFAULT_MAX_QUEUE_DEPTH: u32 = 32;
// A queued request that waits longer than this is better retried elsewhere.
const DEFAULT_QUEUE_TIMEOUT: Duration = Duration::from_secs(2);

// Keeps `Instant + Duration` from overflowing, which would turn an operator's
// config value into a runtime panic.
const MAX_DURATION_MS: u64 = 24 * 60 * 60 * 1000;

/// Builds an [`Error::Invalid`] naming `key`; `reason` must not contain input values.
pub(super) fn invalid(key: impl Into<String>, reason: impl Into<String>) -> Error {
    Error::Invalid {
        key: key.into(),
        reason: reason.into(),
    }
}

/// Validates a deserialized configuration into a [`Config`].
///
/// Pools and upstreams live in [`BTreeMap`]s so iteration order is deterministic
/// and errors and warnings do not vary between runs.
pub(super) fn validate(raw: RawConfig, env: EnvLookup<'_>) -> Result<Config, Error> {
    let listen_addr = parse_addr("listen_addr", &raw.listen_addr)?;
    let admin_addr = raw
        .admin_addr
        .as_deref()
        .map(|v| parse_addr("admin_addr", v))
        .transpose()?;
    if let Some(admin) = admin_addr
        && addrs_collide(listen_addr, admin)
    {
        return Err(invalid(
            "admin_addr",
            "must not collide with listen_addr (same address, or same port when either is unspecified)",
        ));
    }
    let allowed_path_prefixes = validate_prefixes(raw.allowed_path_prefixes)?;
    let timeouts = validate_timeouts(&raw.timeouts)?;
    let limits = validate_limits(&raw.limits)?;
    let global = validate_global_health(&raw.health_check, env)?;

    if raw.pools.is_empty() {
        return Err(invalid("pools", "at least one pool is required"));
    }
    let default_pool = match raw.default_pool {
        Some(name) if raw.pools.contains_key(&name) => Some(parse_pool_name(&name)?),
        Some(_) => {
            return Err(invalid("default_pool", "does not name a configured pool"));
        }
        None => None,
    };

    let mut pools = BTreeMap::new();
    let mut warnings = Vec::new();
    let mut model_owner: BTreeMap<ModelName, String> = BTreeMap::new();
    let mut seen_upstreams: BTreeMap<UpstreamId, String> = BTreeMap::new();
    for (name, raw_pool) in raw.pools {
        let pool_name = parse_pool_name(&name)?;
        let is_default = default_pool.as_ref() == Some(&pool_name);
        let models = check_models(&name, &raw_pool.models, is_default, &mut model_owner)?;
        let upstreams = parse_upstreams(&name, &raw_pool.upstreams, &mut seen_upstreams)?;
        let pool = build_pool(
            &pool_name,
            raw_pool,
            models,
            upstreams,
            &global,
            env,
            &mut warnings,
        )?;
        pools.insert(pool_name, pool);
    }

    Ok(Config {
        listen_addr,
        admin_addr,
        default_pool,
        allowed_path_prefixes,
        pools,
        timeouts,
        limits,
        health_interval: global.interval,
        health_timeout: global.timeout,
        warnings,
    })
}

fn parse_addr(key: &str, value: &str) -> Result<SocketAddr, Error> {
    value
        .parse()
        .map_err(|_err| invalid(key, "expected an address of the form `ip:port`"))
}

/// Returns whether two listener addresses may collide at bind time.
///
/// Conservative on purpose: a wildcard bind is treated as owning the port on
/// every address, even across IP families (IPv4 and IPv6 wildcards can coexist
/// on some systems depending on `bindv6only`). Rejecting the overlap catches
/// bind failures at config load instead of relying on OS socket defaults. Port
/// 0 asks the OS for an ephemeral port each time, so it cannot collide.
fn addrs_collide(a: SocketAddr, b: SocketAddr) -> bool {
    if a.port() == 0 || b.port() == 0 {
        return false;
    }
    a == b || (a.port() == b.port() && (a.ip().is_unspecified() || b.ip().is_unspecified()))
}

/// Checks that `value` is visible ASCII (`0x21..=0x7E`) without `forbidden` characters.
///
/// Shared by allowed path prefixes and health-check paths: whitespace, control
/// bytes, and non-ASCII characters would be forwarded or matched differently by
/// upstream engines.
pub(super) fn visible_ascii_without(value: &str, forbidden: &[char]) -> bool {
    value
        .bytes()
        .all(|b| (0x21..=0x7e).contains(&b) && !forbidden.contains(&char::from(b)))
}

fn validate_prefixes(raw: Option<Vec<String>>) -> Result<Vec<String>, Error> {
    let key = "allowed_path_prefixes";
    let list = raw.unwrap_or_else(|| vec![DEFAULT_ALLOWED_PATH_PREFIX.to_owned()]);
    if list.is_empty() {
        return Err(invalid(key, "must not be empty"));
    }
    for prefix in &list {
        if !prefix.starts_with('/') {
            return Err(invalid(key, "every entry must start with `/`"));
        }
        if !visible_ascii_without(prefix, &['#', '?']) {
            return Err(invalid(
                key,
                "entries must be visible ASCII without `#` or `?`",
            ));
        }
    }
    Ok(list)
}

fn parse_pool_name(name: &str) -> Result<PoolName, Error> {
    name.parse()
        .map_err(|e: ParseError| invalid(format!("pools.{name}"), e.reason()))
}

/// Parses `<integer><ms|s|m>`; zero and anything over 24 h are rejected.
///
/// Zero would disable a deadline, and the cap keeps `Instant + Duration` from
/// overflowing (a panic) when deadlines are computed.
fn parse_duration(key: &str, value: &str) -> Result<Duration, Error> {
    let bad = || {
        invalid(
            key,
            "expected `<integer><ms|s|m>` such as `250ms`, `5s`, `2m`",
        )
    };
    let (digits, unit_ms) = if let Some(d) = value.strip_suffix("ms") {
        (d, 1u64)
    } else if let Some(d) = value.strip_suffix('s') {
        (d, 1_000)
    } else if let Some(d) = value.strip_suffix('m') {
        (d, 60_000)
    } else {
        return Err(bad());
    };
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return Err(bad());
    }
    // `digits` is non-empty ASCII digits, so overflow can only mean > 24 hours.
    let too_large = || invalid(key, "must not exceed 24 hours");
    let n: u64 = digits.parse().map_err(|_err| too_large())?;
    let millis = n.checked_mul(unit_ms).ok_or_else(too_large)?;
    if millis == 0 {
        return Err(invalid(key, "must be greater than zero"));
    }
    if millis > MAX_DURATION_MS {
        return Err(too_large());
    }
    Ok(Duration::from_millis(millis))
}

/// A duration field with a built-in default (parsed from the same syntax).
pub(super) fn duration_or(
    key: &str,
    value: Option<&str>,
    default: Duration,
) -> Result<Duration, Error> {
    match value {
        Some(v) => parse_duration(key, v),
        None => Ok(default),
    }
}

fn validate_timeouts(raw: &RawTimeouts) -> Result<Timeouts, Error> {
    let get = |name: &str, value: &Option<String>, default: Duration| {
        duration_or(&format!("timeouts.{name}"), value.as_deref(), default)
    };
    Ok(Timeouts {
        connect: get("connect", &raw.connect, DEFAULT_CONNECT_TIMEOUT)?,
        ttft: get("ttft", &raw.ttft, DEFAULT_TTFT_TIMEOUT)?,
        inter_token_idle: get(
            "inter_token_idle",
            &raw.inter_token_idle,
            DEFAULT_INTER_TOKEN_IDLE_TIMEOUT,
        )?,
        request_total: get(
            "request_total",
            &raw.request_total,
            DEFAULT_REQUEST_TOTAL_TIMEOUT,
        )?,
        client_write_stall: get(
            "client_write_stall",
            &raw.client_write_stall,
            DEFAULT_CLIENT_WRITE_STALL_TIMEOUT,
        )?,
        client_idle: get("client_idle", &raw.client_idle, DEFAULT_CLIENT_IDLE_TIMEOUT)?,
        request_body: get(
            "request_body",
            &raw.request_body,
            DEFAULT_REQUEST_BODY_TIMEOUT,
        )?,
        drain: get("drain", &raw.drain, DEFAULT_DRAIN_TIMEOUT)?,
    })
}

fn validate_limits(raw: &RawLimits) -> Result<Limits, Error> {
    let max_connections = raw.max_connections.unwrap_or(DEFAULT_MAX_CONNECTIONS);
    if max_connections == 0 {
        return Err(invalid("limits.max_connections", "must be at least 1"));
    }
    let max_header = raw.max_header_bytes.unwrap_or(DEFAULT_MAX_HEADER_BYTES);
    if max_header < MIN_HEADER_BYTES {
        return Err(invalid(
            "limits.max_header_bytes",
            format!("must be at least {MIN_HEADER_BYTES}"),
        ));
    }
    if max_header > MAX_HEADER_BYTES {
        return Err(invalid(
            "limits.max_header_bytes",
            format!("must be at most {MAX_HEADER_BYTES}"),
        ));
    }
    let max_body = raw.max_body_bytes.unwrap_or(DEFAULT_MAX_BODY_BYTES);
    if max_body == 0 {
        return Err(invalid("limits.max_body_bytes", "must be at least 1"));
    }
    let budget = raw
        .global_body_budget_bytes
        .unwrap_or(DEFAULT_GLOBAL_BODY_BUDGET_BYTES);
    if max_body > budget {
        return Err(invalid(
            "limits.max_body_bytes",
            "must not exceed limits.global_body_budget_bytes",
        ));
    }
    Ok(Limits {
        max_connections,
        max_header_bytes: ByteLimit(max_header),
        max_body_bytes: ByteLimit(max_body),
        global_body_budget_bytes: ByteLimit(budget),
    })
}

// ------------------------------------------------------------------- pool

fn check_models(
    pool: &str,
    raw: &[String],
    is_default: bool,
    owner: &mut BTreeMap<ModelName, String>,
) -> Result<Vec<ModelName>, Error> {
    let key = format!("pools.{pool}.models");
    if raw.is_empty() && !is_default {
        return Err(invalid(key, "may be empty only for the default pool"));
    }
    let mut models = Vec::with_capacity(raw.len());
    for text in raw {
        let model: ModelName = text
            .parse()
            .map_err(|e: ParseError| invalid(key.clone(), e.reason()))?;
        // A repeated entry in one pool is as ambiguous as one shared by two pools.
        if let Some(other) = owner.get(&model) {
            let reason = if other == pool {
                "a model is listed more than once".to_owned()
            } else {
                format!("a model is already listed in pool `{other}`")
            };
            return Err(invalid(key, reason));
        }
        owner.insert(model.clone(), pool.to_owned());
        models.push(model);
    }
    Ok(models)
}

fn build_pool(
    name: &PoolName,
    raw: RawPool,
    models: Vec<ModelName>,
    upstreams: Vec<Upstream>,
    global: &GlobalHealth,
    env: EnvLookup<'_>,
    warnings: &mut Vec<Warning>,
) -> Result<Pool, Error> {
    if raw.max_in_flight == 0 {
        return Err(invalid(
            format!("pools.{name}.max_in_flight"),
            "must be at least 1",
        ));
    }
    let max_queue_depth = raw.max_queue_depth.unwrap_or(DEFAULT_MAX_QUEUE_DEPTH);
    let queue_key = format!("pools.{name}.queue_timeout");
    let queue_timeout = duration_or(
        &queue_key,
        raw.queue_timeout.as_deref(),
        DEFAULT_QUEUE_TIMEOUT,
    )?;
    let health = resolve_pool_health(name, &models, raw.health_check, global, env, warnings)?;
    Ok(Pool {
        models,
        upstreams,
        max_in_flight: raw.max_in_flight,
        max_queue_depth,
        queue_timeout,
        health,
    })
}
