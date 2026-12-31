//! Validation of `[health_check]` tables and resolution into canary requests.

use std::time::Duration;

use bytes::Bytes;
use http::HeaderValue;
use http::uri::PathAndQuery;

use super::raw::{RawGlobalHealth, RawPoolHealth};
use super::validate::{duration_or, invalid, visible_ascii_without};
use super::{Canary, EnvLookup, Error, Health, ModelName, PoolName, Warning};

// Only a generated token proves the whole generation path works; `http` proves
// just that the process answers.
const DEFAULT_HEALTH_MODE: Mode = Mode::Generate;
// Bounds the detection time of a dead engine, and the cost of one generated
// token per idle upstream per tick.
const DEFAULT_HEALTH_INTERVAL: Duration = Duration::from_secs(10);
// Half the interval; it must not exceed it, so no upstream is checked twice at
// once.
const DEFAULT_HEALTH_TIMEOUT: Duration = Duration::from_secs(5);
// The path vLLM, SGLang and llama.cpp serve a liveness answer on.
const DEFAULT_HEALTH_HTTP_PATH: &str = "/health";
// The completions endpoint every target engine offers.
const DEFAULT_CANARY_PATH: &str = "/v1/completions";
// Caps custom `canary_body` payloads held in memory; a canary is a one-token ping.
const MAX_CANARY_BODY_BYTES: usize = 4096;

/// Parsed `mode` value before resolution into a [`Health`].
#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
    Generate,
    Http,
    Off,
}

/// Validated global `[health_check]`, the base for every pool's override.
pub(super) struct GlobalHealth {
    mode: Mode,
    pub(super) interval: Duration,
    pub(super) timeout: Duration,
    http_path: PathAndQuery,
    authorization: Option<HeaderValue>,
}

fn parse_mode(key: &str, value: &str) -> Result<Mode, Error> {
    match value {
        "generate" => Ok(Mode::Generate),
        "http" => Ok(Mode::Http),
        "off" => Ok(Mode::Off),
        _ => Err(invalid(key, "expected `generate`, `http` or `off`")),
    }
}

fn check_path(key: &str, value: &str) -> Result<PathAndQuery, Error> {
    if !value.starts_with('/') {
        return Err(invalid(key, "must start with `/`"));
    }
    if !visible_ascii_without(value, &['#']) {
        return Err(invalid(key, "must be visible ASCII without `#`"));
    }
    PathAndQuery::try_from(value).map_err(|_err| invalid(key, "must be a valid path and query"))
}

/// Validates the global `[health_check]` table, including its API key.
pub(super) fn validate_global_health(
    raw: &RawGlobalHealth,
    env: EnvLookup<'_>,
) -> Result<GlobalHealth, Error> {
    let mode = match raw.mode.as_deref() {
        Some(v) => parse_mode("health_check.mode", v)?,
        None => DEFAULT_HEALTH_MODE,
    };
    let interval = duration_or(
        "health_check.interval",
        raw.interval.as_deref(),
        DEFAULT_HEALTH_INTERVAL,
    )?;
    let timeout = duration_or(
        "health_check.timeout",
        raw.timeout.as_deref(),
        DEFAULT_HEALTH_TIMEOUT,
    )?;
    if timeout > interval {
        return Err(invalid(
            "health_check.timeout",
            "must not exceed health_check.interval",
        ));
    }
    let http_path = check_path(
        "health_check.http_path",
        raw.http_path.as_deref().unwrap_or(DEFAULT_HEALTH_HTTP_PATH),
    )?;
    let authorization = raw
        .api_key_env
        .as_deref()
        .map(|name| resolve_api_key("health_check.api_key_env", name, env))
        .transpose()?;
    Ok(GlobalHealth {
        mode,
        interval,
        timeout,
        http_path,
        authorization,
    })
}

fn valid_env_name(name: &str) -> bool {
    let mut bytes = name.bytes();
    let first_ok = bytes
        .next()
        .is_some_and(|b| b.is_ascii_alphabetic() || b == b'_');
    first_ok && bytes.all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

/// Reads the key through `env` and builds `Bearer <key>`. The value is never
/// placed in an error.
fn resolve_api_key(key: &str, name: &str, env: EnvLookup<'_>) -> Result<HeaderValue, Error> {
    if !valid_env_name(name) {
        return Err(invalid(key, "not a valid environment variable name"));
    }
    let value = env(name).filter(|v| !v.is_empty()).ok_or_else(|| {
        invalid(
            key,
            format!("environment variable `{name}` is unset, empty or not valid UTF-8"),
        )
    })?;
    // Padding from a pasted line would reach the engine as a different key.
    if value.trim() != value {
        return Err(invalid(
            key,
            format!("environment variable `{name}` has leading or trailing whitespace"),
        ));
    }
    let mut header = HeaderValue::from_str(&format!("Bearer {value}")).map_err(|_err| {
        invalid(
            key,
            format!("environment variable `{name}` is not a valid HTTP header value"),
        )
    })?;
    header.set_sensitive(true);
    Ok(header)
}

fn validate_canary_body(key: &str, body: &str) -> Result<(), Error> {
    if body.len() > MAX_CANARY_BODY_BYTES {
        return Err(invalid(
            key,
            format!("must be at most {MAX_CANARY_BODY_BYTES} bytes"),
        ));
    }
    // `IgnoredAny` validates JSON syntax without allocating a `serde_json::Value` tree.
    serde_json::from_str::<serde::de::IgnoredAny>(body)
        .map_err(|_err| invalid(key, "must be valid JSON"))?;
    Ok(())
}

/// Built from the first model of the pool; `json!` escapes odd names, so the
/// body is valid JSON whatever the model is called.
fn default_canary(model: &str) -> Canary {
    // One token, greedy: the cheapest request that still runs the model.
    let body = serde_json::json!({
        "model": model,
        "prompt": "ping",
        "max_tokens": 1,
        "temperature": 0,
        "stream": false,
    });
    Canary::Post {
        path: PathAndQuery::from_static(DEFAULT_CANARY_PATH),
        body: Bytes::from(body.to_string()),
    }
}

/// Resolves the pool's effective health check from its override and the global.
pub(super) fn resolve_pool_health(
    pool: &PoolName,
    models: &[ModelName],
    raw: Option<RawPoolHealth>,
    global: &GlobalHealth,
    env: EnvLookup<'_>,
    warnings: &mut Vec<Warning>,
) -> Result<Health, Error> {
    let prefix = format!("pools.{pool}.health_check");
    let raw = raw.unwrap_or_default();

    let mode = match raw.mode.as_deref() {
        Some(v) => parse_mode(&format!("{prefix}.mode"), v)?,
        None => global.mode,
    };
    let http_path = match raw.http_path {
        Some(p) => check_path(&format!("{prefix}.http_path"), &p)?,
        None => global.http_path.clone(),
    };
    // Validated in every mode, `off` included, so a bad key never hides
    // behind a mode that does not use it.
    let authorization = match raw.api_key_env {
        Some(name) => Some(resolve_api_key(
            &format!("{prefix}.api_key_env"),
            &name,
            env,
        )?),
        None => global.authorization.clone(),
    };

    let custom = custom_canary(&prefix, raw.canary_path, raw.canary_body)?;
    if let Some((key, _)) = custom.as_ref().filter(|_| mode != Mode::Generate) {
        return Err(invalid(
            key.clone(),
            "a canary is only valid when the effective health mode is `generate`",
        ));
    }
    Ok(match mode {
        Mode::Off => Health::Off,
        Mode::Http => Health::Http {
            path: http_path,
            authorization,
        },
        Mode::Generate => match (custom, models.first()) {
            (Some((_, canary)), _) => Health::Generate {
                canary,
                authorization,
            },
            (None, Some(model)) => Health::Generate {
                canary: default_canary(model.as_str()),
                authorization,
            },
            (None, None) => {
                warnings.push(Warning::HealthDegraded { pool: pool.clone() });
                Health::Http {
                    path: http_path,
                    authorization,
                }
            }
        },
    })
}

/// Validates a custom canary; returns the key to blame (for mode conflicts)
/// together with the canary.
fn custom_canary(
    prefix: &str,
    path: Option<String>,
    body: Option<String>,
) -> Result<Option<(String, Canary)>, Error> {
    let path_key = format!("{prefix}.canary_path");
    let body_key = format!("{prefix}.canary_body");
    let Some(path) = path else {
        if body.is_some() {
            return Err(invalid(body_key, "requires canary_path"));
        }
        return Ok(None);
    };
    let path = check_path(&path_key, &path)?;
    let canary = match body {
        Some(b) => {
            validate_canary_body(&body_key, &b)?;
            Canary::Post {
                path,
                body: Bytes::from(b),
            }
        }
        None => Canary::Get { path },
    };
    Ok(Some((path_key, canary)))
}
