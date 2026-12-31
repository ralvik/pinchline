#![allow(
    clippy::allow_attributes,
    reason = "each configuration test crate uses a different subset of the shared helpers"
)]
#![allow(
    dead_code,
    reason = "each configuration test crate uses a different subset of the shared helpers"
)]
//! Parsing helpers and document builders shared by the configuration suites
//! (`tests/config*.rs`), the way `tests/common` is shared by the proxy suites.
//!
//! A document is `listen_addr`, top-level keys, pools, then trailing tables. A test that
//! needs a TOML shape the builders cannot express on purpose keeps its own literal.

use std::collections::HashMap;
use std::time::Duration;

use http::HeaderValue;
use pinchline::config::{self, Canary, Config, Health, ModelName, Pool};

// ---------------------------------------------------------------- parsing

pub fn parse_with(text: &str, vars: &[(&str, &str)]) -> Result<Config, config::Error> {
    let map: HashMap<String, String> = vars
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect();
    let lookup = move |name: &str| map.get(name).cloned();
    Config::parse(text, &lookup)
}

pub fn parse(text: &str) -> Result<Config, config::Error> {
    parse_with(text, &[])
}

/// Parse and require rejection; the Err message carries the offending text.
pub fn rejected_with(text: &str, vars: &[(&str, &str)]) -> Result<config::Error, String> {
    match parse_with(text, vars) {
        Ok(_) => Err(format!("expected the config to be rejected:\n{text}")),
        Err(e) => Ok(e),
    }
}

pub fn rejected(text: &str) -> Result<config::Error, String> {
    rejected_with(text, &[])
}

pub fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

pub fn secs(n: u64) -> Duration {
    Duration::from_secs(n)
}

// -------------------------------------------------------------- documents

pub const LISTEN: &str = "listen_addr = \"127.0.0.1:8000\"\n";

/// A TOML list holding the single model `m1`.
pub const M1: &str = "[\"m1\"]";

/// A pool header and body. `name` is quoted so any string is a legal TOML key.
pub fn pool(name: &str, body: &str) -> String {
    format!("[pools.\"{name}\"]\n{body}\n")
}

/// A TOML list of URL strings: `["a", "b"]`.
pub fn url_list(urls: &[&str]) -> String {
    let items = urls
        .iter()
        .map(|u| format!("\"{u}\""))
        .collect::<Vec<_>>()
        .join(", ");
    format!("[{items}]")
}

/// A TOML list with one cleartext upstream on the loopback.
pub fn local_upstreams(port: u16) -> String {
    url_list(&[&format!("http://127.0.0.1:{port}")])
}

/// The three required pool keys. Each argument is a raw TOML value, so a test can pass
/// `[]`, a literal string or a number the validation must reject.
pub fn pool_fields(models: &str, upstreams: &str, max_in_flight: &str) -> String {
    format!("models = {models}\nupstreams = {upstreams}\nmax_in_flight = {max_in_flight}\n")
}

pub fn pool_body(model: &str, port: u16) -> String {
    pool_fields(&format!("[\"{model}\"]"), &local_upstreams(port), "4")
}

pub fn chat_pool() -> String {
    pool("chat", &pool_body("m1", 8001))
}

/// The pool `chat` built from raw TOML values (see [`pool_fields`]).
pub fn chat_pool_of(models: &str, upstreams: &str, max_in_flight: &str) -> String {
    pool("chat", &pool_fields(models, upstreams, max_in_flight))
}

/// The pool `embed`, with no models: legal only as the default pool.
pub fn empty_embed_pool() -> String {
    pool("embed", &pool_fields("[]", &local_upstreams(8002), "2"))
}

/// Document: top-level keys (after `listen_addr`), pools, then trailing tables.
pub fn doc(top: &str, pools: &str, rest: &str) -> String {
    format!("{LISTEN}{top}\n{pools}\n{rest}\n")
}

pub fn minimal() -> String {
    doc("", &chat_pool(), "")
}

/// A document with only the pool `chat`, built from raw TOML values.
pub fn chat_doc(models: &str, upstreams: &str, max_in_flight: &str) -> String {
    doc("", &chat_pool_of(models, upstreams, max_in_flight), "")
}

/// A document with one pool and the given upstream URLs.
pub fn upstreams_doc(urls: &[&str]) -> String {
    chat_doc(M1, &url_list(urls), "4")
}

pub fn upstream_doc(url: &str) -> String {
    upstreams_doc(&[url])
}

/// The default chat pool plus extra trailing tables.
pub fn with_rest(rest: &str) -> String {
    doc("", &chat_pool(), rest)
}

/// The default chat pool, extended with extra lines in the same pool table.
pub fn with_pool_body(extra: &str) -> String {
    doc(
        "",
        &pool("chat", &format!("{}{extra}\n", pool_body("m1", 8001))),
        "",
    )
}

// The same duration written in four places, so a rule can be checked on each.

pub fn connect_doc(v: &str) -> String {
    with_rest(&format!("[timeouts]\nconnect = \"{v}\""))
}

pub fn drain_doc(v: &str) -> String {
    with_rest(&format!("[timeouts]\ndrain = \"{v}\""))
}

pub fn queue_doc(v: &str) -> String {
    with_pool_body(&format!("queue_timeout = \"{v}\""))
}

/// `timeout` stays <= `interval` for every tested interval.
pub fn interval_doc(v: &str) -> String {
    with_rest(&format!(
        "[health_check]\ninterval = \"{v}\"\ntimeout = \"250ms\""
    ))
}

// The engine key variable named in the global table or in the pool's own table.

pub fn global_key_doc(var: &str, mode: &str) -> String {
    with_rest(&format!(
        "[health_check]\nmode = \"{mode}\"\napi_key_env = \"{var}\""
    ))
}

pub fn pool_key_doc(var: &str, mode: &str) -> String {
    with_rest(&format!(
        "[pools.chat.health_check]\nmode = \"{mode}\"\napi_key_env = \"{var}\""
    ))
}

// ---------------------------------------------------------------- queries

pub fn pool_of<'a>(cfg: &'a Config, name: &str) -> Result<&'a Pool, String> {
    cfg.pools
        .get(name)
        .ok_or_else(|| format!("pool `{name}` missing"))
}

pub fn chat(cfg: &Config) -> Result<&Pool, String> {
    pool_of(cfg, "chat")
}

pub fn model_names(pool: &Pool) -> Vec<&str> {
    pool.models.iter().map(ModelName::as_str).collect()
}

/// What a canary asks for, reduced to plain values for comparison.
#[derive(Debug, PartialEq, Eq)]
pub enum Request {
    Get(String),
    Post(String, Vec<u8>),
}

pub fn request_of(canary: &Canary) -> Request {
    match canary {
        Canary::Get { path, .. } => Request::Get(path.as_str().to_owned()),
        Canary::Post { path, body, .. } => Request::Post(path.as_str().to_owned(), body.to_vec()),
    }
}

/// The observable content of a pool's health check.
#[derive(Debug, PartialEq, Eq)]
pub enum Check {
    Off,
    Http(String),
    Generate(Request),
}

/// The check together with the `Authorization` bytes and their sensitivity flag.
#[derive(Debug, PartialEq, Eq)]
pub struct Observed {
    pub check: Check,
    pub authorization: Option<(Vec<u8>, bool)>,
}

fn bearer(value: Option<&HeaderValue>) -> Option<(Vec<u8>, bool)> {
    value.map(|v| (v.as_bytes().to_vec(), v.is_sensitive()))
}

pub fn observe(health: &Health) -> Observed {
    match health {
        Health::Off => Observed {
            check: Check::Off,
            authorization: None,
        },
        Health::Http {
            path,
            authorization,
            ..
        } => Observed {
            check: Check::Http(path.as_str().to_owned()),
            authorization: bearer(authorization.as_ref()),
        },
        Health::Generate {
            canary,
            authorization,
            ..
        } => Observed {
            check: Check::Generate(request_of(canary)),
            authorization: bearer(authorization.as_ref()),
        },
    }
}

pub fn observe_pool(cfg: &Config, name: &str) -> Result<Observed, String> {
    Ok(observe(&pool_of(cfg, name)?.health))
}

pub fn authorization_of(key: &str) -> (Vec<u8>, bool) {
    (format!("Bearer {key}").into_bytes(), true)
}

// ------------------------------------------------------------- assertions

/// Assert that none of the `forbidden` strings appears in the error's `Display`, `Debug` or
/// pretty `Debug` rendering: an error states a fixed reason and never repeats the input.
pub fn assert_no_echo<E: std::error::Error>(err: &E, forbidden: &[&str]) {
    for text in [err.to_string(), format!("{err:?}"), format!("{err:#?}")] {
        for token in forbidden {
            assert!(!text.contains(token), "leaked {token:?}: {text}");
        }
    }
}
