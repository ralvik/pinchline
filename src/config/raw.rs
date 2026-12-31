//! Serde shapes of the TOML document, before validation.

use std::collections::BTreeMap;

use serde::Deserialize;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct RawConfig {
    pub(super) listen_addr: String,
    pub(super) admin_addr: Option<String>,
    pub(super) default_pool: Option<String>,
    pub(super) allowed_path_prefixes: Option<Vec<String>>,
    #[serde(default)]
    pub(super) pools: BTreeMap<String, RawPool>,
    #[serde(default)]
    pub(super) timeouts: RawTimeouts,
    #[serde(default)]
    pub(super) limits: RawLimits,
    #[serde(default)]
    pub(super) health_check: RawGlobalHealth,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct RawPool {
    pub(super) models: Vec<String>,
    pub(super) upstreams: Vec<String>,
    pub(super) max_in_flight: u32,
    pub(super) max_queue_depth: Option<u32>,
    pub(super) queue_timeout: Option<String>,
    pub(super) health_check: Option<RawPoolHealth>,
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct RawTimeouts {
    pub(super) connect: Option<String>,
    pub(super) ttft: Option<String>,
    pub(super) inter_token_idle: Option<String>,
    pub(super) request_total: Option<String>,
    pub(super) client_write_stall: Option<String>,
    pub(super) client_idle: Option<String>,
    pub(super) request_body: Option<String>,
    pub(super) drain: Option<String>,
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct RawLimits {
    pub(super) max_connections: Option<u32>,
    pub(super) max_header_bytes: Option<u64>,
    pub(super) max_body_bytes: Option<u64>,
    pub(super) global_body_budget_bytes: Option<u64>,
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct RawGlobalHealth {
    pub(super) mode: Option<String>,
    pub(super) interval: Option<String>,
    pub(super) timeout: Option<String>,
    pub(super) http_path: Option<String>,
    pub(super) api_key_env: Option<String>,
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct RawPoolHealth {
    pub(super) mode: Option<String>,
    pub(super) http_path: Option<String>,
    pub(super) api_key_env: Option<String>,
    pub(super) canary_path: Option<String>,
    pub(super) canary_body: Option<String>,
}
