//! Health-check configuration: mode resolution, canaries, engine keys and the pool/global override
//! rules.

mod config_util;

use config_util::*;
use pinchline::config::{Config, Warning};

type Build = fn(&str) -> String;

/// A valid JSON object of exactly `total` bytes: `{"p":"xxx...x"}`.
fn json_of_len(total: usize) -> String {
    let filler = total.saturating_sub(8);
    format!("{{\"p\":\"{}\"}}", "x".repeat(filler))
}

#[test]
fn config_health_settings_errors_name_their_key() {
    let err = rejected(&with_rest("[health_check]\nmode = \"bogus\"")).unwrap();
    assert_eq!(err.key(), Some("health_check.mode"));

    let err = rejected(&with_rest("[pools.chat.health_check]\nmode = \"bogus\"")).unwrap();
    assert_eq!(err.key(), Some("pools.chat.health_check.mode"));

    let err = rejected(&with_rest("[health_check]\nhttp_path = \"health\"")).unwrap();
    assert_eq!(err.key(), Some("health_check.http_path"));

    let err = rejected(&with_rest(
        "[pools.chat.health_check]\nhttp_path = \"health\"",
    ))
    .unwrap();
    assert_eq!(err.key(), Some("pools.chat.health_check.http_path"));

    let err = rejected(&with_rest(
        "[pools.chat.health_check]\ncanary_path = \"v1/completions\"",
    ))
    .unwrap();
    assert_eq!(err.key(), Some("pools.chat.health_check.canary_path"));
}

#[test]
fn config_health_timeout_not_above_interval() {
    let with = |interval: &str, timeout: &str| {
        with_rest(&format!(
            "[health_check]\ninterval = \"{interval}\"\ntimeout = \"{timeout}\""
        ))
    };

    let cfg = parse(&with("5s", "5s")).unwrap();
    assert_eq!(
        (cfg.health_interval, cfg.health_timeout),
        (secs(5), secs(5))
    );

    let err = rejected(&with("5s", "6s")).unwrap();
    assert_eq!(err.key(), Some("health_check.timeout"));

    // Default interval 10s, timeout above it.
    let err = rejected(&with_rest("[health_check]\ntimeout = \"11s\"")).unwrap();
    assert_eq!(err.key(), Some("health_check.timeout"));

    // Interval below the default timeout of 5s.
    let err = rejected(&with_rest("[health_check]\ninterval = \"1s\"")).unwrap();
    assert_eq!(err.key(), Some("health_check.timeout"));
}

#[test]
fn config_canary_body_rules() {
    let override_ = |lines: &str| with_rest(&format!("[pools.chat.health_check]\n{lines}"));

    // canary_body needs canary_path.
    let err = rejected(&override_("canary_body = '{\"a\":1}'")).unwrap();
    assert_eq!(err.key(), Some("pools.chat.health_check.canary_body"));

    // Invalid JSON.
    let err = rejected(&override_(
        "canary_path = \"/v1/x\"\ncanary_body = '{not json'",
    ))
    .unwrap();
    assert_eq!(err.key(), Some("pools.chat.health_check.canary_body"));

    // Size: 4 KiB is the maximum.
    let big = json_of_len(4097);
    assert_eq!(big.len(), 4097);
    let err = rejected(&override_(&format!(
        "canary_path = \"/v1/x\"\ncanary_body = '{big}'"
    )))
    .unwrap();
    assert_eq!(err.key(), Some("pools.chat.health_check.canary_body"));

    let exact = json_of_len(4096);
    assert_eq!(exact.len(), 4096);
    let cfg = parse(&override_(&format!(
        "canary_path = \"/v1/x\"\ncanary_body = '{exact}'"
    )))
    .unwrap();
    assert_eq!(
        observe_pool(&cfg, "chat").unwrap().check,
        Check::Generate(Request::Post("/v1/x".to_owned(), exact.into_bytes()))
    );

    // canary_path alone means GET.
    let cfg = parse(&override_("canary_path = \"/v1/models\"")).unwrap();
    assert_eq!(
        observe_pool(&cfg, "chat").unwrap().check,
        Check::Generate(Request::Get("/v1/models".to_owned()))
    );

    // With a body: POST, kept verbatim.
    let body = "{\"model\":\"m1\",\"input\":\"ping\"}";
    let cfg = parse(&override_(&format!(
        "canary_path = \"/v1/embeddings\"\ncanary_body = '{body}'"
    )))
    .unwrap();
    assert_eq!(
        observe_pool(&cfg, "chat").unwrap().check,
        Check::Generate(Request::Post(
            "/v1/embeddings".to_owned(),
            body.as_bytes().to_vec()
        ))
    );

    // Canary only for an effective generate mode.
    let canary = "canary_path = \"/v1/x\"";
    let canary_both = "canary_path = \"/v1/x\"\ncanary_body = '{\"a\":1}'";
    for lines in [canary, canary_both] {
        for mode in ["http", "off"] {
            // Pool override mode.
            let err = rejected(&override_(&format!("mode = \"{mode}\"\n{lines}"))).unwrap();
            assert!(
                err.key()
                    .is_some_and(|k| k.starts_with("pools.chat.health_check.canary_")),
                "pool mode {mode}: got {:?}",
                err.key()
            );

            // Global mode, canary only on the pool.
            let text =
                format!("[health_check]\nmode = \"{mode}\"\n[pools.chat.health_check]\n{lines}");
            let err = rejected(&with_rest(&text)).unwrap();
            assert!(
                err.key()
                    .is_some_and(|k| k.starts_with("pools.chat.health_check.canary_")),
                "global mode {mode}: got {:?}",
                err.key()
            );
        }
    }

    // Global off, but the pool override re-enables generate: accepted.
    let text = format!(
        "[health_check]\nmode = \"off\"\n[pools.chat.health_check]\nmode = \"generate\"\n{canary}"
    );
    let cfg = parse(&with_rest(&text)).unwrap();
    assert_eq!(
        observe_pool(&cfg, "chat").unwrap().check,
        Check::Generate(Request::Get("/v1/x".to_owned()))
    );
}

/// The path and body bytes of the pool's POST canary.
fn post_canary(cfg: &Config, pool: &str) -> Result<(String, Vec<u8>), String> {
    match observe_pool(cfg, pool)?.check {
        Check::Generate(Request::Post(path, body)) => Ok((path, body)),
        other => Err(format!("expected a POST canary, got {other:?}")),
    }
}

#[test]
fn config_default_canary_body_is_valid_json() {
    let cfg = parse(&minimal()).unwrap();
    let (path, body) = post_canary(&cfg, "chat").unwrap();
    assert_eq!(path, "/v1/completions");
    let value: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(
        value,
        serde_json::json!({
            "model": "m1",
            "prompt": "ping",
            "max_tokens": 1,
            "temperature": 0,
            "stream": false
        })
    );

    // Quotes and backslashes in the model name still give valid JSON, and the
    // FIRST model is used.
    let text = chat_doc("['a\"b\\c', 'second']", &local_upstreams(8001), "4");
    let cfg = parse(&text).unwrap();
    let (_, body) = post_canary(&cfg, "chat").unwrap();
    let value: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(value.get("model").and_then(|m| m.as_str()), Some("a\"b\\c"));
    assert_eq!(value.get("prompt").and_then(|m| m.as_str()), Some("ping"));
}

fn two_pools_default_embed(embed_health: &str, global: &str) -> String {
    doc(
        "default_pool = \"embed\"",
        &format!("{}\n{}", chat_pool(), empty_embed_pool()),
        &format!("{global}\n{embed_health}"),
    )
}

#[test]
fn config_generate_without_models_degrades_to_http_with_warning() {
    let cfg = parse(&two_pools_default_embed("", "")).unwrap();

    assert_eq!(cfg.warnings.len(), 1);
    assert!(
        matches!(&cfg.warnings[0], Warning::HealthDegraded { pool } if pool.as_str() == "embed"),
        "got {:?}",
        cfg.warnings
    );
    assert!(cfg.warnings[0].to_string().contains("embed"));

    assert_eq!(
        observe_pool(&cfg, "embed").unwrap().check,
        Check::Http("/health".to_owned())
    );

    // The pool with a model keeps generate and its canary.
    assert!(matches!(
        observe_pool(&cfg, "chat").unwrap().check,
        Check::Generate(Request::Post(..))
    ));

    // A custom canary means it has something to ask for: no degrade.
    let custom = "[pools.embed.health_check]\ncanary_path = \"/v1/embeddings\"\ncanary_body = '{\"input\":\"ping\"}'";
    let cfg = parse(&two_pools_default_embed(custom, "")).unwrap();
    assert!(cfg.warnings.is_empty(), "got {:?}", cfg.warnings);
    assert_eq!(
        observe_pool(&cfg, "embed").unwrap().check,
        Check::Generate(Request::Post(
            "/v1/embeddings".to_owned(),
            b"{\"input\":\"ping\"}".to_vec()
        ))
    );

    // Effective mode http or off: nothing to degrade, no warning.
    for mode in ["http", "off"] {
        let cfg = parse(&two_pools_default_embed(
            "",
            &format!("[health_check]\nmode = \"{mode}\""),
        ))
        .unwrap();
        assert!(cfg.warnings.is_empty(), "global {mode}: {:?}", cfg.warnings);
    }
}

#[test]
fn config_pool_health_override_wins_over_global() {
    let chat = pool("chat", &pool_body("m1", 8001));
    let embed = pool("embed", &pool_body("m2", 8002));
    let plain = pool("plain", &pool_body("m3", 8003));
    let rest = r#"
[health_check]
mode = "generate"
http_path = "/g"
api_key_env = "GLOBAL_KEY"

[pools.chat.health_check]
mode = "http"
http_path = "/chat-health"
api_key_env = "CHAT_KEY"

[pools.embed.health_check]
canary_path = "/v1/embeddings"
canary_body = '{"model":"m2","input":"ping"}'
"#;
    let text = doc("", &format!("{chat}\n{embed}\n{plain}"), rest);
    let cfg = parse_with(
        &text,
        &[("GLOBAL_KEY", "global-secret"), ("CHAT_KEY", "chat-secret")],
    )
    .unwrap();

    // The pool's own mode, path and key replace the global ones.
    assert_eq!(
        observe_pool(&cfg, "chat").unwrap(),
        Observed {
            check: Check::Http("/chat-health".to_owned()),
            authorization: Some(authorization_of("chat-secret")),
        }
    );

    // A canary-only override keeps the global key.
    assert_eq!(
        observe_pool(&cfg, "embed").unwrap(),
        Observed {
            check: Check::Generate(Request::Post(
                "/v1/embeddings".to_owned(),
                b"{\"model\":\"m2\",\"input\":\"ping\"}".to_vec()
            )),
            authorization: Some(authorization_of("global-secret")),
        }
    );

    // No override: the global mode and key.
    let plain = observe_pool(&cfg, "plain").unwrap();
    assert!(matches!(plain.check, Check::Generate(Request::Post(..))));
    assert_eq!(plain.authorization, Some(authorization_of("global-secret")));
}

#[test]
fn config_api_key_env_rules() {
    // Invalid variable names, in every mode.
    for mode in ["generate", "http", "off"] {
        for bad in ["", "1KEY", "MY-KEY", "MY KEY", "A=B"] {
            // Even when the (nonsensical) variable would resolve.
            let vars = [(bad, "value")];
            let err = rejected_with(&global_key_doc(bad, mode), &vars).unwrap();
            assert_eq!(
                err.key(),
                Some("health_check.api_key_env"),
                "{mode} {bad:?}"
            );

            let err = rejected_with(&pool_key_doc(bad, mode), &vars).unwrap();
            assert_eq!(
                err.key(),
                Some("pools.chat.health_check.api_key_env"),
                "{mode} {bad:?}"
            );
        }

        // Variable unset, empty, or not a valid header value.
        let bad_values: [Option<&str>; 5] = [
            None,
            Some(""),
            Some("line\nbreak"),
            Some("ctl\u{1}char"),
            Some("del\u{7f}char"),
        ];
        for value in bad_values {
            let vars: Vec<(&str, &str)> = value.map(|v| ("MY_KEY", v)).into_iter().collect();
            let err = rejected_with(&global_key_doc("MY_KEY", mode), &vars).unwrap();
            assert_eq!(
                err.key(),
                Some("health_check.api_key_env"),
                "{mode} {value:?}"
            );
            let err = rejected_with(&pool_key_doc("MY_KEY", mode), &vars).unwrap();
            assert_eq!(
                err.key(),
                Some("pools.chat.health_check.api_key_env"),
                "{mode} {value:?}"
            );
        }

        // Valid in every mode.
        let vars = [("MY_KEY", "sk-abc123")];
        parse_with(&global_key_doc("MY_KEY", mode), &vars).unwrap();
        parse_with(&pool_key_doc("MY_KEY", mode), &vars).unwrap();
    }

    // Resolved header: `Bearer <key>`, sensitive.
    let cfg = parse_with(
        &global_key_doc("MY_KEY", "http"),
        &[("MY_KEY", "sk-abc123")],
    )
    .unwrap();
    assert_eq!(
        observe_pool(&cfg, "chat").unwrap().authorization,
        Some(authorization_of("sk-abc123"))
    );

    let cfg = parse_with(&pool_key_doc("MY_KEY", "http"), &[("MY_KEY", "sk-abc123")]).unwrap();
    assert_eq!(
        observe_pool(&cfg, "chat").unwrap().authorization,
        Some(authorization_of("sk-abc123"))
    );

    // A validated key is not applied in `off`: there is no request to carry it.
    let cfg = parse_with(&global_key_doc("MY_KEY", "off"), &[("MY_KEY", "sk-abc123")]).unwrap();
    assert_eq!(observe_pool(&cfg, "chat").unwrap().authorization, None);
}

#[test]
fn api_key_with_surrounding_whitespace_is_rejected() {
    // The value must have no leading or trailing whitespace. A key
    // pasted with a newline or a space would be sent to the engine as a different key.
    let global = |mode: &str| global_key_doc("MY_KEY", mode);
    let per_pool = |mode: &str| pool_key_doc("MY_KEY", mode);
    let bad_values = [
        " sk-abc",
        "sk-abc ",
        " sk-abc ",
        "  sk-abc",
        "sk-abc  ",
        "\tsk-abc",
        "sk-abc\t",
        "\tsk-abc\t",
        "\u{00a0}sk-abc",
        "sk-abc\u{00a0}",
        "\u{2003}sk-abc",
        "sk-abc\u{2003}",
        "\u{00a0}",
        " ",
        "   ",
        "\t",
        " \t ",
    ];

    for mode in ["generate", "http", "off"] {
        for value in bad_values {
            let vars = [("MY_KEY", value)];
            let err = rejected_with(&global(mode), &vars).unwrap();
            assert_eq!(
                err.key(),
                Some("health_check.api_key_env"),
                "{mode} {value:?}"
            );
            let err = rejected_with(&per_pool(mode), &vars).unwrap();
            assert_eq!(
                err.key(),
                Some("pools.chat.health_check.api_key_env"),
                "{mode} {value:?}"
            );
            // The key is never echoed, whitespace or not.
            assert_no_echo(&err, &["sk-abc"]);
        }

        // Control: the same value without the whitespace stays valid, also with inner spaces.
        for value in ["sk-abc", "sk-abc def", "sk\tabc"] {
            let vars = [("MY_KEY", value)];
            parse_with(&global(mode), &vars).unwrap();
            parse_with(&per_pool(mode), &vars).unwrap();
        }
    }
}

#[test]
fn config_api_key_value_never_in_error_or_debug() {
    let secret = "S3cr3t-VALUE-xyz";
    let text = with_rest("[health_check]\napi_key_env = \"MY_KEY\"");

    let cfg = parse_with(&text, &[("MY_KEY", secret)]).unwrap();
    let health = &chat(&cfg).unwrap().health;
    for rendering in [
        format!("{cfg:?}"),
        format!("{cfg:#?}"),
        format!("{health:?}"),
        format!("{health:#?}"),
    ] {
        assert!(!rendering.contains(secret), "secret leaked in Debug");
    }

    // A value that is not a valid header (control char) and a normal-looking
    // secret that is rejected for another reason: neither may be echoed.
    let bad_secret = "S3cr3t\nVALUE-xyz";
    let err = rejected_with(&text, &[("MY_KEY", bad_secret)]).unwrap();
    assert_no_echo(&err, &["S3cr3t", "VALUE-xyz"]);

    // Wrong variable name on a good secret: the secret is in the env but unused.
    let err = rejected_with(&text, &[("OTHER_KEY", secret)]).unwrap();
    assert_no_echo(&err, &[secret]);
}

#[test]
fn config_api_key_env_message_mentions_utf8() {
    let text = with_rest("[health_check]\napi_key_env = \"MY_KEY_VAR\"");

    // Unset.
    let err = rejected(&text).unwrap();
    let shown = err.to_string();
    assert!(
        shown.contains("unset, empty or not valid UTF-8"),
        "`{shown}`"
    );
    assert!(shown.contains("MY_KEY_VAR"), "`{shown}`");
    assert!(!shown.contains("unset or empty"), "old wording: `{shown}`");

    // Empty.
    let err = rejected_with(&text, &[("MY_KEY_VAR", "")]).unwrap();
    let shown = err.to_string();
    assert!(
        shown.contains("unset, empty or not valid UTF-8"),
        "`{shown}`"
    );
    assert!(shown.contains("MY_KEY_VAR"), "`{shown}`");

    // A secret next to it in the environment is never echoed.
    let err = rejected_with(&text, &[("OTHER_VAR", "S3cr3t-xyz")]).unwrap();
    assert_no_echo(&err, &["S3cr3t-xyz"]);
}

#[test]
fn config_health_paths_must_be_valid_path_and_query() {
    // Every rejected value carries PATHSECRET so echoing it is detectable.
    // `/a<b` is not a valid path-and-query for `http::uri::PathAndQuery` (http 1.5).
    let bad = [
        "/PATHSECRET a",
        "/PATHSECRET\\r\\nx",
        "/PATHSECRET\\tx",
        "/PATHSECRET\\u0001x",
        "/PATHSECRET#frag",
        "/PATHSECRET/a#b",
        "/PATHSECRET a b?c",
        "/PATHSECRET<b",
    ];
    let good = ["/health", "/v1/completions", "/a?b=c", "/"];

    let cases: [(&str, Build); 4] = [
        ("health_check.http_path", |v| {
            with_rest(&format!("[health_check]\nhttp_path = \"{v}\""))
        }),
        ("health_check.http_path", |v| {
            with_rest(&format!(
                "[health_check]\nmode = \"off\"\nhttp_path = \"{v}\""
            ))
        }),
        ("pools.chat.health_check.http_path", |v| {
            with_rest(&format!("[pools.chat.health_check]\nhttp_path = \"{v}\""))
        }),
        ("pools.chat.health_check.canary_path", |v| {
            with_rest(&format!(
                "[pools.chat.health_check]\nmode = \"generate\"\ncanary_path = \"{v}\""
            ))
        }),
    ];

    for (key, build) in cases {
        for v in bad {
            let err = rejected(&build(v)).unwrap();
            assert_eq!(err.key(), Some(key), "{key} = {v:?}");
            assert_no_echo(&err, &["PATHSECRET"]);
        }
        for v in good {
            let res = parse(&build(v));
            assert!(res.is_ok(), "{key} = {v}: {:?}", res.err());
        }
    }
}

#[test]
fn config_health_paths_must_be_visible_ascii() {
    // Each bad path contains VISTOKEN so an echo is detectable. Values are TOML
    // basic strings, so escapes are written as TOML escapes.
    let bad = [
        "/VISTOKEN\\u00e9",
        "/VISTOKEN\\u200bb",
        "/VISTOKEN a",
        "/VISTOKEN\\u007fb",
        "/VISTOKEN\\U0001F600",
        "/\\u00e9",
        "/a\\u200bb",
        "/a b",
        "/a\\u007fb",
    ];
    let good = ["/health", "/a?b=c", "/v1/x-y_z.json"];

    let cases: [(&str, Build); 3] = [
        ("health_check.http_path", |v| {
            with_rest(&format!("[health_check]\nhttp_path = \"{v}\""))
        }),
        ("pools.chat.health_check.http_path", |v| {
            with_rest(&format!("[pools.chat.health_check]\nhttp_path = \"{v}\""))
        }),
        ("pools.chat.health_check.canary_path", |v| {
            with_rest(&format!(
                "[pools.chat.health_check]\nmode = \"generate\"\ncanary_path = \"{v}\""
            ))
        }),
    ];
    for (key, build) in cases {
        for v in bad {
            let err = rejected(&build(v)).unwrap();
            assert_eq!(err.key(), Some(key), "{key} = {v:?}");
            assert_no_echo(&err, &["VISTOKEN"]);
        }
        for v in good {
            let res = parse(&build(v));
            assert!(res.is_ok(), "{key} = {v}: {:?}", res.err());
        }
    }
}

// ------------------------------------------------------- health variants

/// Where the engine API key is configured for a table row.
#[derive(Clone, Copy)]
enum KeyAt {
    Nowhere,
    Global,
    Pool,
}

/// The check a row must resolve to.
#[derive(Clone, Copy)]
enum Want {
    Off,
    Http,
    /// The default canary, which asks this model for one token.
    DefaultCanary(&'static str),
    CanaryGet(&'static str),
    CanaryPost(&'static str, &'static str),
}

struct Row {
    label: &'static str,
    global_mode: Option<&'static str>,
    pool_mode: Option<&'static str>,
    /// `canary_path`, and `canary_body` when present.
    canary: Option<(&'static str, Option<&'static str>)>,
    models: &'static [&'static str],
    key: KeyAt,
    want: Want,
    /// Whether the pool must degrade, with its warning.
    degrades: bool,
}

const KEY_VAR: &str = "HEALTH_KEY";
const KEY_VALUE: &str = "sk-health-test";

fn row_text(row: &Row) -> String {
    let models = row
        .models
        .iter()
        .map(|m| format!("'{m}'"))
        .collect::<Vec<_>>()
        .join(", ");
    let body = pool_fields(&format!("[{models}]"), &local_upstreams(8001), "4");

    let mut global = Vec::new();
    if let Some(mode) = row.global_mode {
        global.push(format!("[health_check]\nmode = \"{mode}\"\n"));
    }
    if matches!(row.key, KeyAt::Global) {
        if row.global_mode.is_none() {
            global.push("[health_check]\n".to_owned());
        }
        global.push(format!("api_key_env = \"{KEY_VAR}\"\n"));
    }
    let global = global.concat();

    let mut per_pool = Vec::new();
    if let Some(mode) = row.pool_mode {
        per_pool.push(format!("mode = \"{mode}\""));
    }
    if let Some((path, body)) = row.canary {
        per_pool.push(format!("canary_path = \"{path}\""));
        if let Some(body) = body {
            per_pool.push(format!("canary_body = '{body}'"));
        }
    }
    if matches!(row.key, KeyAt::Pool) {
        per_pool.push(format!("api_key_env = \"{KEY_VAR}\""));
    }
    let pool_health = if per_pool.is_empty() {
        String::new()
    } else {
        format!("[pools.chat.health_check]\n{}\n", per_pool.join("\n"))
    };

    // The pool is always the default pool, so an empty model list is legal.
    doc(
        "default_pool = \"chat\"",
        &pool("chat", &body),
        &format!("{global}\n{pool_health}"),
    )
}

fn check_row(row: &Row) -> Result<(), String> {
    let label = row.label;
    let cfg = parse_with(&row_text(row), &[(KEY_VAR, KEY_VALUE)])
        .map_err(|e| format!("{label}: rejected: {e}"))?;
    let observed = observe_pool(&cfg, "chat")?;

    match (row.want, &observed.check) {
        (Want::Off, Check::Off) => {}
        (Want::Http, Check::Http(path)) if path == "/health" => {}
        (Want::CanaryGet(want), Check::Generate(Request::Get(path))) if path == want => {}
        (Want::CanaryPost(want_path, want_body), Check::Generate(Request::Post(path, body)))
            if path == want_path && body == want_body.as_bytes() => {}
        (Want::DefaultCanary(model), Check::Generate(Request::Post(path, body))) => {
            if path != "/v1/completions" {
                return Err(format!("{label}: default canary path {path}"));
            }
            let value: serde_json::Value = serde_json::from_slice(body)
                .map_err(|e| format!("{label}: canary body is not JSON: {e}"))?;
            if value.get("model").and_then(|m| m.as_str()) != Some(model) {
                return Err(format!("{label}: canary must ask `{model}`, got {value}"));
            }
        }
        (_, other) => return Err(format!("{label}: unexpected check {other:?}")),
    }

    // The key is carried by every check that makes a request, and by none else.
    let carries_key = !matches!(observed.check, Check::Off) && !matches!(row.key, KeyAt::Nowhere);
    let want_auth = carries_key.then(|| (format!("Bearer {KEY_VALUE}").into_bytes(), true));
    if observed.authorization != want_auth {
        return Err(format!(
            "{label}: authorization {:?}",
            observed.authorization
        ));
    }

    let health = format!("{:?}", pool_of(&cfg, "chat")?.health);
    if health.contains(KEY_VALUE) {
        return Err(format!("{label}: key leaked in Debug"));
    }
    if carries_key && !health.contains("Sensitive") {
        return Err(format!("{label}: Debug must show the header as sensitive"));
    }

    let warned = matches!(
        cfg.warnings.as_slice(),
        [Warning::HealthDegraded { pool }] if pool.as_str() == "chat"
    );
    if row.degrades && !warned {
        return Err(format!(
            "{label}: expected one degrade warning, got {:?}",
            cfg.warnings
        ));
    }
    if !row.degrades && !cfg.warnings.is_empty() {
        return Err(format!("{label}: unexpected warnings {:?}", cfg.warnings));
    }
    Ok(())
}

const CUSTOM_BODY: &str = r#"{"model":"x","input":"ping"}"#;

fn base_row(label: &'static str) -> Row {
    Row {
        label,
        global_mode: None,
        pool_mode: None,
        canary: None,
        models: &["m1"],
        key: KeyAt::Nowhere,
        want: Want::DefaultCanary("m1"),
        degrades: false,
    }
}

fn health_rows_for_defaults_and_degrades() -> Vec<Row> {
    let row = base_row;
    vec![
        row("defaults: generate with the default canary"),
        Row {
            models: &["m1", "m2"],
            ..row("the default canary asks the first model")
        },
        Row {
            models: &[],
            want: Want::Http,
            degrades: true,
            ..row("generate without models degrades to http")
        },
        Row {
            models: &[],
            key: KeyAt::Global,
            want: Want::Http,
            degrades: true,
            ..row("a degraded pool keeps the key")
        },
        Row {
            global_mode: Some("generate"),
            models: &[],
            want: Want::Http,
            degrades: true,
            ..row("an explicit global generate degrades too")
        },
        Row {
            pool_mode: Some("generate"),
            models: &[],
            want: Want::Http,
            degrades: true,
            ..row("an explicit pool generate degrades too")
        },
        Row {
            global_mode: Some("http"),
            want: Want::Http,
            ..row("global http")
        },
        Row {
            global_mode: Some("http"),
            models: &[],
            want: Want::Http,
            ..row("http without models is not a degrade")
        },
    ]
}

fn health_rows_for_modes() -> Vec<Row> {
    let row = base_row;
    vec![
        Row {
            global_mode: Some("off"),
            want: Want::Off,
            ..row("global off")
        },
        Row {
            global_mode: Some("off"),
            key: KeyAt::Global,
            want: Want::Off,
            ..row("off keeps no authorization even with a key")
        },
        Row {
            global_mode: Some("off"),
            models: &[],
            want: Want::Off,
            ..row("off without models is not a degrade")
        },
        Row {
            global_mode: Some("off"),
            pool_mode: Some("generate"),
            want: Want::DefaultCanary("m1"),
            ..row("pool generate overrides global off")
        },
        Row {
            global_mode: Some("off"),
            pool_mode: Some("http"),
            want: Want::Http,
            ..row("pool http overrides global off")
        },
        Row {
            global_mode: Some("generate"),
            pool_mode: Some("off"),
            key: KeyAt::Pool,
            want: Want::Off,
            ..row("pool off overrides global generate")
        },
        Row {
            pool_mode: Some("http"),
            key: KeyAt::Pool,
            want: Want::Http,
            ..row("pool http with a pool key")
        },
        Row {
            global_mode: Some("http"),
            pool_mode: Some("generate"),
            canary: Some(("/v1/models", None)),
            want: Want::CanaryGet("/v1/models"),
            ..row("canary_path alone is a GET")
        },
    ]
}

fn health_rows_for_canaries_and_keys() -> Vec<Row> {
    let row = base_row;
    vec![
        Row {
            canary: Some(("/v1/embeddings", Some(CUSTOM_BODY))),
            want: Want::CanaryPost("/v1/embeddings", CUSTOM_BODY),
            ..row("canary_path with a body is a POST kept verbatim")
        },
        Row {
            canary: Some(("/v1/embeddings", Some(CUSTOM_BODY))),
            models: &[],
            want: Want::CanaryPost("/v1/embeddings", CUSTOM_BODY),
            ..row("a custom canary needs no model and does not degrade")
        },
        Row {
            canary: Some(("/health_generate", None)),
            models: &[],
            key: KeyAt::Global,
            want: Want::CanaryGet("/health_generate"),
            ..row("a custom GET canary with a global key and no models")
        },
        Row {
            canary: Some(("/v1/embeddings", Some(CUSTOM_BODY))),
            key: KeyAt::Pool,
            want: Want::CanaryPost("/v1/embeddings", CUSTOM_BODY),
            ..row("a custom canary with a pool key")
        },
        Row {
            key: KeyAt::Global,
            ..row("generate with a global key")
        },
        Row {
            key: KeyAt::Pool,
            ..row("generate with a pool key")
        },
    ]
}

#[test]
fn config_health_combinations_produce_the_right_variant() {
    let rows: Vec<Row> = health_rows_for_defaults_and_degrades()
        .into_iter()
        .chain(health_rows_for_modes())
        .chain(health_rows_for_canaries_and_keys())
        .collect();

    let failures: Vec<String> = rows.iter().filter_map(|r| check_row(r).err()).collect();
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[test]
fn config_health_timing_is_global() {
    // The built-in defaults.
    let cfg = parse(&minimal()).unwrap();
    assert_eq!(
        (cfg.health_interval, cfg.health_timeout),
        (secs(10), secs(5))
    );

    // Only the global table sets them, and every pool is checked on that timing.
    let chat = pool("chat", &pool_body("m1", 8001));
    let embed = pool("embed", &pool_body("m2", 8002));
    let rest = "[health_check]\ninterval = \"30s\"\ntimeout = \"2s\"\n\
                [pools.chat.health_check]\nmode = \"http\"\n\
                [pools.embed.health_check]\nmode = \"off\"";
    let cfg = parse(&doc("", &format!("{chat}\n{embed}"), rest)).unwrap();
    assert_eq!(
        (cfg.health_interval, cfg.health_timeout),
        (secs(30), secs(2))
    );

    // A pool cannot carry its own timing: the keys do not exist there.
    for line in ["interval = \"1s\"", "timeout = \"1s\""] {
        let err = rejected(&with_rest(&format!("[pools.chat.health_check]\n{line}"))).unwrap();
        let key = line.split(' ').next().unwrap_or_default();
        assert!(err.to_string().contains(key), "`{err}` must name `{key}`");
        assert_eq!(err.key(), None);
    }
}
