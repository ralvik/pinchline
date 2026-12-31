//! Configuration contract.

use std::path::PathBuf;

use pinchline::config::{Config, ModelName, ParseError, PoolName};

mod config_util;

use config_util::*;

// ------------------------------------------------------------------ tests

#[test]
fn config_minimal_valid_gets_defaults() {
    let cfg = parse(&minimal()).unwrap();

    assert_eq!(cfg.listen_addr, "127.0.0.1:8000".parse().unwrap());
    assert_eq!(cfg.admin_addr, None);
    assert_eq!(cfg.default_pool, None);
    assert_eq!(cfg.allowed_path_prefixes, vec!["/v1/".to_owned()]);
    assert_eq!(cfg.warnings, []);

    let t = cfg.timeouts;
    assert_eq!(t.connect, secs(2));
    assert_eq!(t.ttft, secs(60));
    assert_eq!(t.inter_token_idle, secs(15));
    assert_eq!(t.request_total, secs(300));
    assert_eq!(t.client_write_stall, secs(15));
    assert_eq!(t.client_idle, secs(120));
    assert_eq!(t.request_body, secs(30));
    assert_eq!(t.drain, secs(30));

    let l = cfg.limits;
    assert_eq!(l.max_connections, 10_000);
    assert_eq!(l.max_header_bytes.get(), 16_384);
    assert_eq!(l.max_body_bytes.get(), 10_485_760);
    assert_eq!(l.global_body_budget_bytes.get(), 268_435_456);

    assert_eq!(cfg.pools.len(), 1);
    let p = chat(&cfg).unwrap();
    assert_eq!(model_names(p), vec!["m1"]);
    assert_eq!(p.upstreams.len(), 1);
    assert_eq!(p.upstreams[0].identity().as_str(), "127.0.0.1:8001");
    assert_eq!(p.max_in_flight, 4);
    assert_eq!(p.max_queue_depth, 32);
    assert_eq!(p.queue_timeout, secs(2));

    // Health timing is global; the pool is checked with a one-token canary.
    assert_eq!(cfg.health_interval, secs(10));
    assert_eq!(cfg.health_timeout, secs(5));
    let observed = observe(&p.health);
    assert!(
        matches!(observed.check, Check::Generate(Request::Post(..))),
        "generate mode with a model has a POST canary, got {:?}",
        observed.check
    );
    assert_eq!(observed.authorization, None);
}

#[test]
fn config_example_matches_defaults() {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("config.example.toml");
    let text = std::fs::read_to_string(&path).unwrap();
    let example = parse(&text).unwrap();
    let base = parse(&minimal()).unwrap();

    // Explicitly set in the example, not defaults.
    assert_eq!(example.listen_addr, "0.0.0.0:8000".parse().unwrap());
    assert_eq!(example.admin_addr, Some("127.0.0.1:9090".parse().unwrap()));
    assert_eq!(
        example.default_pool.as_ref().map(PoolName::as_str),
        Some("chat")
    );
    assert_eq!(example.warnings, []);

    // Everything else equals the built-in defaults.
    assert_eq!(example.timeouts, base.timeouts);
    assert_eq!(example.limits, base.limits);
    assert_eq!(example.allowed_path_prefixes, base.allowed_path_prefixes);
    assert_eq!(example.health_interval, base.health_interval);
    assert_eq!(example.health_timeout, base.health_timeout);

    assert_eq!(example.pools.len(), 1);
    let ep = chat(&example).unwrap();
    let bp = chat(&base).unwrap();
    assert_eq!(ep.max_queue_depth, bp.max_queue_depth);
    assert_eq!(ep.queue_timeout, bp.queue_timeout);
    assert_eq!(ep.max_in_flight, 64);
    assert_eq!(model_names(ep), vec!["meta-llama/Llama-3.3-70B-Instruct"]);
    let ups: Vec<&str> = ep.upstreams.iter().map(|u| u.identity().as_str()).collect();
    assert_eq!(ups, vec!["127.0.0.1:8001", "127.0.0.1:8002"]);

    // The same kind of health check as the defaults: a POST canary and no key.
    let eh = observe(&ep.health);
    assert!(
        matches!(&eh.check, Check::Generate(Request::Post(path, _)) if path == "/v1/completions"),
        "got {:?}",
        eh.check
    );
    assert_eq!(eh.authorization, None);
}

#[test]
fn config_unknown_field_rejected() {
    // (label, text, leaf key that must be named)
    let cases: Vec<(&str, String, &str)> = vec![
        ("top level", doc("bogus = 1", &chat_pool(), ""), "bogus"),
        (
            "stale redis table",
            with_rest("[redis]\nurl = \"redis://x\""),
            "redis",
        ),
        (
            "timeouts table",
            with_rest("[timeouts]\nbogus = \"1s\""),
            "bogus",
        ),
        ("limits table", with_rest("[limits]\nbogus = 1"), "bogus"),
        (
            "global health_check table",
            with_rest("[health_check]\nbogus = 1"),
            "bogus",
        ),
        ("pool table", with_pool_body("bogus = 1"), "bogus"),
        (
            "pool health_check table",
            with_rest("[pools.chat.health_check]\nbogus = 1"),
            "bogus",
        ),
    ];
    for (label, text, leaf) in cases {
        let err = rejected(&text).unwrap();
        assert!(
            err.to_string().contains(leaf),
            "{label}: `{err}` must name `{leaf}`"
        );
        assert_eq!(err.key(), None, "{label}: deserializer error has no key");
    }
}

#[test]
fn config_requires_at_least_one_pool() {
    // Explicit empty table: a validation error on `pools`.
    let err = rejected(&doc("", "[pools]", "")).unwrap();
    assert_eq!(err.key(), Some("pools"));
    assert!(err.to_string().contains("pools"));

    // No pools at all: rejected, and the message points at `pools`.
    let err = rejected(&doc("", "", "")).unwrap();
    assert!(err.to_string().contains("pools"), "got `{err}`");
}

#[test]
fn config_default_pool_must_exist() {
    let err = rejected(&doc("default_pool = \"nope\"", &chat_pool(), "")).unwrap();
    assert_eq!(err.key(), Some("default_pool"));

    let cfg = parse(&doc("default_pool = \"chat\"", &chat_pool(), "")).unwrap();
    assert_eq!(
        cfg.default_pool.as_ref().map(PoolName::as_str),
        Some("chat")
    );
}

#[test]
fn config_pool_name_rules() {
    let long32 = "a".repeat(32);
    let long33 = "a".repeat(33);
    let valid = [
        "a",
        "chat",
        "a-b_c",
        "0",
        "9-lives",
        "--",
        "-a",
        "a-",
        long32.as_str(),
    ];
    for name in valid {
        let text = doc("", &pool(name, &pool_body("m1", 8001)), "");
        let result = parse(&text);
        assert!(result.is_ok(), "pool name {name:?} must be accepted");
        let Ok(cfg) = result else { continue };
        assert!(cfg.pools.contains_key(name), "{name} must be accepted");
    }

    let invalid = ["", "-", long33.as_str(), "Chat", "a.b", "a b", "a/b", "é"];
    for name in invalid {
        let text = doc("", &pool(name, &pool_body("m1", 8001)), "");
        let err = rejected(&text).unwrap();
        assert_eq!(
            err.key().map(str::to_owned),
            Some(format!("pools.{name}")),
            "{name:?}"
        );
    }

    // `-` is the `pool` label of a request that has no pool yet, so no pool may take it. The
    // message must say so: the character class it quotes does allow the character.
    let text = doc("", &pool("-", &pool_body("m1", 8001)), "");
    let shown = rejected(&text).unwrap().to_string();
    assert!(
        shown.contains("\"-\"") || shown.contains("`-`"),
        "the message must say that `-` alone is refused: `{shown}`"
    );
}

#[test]
fn config_empty_models_only_for_default_pool() {
    let two = |default: &str| {
        doc(
            default,
            &format!("{}\n{}", chat_pool(), empty_embed_pool()),
            "",
        )
    };

    // Empty models on a non-default pool.
    let err = rejected(&two("default_pool = \"chat\"")).unwrap();
    assert_eq!(err.key(), Some("pools.embed.models"));

    // No default pool at all: still rejected.
    let err = rejected(&two("")).unwrap();
    assert_eq!(err.key(), Some("pools.embed.models"));

    // The default pool may have an empty list.
    let cfg = parse(&two("default_pool = \"embed\"")).unwrap();
    assert!(cfg.pools.get("embed").is_some_and(|p| p.models.is_empty()));

    // A single pool with empty models and no default is rejected.
    let text = chat_doc("[]", &local_upstreams(8001), "2");
    let err = rejected(&text).unwrap();
    assert_eq!(err.key(), Some("pools.chat.models"));
}

#[test]
fn config_model_in_two_pools_rejected() {
    let a = pool("a", &pool_body("same-model", 8001));
    let b = pool("b", &pool_body("same-model", 8002));
    let err = rejected(&doc("", &format!("{a}\n{b}"), "")).unwrap();
    assert_eq!(err.key(), Some("pools.b.models"));

    // Control: distinct models are accepted.
    let b_ok = pool("b", &pool_body("other-model", 8002));
    parse(&doc("", &format!("{a}\n{b_ok}"), "")).unwrap();
}

#[test]
fn duplicate_model_in_same_pool_is_rejected() {
    // Listing a model twice in one pool is rejected, like listing it in two.
    let with = |models: &str, default: &str| {
        doc(
            default,
            &chat_pool_of(models, &local_upstreams(8001), "4"),
            "",
        )
    };
    // Control: distinct models are accepted.
    parse(&with("[\"m1\", \"m2\"]", "")).unwrap();

    for models in [
        "[\"m1\", \"m1\"]",
        "[\"m1\", \"m2\", \"m1\"]",
        "[\"m1\", \"m1\", \"m1\"]",
        "[\"a\", \"b\", \"b\", \"c\"]",
    ] {
        for default in ["", "default_pool = \"chat\""] {
            let err = rejected(&with(models, default)).unwrap();
            assert_eq!(err.key(), Some("pools.chat.models"), "{models} {default}");
            let shown = err.to_string();
            assert!(
                shown.contains("pools.chat.models"),
                "the error must name the key: `{shown}`"
            );
        }
    }

    // Names that differ only in case or by a trailing space are different names.
    parse(&with("[\"M1\", \"m1\", \"m1 \"]", "")).unwrap();
}

#[test]
fn config_max_in_flight_required_and_nonzero() {
    let no_cap = doc(
        "",
        &pool(
            "chat",
            "models = [\"m1\"]\nupstreams = [\"http://127.0.0.1:8001\"]\n",
        ),
        "",
    );
    let err = rejected(&no_cap).unwrap();
    assert!(err.to_string().contains("max_in_flight"), "got `{err}`");

    let with = |v: &str| chat_doc(M1, &local_upstreams(8001), v);
    let err = rejected(&with("0")).unwrap();
    assert_eq!(err.key(), Some("pools.chat.max_in_flight"));

    rejected(&with("-1")).unwrap();
    rejected(&with("4294967296")).unwrap();

    let cfg = parse(&with("1")).unwrap();
    assert_eq!(chat(&cfg).unwrap().max_in_flight, 1);
}

#[test]
fn config_durations_parse_and_nonzero() {
    let good = [("250ms", ms(250)), ("5s", secs(5)), ("2m", secs(120))];
    let bad = ["0s", "0ms", "0m", "5", "5h", "-1s", "1.5s", "", "s"];

    for (text, want) in good {
        let cfg = parse(&connect_doc(text)).unwrap();
        assert_eq!(cfg.timeouts.connect, want, "timeouts.connect = {text}");

        let cfg = parse(&queue_doc(text)).unwrap();
        assert_eq!(
            chat(&cfg).unwrap().queue_timeout,
            want,
            "queue_timeout = {text}"
        );

        let cfg = parse(&interval_doc(text)).unwrap();
        assert_eq!(cfg.health_interval, want, "interval = {text}");
    }

    for text in bad {
        let err = rejected(&connect_doc(text)).unwrap();
        assert_eq!(err.key(), Some("timeouts.connect"), "connect = {text:?}");

        let err = rejected(&queue_doc(text)).unwrap();
        assert_eq!(
            err.key(),
            Some("pools.chat.queue_timeout"),
            "queue_timeout = {text:?}"
        );

        let err = rejected(&interval_doc(text)).unwrap();
        assert_eq!(
            err.key(),
            Some("health_check.interval"),
            "interval = {text:?}"
        );
    }
}

#[test]
fn config_queue_timeout_must_be_valid_even_when_queue_depth_zero() {
    // The value is not used with depth 0, but it must still be valid.
    let text = with_pool_body("max_queue_depth = 0\nqueue_timeout = \"5s\"");
    let cfg = parse(&text).unwrap();
    assert_eq!(chat(&cfg).unwrap().max_queue_depth, 0);
    assert_eq!(chat(&cfg).unwrap().queue_timeout, secs(5));

    for depth in [0, 1] {
        for bad in ["0s", "5h", "1441m", "garbage"] {
            let text = with_pool_body(&format!(
                "max_queue_depth = {depth}\nqueue_timeout = \"{bad}\""
            ));
            let err = rejected(&text).unwrap();
            assert_eq!(
                err.key(),
                Some("pools.chat.queue_timeout"),
                "depth {depth}, queue_timeout = {bad:?}"
            );
        }
    }
}

#[test]
fn config_addresses_rules() {
    // listen_addr is required.
    let missing = format!("{}\n", chat_pool());
    let err = rejected(&missing).unwrap();
    assert!(err.to_string().contains("listen_addr"), "got `{err}`");

    let with_listen = |v: &str| format!("listen_addr = \"{v}\"\n{}\n", chat_pool());
    for bad in ["nope", "0.0.0.0", "0.0.0.0:99999", ":8000", ""] {
        let err = rejected(&with_listen(bad)).unwrap();
        assert_eq!(err.key(), Some("listen_addr"), "{bad:?}");
    }
    for good in ["127.0.0.1:8000", "0.0.0.0:80", "[::1]:8000", "[::]:9090"] {
        let cfg = parse(&with_listen(good)).unwrap();
        assert_eq!(cfg.listen_addr, good.parse().unwrap(), "{good}");
    }

    let with_admin = |v: &str| doc(&format!("admin_addr = \"{v}\""), &chat_pool(), "");
    for bad in ["nope", "127.0.0.1", "127.0.0.1:70000", ""] {
        let err = rejected(&with_admin(bad)).unwrap();
        assert_eq!(err.key(), Some("admin_addr"), "{bad:?}");
    }
    for good in ["127.0.0.1:9090", "[::1]:9090"] {
        let cfg = parse(&with_admin(good)).unwrap();
        assert_eq!(cfg.admin_addr, Some(good.parse().unwrap()), "{good}");
    }
}

#[test]
fn config_allowed_path_prefixes_rules() {
    let with = |list: &str| doc(&format!("allowed_path_prefixes = {list}"), &chat_pool(), "");

    for bad in ["[]", "[\"v1/\"]", "[\"/v1/\", \"x\"]", "[\"\"]"] {
        let err = rejected(&with(bad)).unwrap();
        assert_eq!(err.key(), Some("allowed_path_prefixes"), "{bad}");
    }

    let cfg = parse(&with("[\"/\"]")).unwrap();
    assert_eq!(cfg.allowed_path_prefixes, vec!["/".to_owned()]);

    let cfg = parse(&with("[\"/v1/\", \"/custom\"]")).unwrap();
    assert_eq!(
        cfg.allowed_path_prefixes,
        vec!["/v1/".to_owned(), "/custom".to_owned()]
    );
}

#[test]
fn config_body_limit_not_above_budget() {
    let with = |body: u64, budget: u64| {
        with_rest(&format!(
            "[limits]\nmax_body_bytes = {body}\nglobal_body_budget_bytes = {budget}"
        ))
    };

    let cfg = parse(&with(1000, 1000)).unwrap();
    assert_eq!(cfg.limits.max_body_bytes.get(), 1000);
    assert_eq!(cfg.limits.global_body_budget_bytes.get(), 1000);

    let err = rejected(&with(1001, 1000)).unwrap();
    assert_eq!(err.key(), Some("limits.max_body_bytes"));

    // Raising only the per-request limit above the default budget is rejected too.
    let err = rejected(&with_rest("[limits]\nmax_body_bytes = 268_435_457")).unwrap();
    assert_eq!(err.key(), Some("limits.max_body_bytes"));
}

#[test]
fn config_error_names_offending_key() {
    let embed_empty = doc(
        "default_pool = \"chat\"",
        &format!("{}\n{}", chat_pool(), empty_embed_pool()),
        "",
    );
    let upstream_https = upstream_doc("https://127.0.0.1:8001");
    let zero_cap = chat_doc(M1, &local_upstreams(8001), "0");

    let table: Vec<(String, &str)> = vec![
        (
            format!("listen_addr = \"nope\"\n{}\n", chat_pool()),
            "listen_addr",
        ),
        (doc("admin_addr = \"nope\"", &chat_pool(), ""), "admin_addr"),
        (
            doc("default_pool = \"ghost\"", &chat_pool(), ""),
            "default_pool",
        ),
        (zero_cap, "pools.chat.max_in_flight"),
        (upstream_https, "pools.chat.upstreams"),
        (embed_empty, "pools.embed.models"),
        (
            with_rest("[timeouts]\nconnect = \"0s\""),
            "timeouts.connect",
        ),
        (
            with_rest("[limits]\nmax_header_bytes = 100"),
            "limits.max_header_bytes",
        ),
        (
            with_rest("[limits]\nmax_body_bytes = 999999999999"),
            "limits.max_body_bytes",
        ),
        (
            doc("allowed_path_prefixes = []", &chat_pool(), ""),
            "allowed_path_prefixes",
        ),
        (
            with_rest("[health_check]\ntimeout = \"30s\""),
            "health_check.timeout",
        ),
        (
            with_rest("[health_check]\nmode = \"bogus\""),
            "health_check.mode",
        ),
        (
            with_rest("[health_check]\nhttp_path = \"nope\""),
            "health_check.http_path",
        ),
        (
            with_rest("[health_check]\napi_key_env = \"1BAD\""),
            "health_check.api_key_env",
        ),
        (
            with_rest("[health_check]\napi_key_env = \"UNSET_VARIABLE_FOR_TEST\""),
            "health_check.api_key_env",
        ),
        (
            with_rest("[pools.chat.health_check]\ncanary_body = '{}'"),
            "pools.chat.health_check.canary_body",
        ),
        (
            with_rest("[pools.chat.health_check]\ncanary_path = \"nope\""),
            "pools.chat.health_check.canary_path",
        ),
        (
            with_rest("[pools.chat.health_check]\napi_key_env = \"MY-KEY\""),
            "pools.chat.health_check.api_key_env",
        ),
        (
            doc("", &pool("Bad", &pool_body("m1", 8001)), ""),
            "pools.Bad",
        ),
        (doc("", "[pools]", ""), "pools"),
    ];

    for (text, path) in table {
        let err = rejected(&text).unwrap();
        assert_eq!(err.key(), Some(path), "key() for {path}");
        assert!(
            err.to_string().contains(path),
            "`{err}` must contain `{path}`"
        );
    }
}

fn unique_temp(tag: &str) -> PathBuf {
    std::env::temp_dir().join(format!(
        "pinchline-config-test-{}-{tag}.toml",
        std::process::id()
    ))
}

fn no_env(_: &str) -> Option<String> {
    None
}

#[tokio::test]
async fn config_load_reads_and_validates_a_file() {
    // Reads a file.
    let path = unique_temp("load-ok");
    std::fs::write(&path, minimal()).unwrap();
    let loaded = Config::load(&path, &no_env).await;
    std::fs::remove_file(&path).unwrap();
    let cfg = loaded.unwrap();
    assert_eq!(cfg.listen_addr, "127.0.0.1:8000".parse().unwrap());
    assert!(cfg.pools.contains_key("chat"));

    // The shipped example loads.
    let example = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("config.example.toml");
    Config::load(&example, &no_env).await.unwrap();

    // A file with an invalid config is rejected through the same path.
    let bad = unique_temp("load-bad");
    std::fs::write(&bad, doc("bogus = 1", &chat_pool(), "")).unwrap();
    let loaded = Config::load(&bad, &no_env).await;
    std::fs::remove_file(&bad).unwrap();
    assert!(loaded.unwrap_err().to_string().contains("bogus"));
}

/// 1-based line of the first line of `text` containing `needle`.
fn line_of(text: &str, needle: &str) -> Option<usize> {
    text.lines().position(|l| l.contains(needle)).map(|i| i + 1)
}

/// 1-based column, in chars, of the first occurrence of `needle` in `text`.
fn column_of(text: &str, needle: &str) -> Option<usize> {
    let line = text.lines().find(|l| l.contains(needle))?;
    let byte = line.find(needle)?;
    Some(line[..byte].chars().count() + 1)
}

#[test]
fn config_toml_errors_never_echo_values() {
    let pool_with = |body: &str| doc("", &pool("chat", body), "");
    // (label, text, whether the error must name the 1-based line of the offence)
    let cases: Vec<(&str, String, bool)> = vec![
        (
            "wrong type string for list",
            pool_with(
                "models = [\"m1\"]\nupstreams = \"http://user:SECRETPW@h:80\"\nmax_in_flight = 4\n",
            ),
            true,
        ),
        (
            "wrong element type in list",
            pool_with(
                "models = [\"m1\"]\nupstreams = [1, \"http://u:SECRETPW@h\"]\nmax_in_flight = 4\n",
            ),
            false,
        ),
        (
            "wrong type api_key_env",
            with_rest("[health_check]\napi_key_env = [\"SECRETKEYVAL\"]"),
            false,
        ),
        (
            "syntax error on a line with the secret",
            pool_with(
                "models = [\"m1\"]\nupstreams = [\"http://u:SECRETPW@h:80\" \"x\"]\nmax_in_flight = 4\n",
            ),
            true,
        ),
        (
            "wrong type for numeric field",
            pool_with(
                "models = [\"m1\"]\nupstreams = [\"http://127.0.0.1:8001\"]\nmax_in_flight = \"SECRETPW\"\n",
            ),
            true,
        ),
    ];
    for (label, text, want_line) in cases {
        let err = rejected(&text).unwrap();
        assert_no_echo(&err, &["SECRETPW", "SECRETKEYVAL"]);
        if want_line {
            let secret_line = line_of(&text, "SECRETPW").unwrap();
            let shown = err.to_string();
            assert!(
                shown.contains(&format!("line {secret_line}")),
                "{label}: `{shown}` must name line {secret_line}"
            );
        }
    }
}

#[test]
fn config_max_connections_must_be_at_least_one() {
    let err = rejected(&with_rest("[limits]\nmax_connections = 0")).unwrap();
    assert_eq!(err.key(), Some("limits.max_connections"));
    assert!(
        err.to_string().contains("limits.max_connections"),
        "got `{err}`"
    );

    let cfg = parse(&with_rest("[limits]\nmax_connections = 1")).unwrap();
    assert_eq!(cfg.limits.max_connections, 1);
}

#[test]
fn config_max_body_bytes_must_be_at_least_one() {
    let err = rejected(&with_rest("[limits]\nmax_body_bytes = 0")).unwrap();
    assert_eq!(err.key(), Some("limits.max_body_bytes"));
    assert!(
        err.to_string().contains("limits.max_body_bytes"),
        "got `{err}`"
    );

    // Both zero: whichever rule fires first decides, but a limits key is named.
    let err = rejected(&with_rest(
        "[limits]\nmax_body_bytes = 0\nglobal_body_budget_bytes = 0",
    ))
    .unwrap();
    assert!(
        err.key().is_some_and(|k| k.starts_with("limits.")),
        "got {:?}",
        err.key()
    );
    assert!(err.to_string().contains("limits."), "got `{err}`");

    let cfg = parse(&with_rest("[limits]\nmax_body_bytes = 1")).unwrap();
    assert_eq!(cfg.limits.max_body_bytes.get(), 1);
}

#[test]
fn config_durations_capped_at_24_hours() {
    let day = secs(86_400);
    for text in ["1440m", "86400s"] {
        let cfg = parse(&connect_doc(text)).unwrap();
        assert_eq!(cfg.timeouts.connect, day, "connect = {text}");
        let cfg = parse(&drain_doc(text)).unwrap();
        assert_eq!(cfg.timeouts.drain, day, "drain = {text}");
        let cfg = parse(&queue_doc(text)).unwrap();
        assert_eq!(chat(&cfg).unwrap().queue_timeout, day, "queue = {text}");
        let cfg = parse(&interval_doc(text)).unwrap();
        assert_eq!(cfg.health_interval, day, "interval = {text}");
    }

    let bad = [
        "1441m",
        "86401s",
        "86400001ms",
        "99999999999999999999999s",
        "18446744073709551615m",
        "24h",
        "1d",
    ];
    for text in bad {
        let err = rejected(&connect_doc(text)).unwrap();
        assert_eq!(err.key(), Some("timeouts.connect"), "connect = {text}");
        let err = rejected(&drain_doc(text)).unwrap();
        assert_eq!(err.key(), Some("timeouts.drain"), "drain = {text}");
        let err = rejected(&queue_doc(text)).unwrap();
        assert_eq!(
            err.key(),
            Some("pools.chat.queue_timeout"),
            "queue_timeout = {text}"
        );
        let err = rejected(&interval_doc(text)).unwrap();
        assert_eq!(
            err.key(),
            Some("health_check.interval"),
            "interval = {text}"
        );
    }

    for overflow in ["99999999999999999999999s", "18446744073709551615m"] {
        let err = rejected(&connect_doc(overflow)).unwrap();
        assert!(
            err.to_string().contains("24 hours"),
            "{overflow}: expected 24-hour cap error, got `{err}`"
        );
    }
}

#[test]
fn config_empty_model_name_rejected() {
    let one = |models: &str, default: &str| {
        doc(
            default,
            &chat_pool_of(models, &local_upstreams(8001), "2"),
            "",
        )
    };
    for models in ["[\"\"]", "[\"a\", \"\"]", "[\"\", \"a\"]"] {
        // Normal pool.
        let err = rejected(&one(models, "")).unwrap();
        assert_eq!(err.key(), Some("pools.chat.models"), "{models}");
        // Default pool.
        let err = rejected(&one(models, "default_pool = \"chat\"")).unwrap();
        assert_eq!(err.key(), Some("pools.chat.models"), "default {models}");
    }
    let cfg = parse(&one("[\"a\"]", "")).unwrap();
    assert_eq!(chat(&cfg).unwrap().models.len(), 1);
}

#[test]
fn config_toml_type_errors_say_line_column_and_expected_type() {
    // Integer where a string is expected: line, column and type, never the value.
    let text = with_rest("[timeouts]\nconnect = 7777");
    let line = line_of(&text, "7777").unwrap();
    let column = column_of(&text, "7777").unwrap();
    assert_eq!(column, 11);
    let err = rejected(&text).unwrap();
    let shown = err.to_string();
    assert!(shown.contains(&format!("line {line}")), "`{shown}`");
    assert!(shown.contains(&format!("column {column}")), "`{shown}`");
    assert!(shown.contains("expected a string"), "`{shown}`");
    assert_no_echo(&err, &["7777"]);

    // A secret-like string where a list is expected.
    let text = doc(
        "",
        &pool(
            "chat",
            "models = [\"m1\"]\nupstreams = \"SECRETPW\"\nmax_in_flight = 4\n",
        ),
        "",
    );
    let line = line_of(&text, "SECRETPW").unwrap();
    let err = rejected(&text).unwrap();
    let shown = err.to_string();
    assert!(shown.contains(&format!("line {line}")), "`{shown}`");
    assert!(shown.contains("expected a sequence"), "`{shown}`");
    assert_no_echo(&err, &["SECRETPW"]);
}

#[test]
fn config_allowed_path_prefixes_must_be_visible_ascii_without_hash_or_query() {
    let with = |entry: &str| {
        doc(
            &format!("allowed_path_prefixes = [\"{entry}\"]"),
            &chat_pool(),
            "",
        )
    };

    for bad in ["/v1/ ", "/v1/#x", "/v1/?x", "/\\u00e9", "/a\\tb"] {
        let err = rejected(&with(bad)).unwrap();
        assert_eq!(err.key(), Some("allowed_path_prefixes"), "{bad:?}");
    }
    for good in ["/", "/v1/", "/a-b_c.d/"] {
        let cfg = parse(&with(good)).unwrap();
        assert_eq!(cfg.allowed_path_prefixes, vec![good.to_owned()], "{good}");
    }
}

#[test]
fn config_admin_addr_collision() {
    let with = |listen: &str, admin: Option<&str>| {
        let top = match admin {
            Some(a) => format!("admin_addr = \"{a}\""),
            None => String::new(),
        };
        format!("listen_addr = \"{listen}\"\n{top}\n{}\n", chat_pool())
    };

    let collide = [
        ("127.0.0.1:8000", "127.0.0.1:8000"),
        ("0.0.0.0:8000", "127.0.0.1:8000"),
        ("127.0.0.1:8000", "0.0.0.0:8000"),
        ("[::]:8000", "127.0.0.1:8000"),
        ("127.0.0.1:8000", "[::]:8000"),
        ("0.0.0.0:8000", "[::1]:8000"),
    ];
    for (listen, admin) in collide {
        let err = rejected(&with(listen, Some(admin))).unwrap();
        assert_eq!(err.key(), Some("admin_addr"), "{listen} {admin}");
    }

    let fine = [
        ("127.0.0.1:8000", Some("127.0.0.2:8000")),
        ("0.0.0.0:8000", Some("127.0.0.1:9090")),
        ("127.0.0.1:0", Some("127.0.0.1:0")),
        ("0.0.0.0:0", Some("0.0.0.0:0")),
        ("127.0.0.1:8000", None),
    ];
    for (listen, admin) in fine {
        let res = parse(&with(listen, admin));
        assert!(res.is_ok(), "{listen} {admin:?}: {:?}", res.err());
    }
}

#[test]
fn config_max_header_bytes_bounds() {
    let with = |n: u64| with_rest(&format!("[limits]\nmax_header_bytes = {n}"));

    for n in [8192, 1_048_576] {
        let cfg = parse(&with(n)).unwrap();
        assert_eq!(cfg.limits.max_header_bytes.get(), n);
    }
    for n in [0, 1, 8191, 1_048_577, u64::from(u32::MAX)] {
        let err = rejected(&with(n)).unwrap();
        assert_eq!(err.key(), Some("limits.max_header_bytes"), "{n}");
    }
}

#[test]
fn config_toml_type_errors_never_name_internal_types() {
    // A scalar where a table belongs: the operator is told "a table", not the
    // name of the private struct serde was filling.
    let text = doc("timeouts = 5", &chat_pool(), "");
    let err = rejected(&text).unwrap();
    let shown = err.to_string();
    assert!(shown.contains("expected a table"), "`{shown}`");
    assert_no_echo(&err, &["Raw"]);
}

// -------------------------------------------------- strongly typed names

fn assert_plain_error<E: std::error::Error + Clone + PartialEq + Eq + Send + Sync + 'static>() {}

#[test]
fn parse_error_is_a_plain_error_value() {
    assert_plain_error::<ParseError>();
}

#[test]
fn pool_name_parses_only_lowercase_alphanumerics_dash_and_underscore_up_to_32() {
    let long32 = "a".repeat(32);
    let long33 = "a".repeat(33);
    for name in [
        "a",
        "chat",
        "a-b_c",
        "0",
        "9-lives",
        "--",
        "-a",
        "a-",
        long32.as_str(),
    ] {
        let parsed = name.parse::<PoolName>();
        assert!(parsed.is_ok(), "{name:?} must be accepted");
        let Ok(parsed) = parsed else { continue };
        assert_eq!(parsed.as_str(), name);
    }

    for name in [
        "",
        "-",
        long33.as_str(),
        "Chat",
        "a.b",
        "a b",
        "a/b",
        "\u{e9}",
        "a\n",
    ] {
        assert!(
            name.parse::<PoolName>().is_err(),
            "{name:?} must be rejected"
        );
    }

    let shown = "-".parse::<PoolName>().unwrap_err().to_string();
    assert!(
        shown.contains("\"-\"") || shown.contains("`-`"),
        "the message must say that `-` alone is refused: `{shown}`"
    );

    let err = "Leak-TOKEN".parse::<PoolName>().unwrap_err();
    assert_no_echo(&err, &["Leak-TOKEN"]);
}

#[test]
fn model_name_parses_any_non_empty_string_and_keeps_it_verbatim() {
    for name in ["m", "meta-llama/Llama-3.3-70B-Instruct", "Mixed/Case_1"] {
        let parsed = name.parse::<ModelName>();
        assert!(parsed.is_ok(), "{name:?} must be accepted");
        let Ok(parsed) = parsed else { continue };
        assert_eq!(parsed.as_str(), name);
    }

    "".parse::<ModelName>().unwrap_err();
}

#[test]
fn model_name_and_upstream_id_support_borrowed_str_lookup() {
    let model: ModelName = "meta-llama/Llama-3.3-70B-Instruct".parse().unwrap();
    let mut models = std::collections::BTreeMap::new();
    models.insert(model, "chat");
    assert_eq!(
        models.get("meta-llama/Llama-3.3-70B-Instruct"),
        Some(&"chat")
    );

    let upstream: pinchline::config::Upstream = "http://127.0.0.1:8001".parse().unwrap();
    let mut upstreams = std::collections::BTreeMap::new();
    upstreams.insert(upstream.identity().clone(), 1_u32);
    assert_eq!(upstreams.get("127.0.0.1:8001"), Some(&1));
}

#[test]
fn config_process_env_reads_process_environment() {
    let path = pinchline::config::process_env("PATH");
    assert!(path.is_some_and(|p| !p.is_empty()), "PATH is always set");
    assert_eq!(
        pinchline::config::process_env("PINCHLINE_SURELY_UNSET_VARIABLE_8f3a"),
        None
    );
}
