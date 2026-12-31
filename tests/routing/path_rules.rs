//! The path rules, through the network.

use crate::common::{
    ConfigBuilder, Mock, ProxyHandle, RawClient, TestResult, error_body, exchange, start_proxy,
};
use crate::{get, named};
use pinchline::reply;

/// A proxy with one default pool behind `builder`'s allowlist and a mock that answers `200`.
async fn path_proxy(builder: ConfigBuilder) -> (Mock, ProxyHandle) {
    let mock = named("ok");
    let config = builder
        .pool("main", &[], &[mock.addr()])
        .default_pool("main")
        .build();
    (mock, start_proxy(&config).await)
}

/// Sends `GET target` for every case and checks the answer against `expected`.
///
/// `Ok` means the mock answered `200`; `Err(error)` means the proxy refused with `error` and the
/// mock must not have seen the request.
async fn run_table(
    mock: &Mock,
    proxy: &ProxyHandle,
    cases: &[&str],
    expected: Result<(), reply::Error>,
) -> TestResult {
    for target in cases {
        let before = mock.connections().len();
        let (head, body) = exchange(proxy, &get(target)).await?;
        match expected {
            Ok(()) => {
                assert_eq!(head.status, 200, "{target}: must be relayed");
                assert_eq!(body, b"ok", "{target}: answered by the engine");
                assert_eq!(mock.connections().len(), before + 1, "{target}: reached");
            }
            Err(error) => {
                assert_eq!(head.status, error.status().as_u16(), "{target}: status");
                assert_eq!(body, error_body(error), "{target}: body");
                assert_eq!(mock.connections().len(), before, "{target}: not forwarded");
            }
        }
    }
    Ok(())
}

// Dot segments, empty segments, backslashes and the encoded forms of `.` `/` `\` and NUL are `400
// invalid_path`, and the engine never sees the request.
#[tokio::test]
async fn path_rule_table_unclean_paths_are_invalid_path() -> TestResult {
    let (mock, proxy) = path_proxy(ConfigBuilder::new()).await;
    let cases = [
        // Dot segments, whole and as the last segment.
        "/v1/./models",
        "/v1/models/.",
        "/./v1/models",
        "/v1/..",
        "/v1/models/../x",
        "/v1/../v1/models",
        // Empty segments.
        "/v1//models",
        "/v1/models//",
        "//v1/models",
        // Backslash, which `http` accepts in a path.
        "/v1/a\\b",
        "/v1/a\\..\\b",
        // The encoded forms, in both cases of the hex digits, anywhere in a segment.
        "/v1/%2e/models",
        "/v1/%2E/models",
        "/v1/%2e%2e/models",
        "/v1/%2E%2E/models",
        "/v1/mod%2Eels",
        "/v1/a%2fb",
        "/v1/a%2Fb",
        "/v1/a%5cb",
        "/v1/a%5Cb",
        "/v1/a%00b",
    ];

    run_table(&mock, &proxy, &cases, Err(reply::Error::InvalidPath)).await
}

// Only the listed forms are refused; look-alikes and the query string pass.
#[tokio::test]
async fn path_rule_table_clean_paths_and_any_query_are_relayed() -> TestResult {
    let (mock, proxy) = path_proxy(ConfigBuilder::new()).await;
    let cases = [
        "/v1/",
        "/v1/models",
        "/v1/models/",
        "/v1/chat/completions",
        // Not dot segments.
        "/v1/.well-known",
        "/v1/a..b",
        "/v1/...",
        // `%25` is a literal percent sign: one decode gives `%2f` as text, not a slash.
        "/v1/a%252fb",
        // The query is not inspected.
        "/v1/models?x=%2e",
        "/v1/models?next=../x",
        "/v1/models?a=//b%5c%00&c=%2F",
        "/v1/models?",
    ];

    run_table(&mock, &proxy, &cases, Ok(())).await
}

// A path outside `allowed_path_prefixes` is `404 path_not_allowed`. The default allowlist is
// `["/v1/"]`, so the engines' own `/metrics`, `/health` and `/slots` stay private.
#[tokio::test]
async fn path_rule_table_outside_the_default_allowlist_is_path_not_allowed() -> TestResult {
    let (mock, proxy) = path_proxy(ConfigBuilder::new()).await;
    let cases = [
        "/",
        "/metrics",
        "/health",
        "/healthz",
        "/slots",
        "/v1beta",
        "/v1beta/models",
        "/v10/models",
        "/v2/models",
        "/V1/models",
        // The prefix is `/v1/`: the bare `/v1` neither equals it nor continues it.
        "/v1",
        "/v1?x=1",
        // The raw path is matched: an encoded `v1` is another path.
        "/%76%31/models",
        // The query never makes a path allowed.
        "/metrics?x=/v1/",
    ];

    run_table(&mock, &proxy, &cases, Err(reply::Error::PathNotAllowed)).await
}

// A prefix matches at a segment boundary: `/v1` allows `/v1` and `/v1/models`, never `/v1beta`.
#[tokio::test]
async fn path_rule_table_prefix_matches_at_segment_boundaries() -> TestResult {
    let (mock, proxy) = path_proxy(ConfigBuilder::new().prefixes(&["/v1"])).await;
    let allowed = ["/v1", "/v1?x=1", "/v1/", "/v1/models", "/v1/models/x"];
    let refused = [
        "/v1beta",
        "/v10",
        "/v1x/models",
        "/v",
        "/",
        "/v2",
        "/metrics",
    ];

    run_table(&mock, &proxy, &allowed, Ok(())).await?;
    run_table(&mock, &proxy, &refused, Err(reply::Error::PathNotAllowed)).await
}

// Every entry of the allowlist counts, each at a segment boundary.
#[tokio::test]
async fn path_rule_table_every_listed_prefix_is_honoured() -> TestResult {
    let (mock, proxy) = path_proxy(ConfigBuilder::new().prefixes(&["/v1/", "/tokenize"])).await;
    let allowed = ["/v1/models", "/tokenize", "/tokenize/x"];
    let refused = ["/tokenizer", "/tokenize2/x", "/v1", "/detokenize"];

    run_table(&mock, &proxy, &allowed, Ok(())).await?;
    run_table(&mock, &proxy, &refused, Err(reply::Error::PathNotAllowed)).await
}

// `allowed_path_prefixes = ["/"]` admits every clean path; hygiene still applies.
#[tokio::test]
async fn path_rule_table_root_prefix_admits_every_clean_path() -> TestResult {
    let (mock, proxy) = path_proxy(ConfigBuilder::new().prefixes(&["/"])).await;
    let allowed = [
        "/",
        "/metrics",
        "/health",
        "/slots",
        "/v1beta",
        "/a/b/c?x=1",
    ];
    let unclean = ["//x", "/a/../b", "/a/./b", "/a%2fb", "/a\\b"];

    run_table(&mock, &proxy, &allowed, Ok(())).await?;
    run_table(&mock, &proxy, &unclean, Err(reply::Error::InvalidPath)).await
}

// A target that is not origin-form is `400 unsupported_request`, and that check comes before the
// path rules, so neither the dot segments of the first target nor the disallowed path of the second
// change the answer.
#[tokio::test]
async fn non_origin_form_targets_are_unsupported_request_before_any_path_rule() -> TestResult {
    let (mock, proxy) = path_proxy(ConfigBuilder::new()).await;
    let requests: [(&str, &[u8]); 5] = [
        (
            "absolute-form with dot segments",
            b"GET http://x/../v1/models HTTP/1.1\r\nhost: x\r\n\r\n",
        ),
        (
            "absolute-form outside the allowlist",
            b"GET http://x/metrics HTTP/1.1\r\nhost: x\r\n\r\n",
        ),
        (
            "absolute-form, plain",
            b"GET http://x/v1/models HTTP/1.1\r\nhost: x\r\n\r\n",
        ),
        ("asterisk-form", b"OPTIONS * HTTP/1.1\r\nhost: p\r\n\r\n"),
        (
            "authority-form",
            b"CONNECT example.com:80 HTTP/1.1\r\nhost: example.com:80\r\n\r\n",
        ),
    ];

    for (what, request) in requests {
        let (head, body) = exchange(&proxy, request).await?;
        assert_eq!(head.status, 400, "{what}: status");
        assert_eq!(body, error_body(reply::Error::UnsupportedRequest), "{what}");
    }
    assert!(
        mock.connections().is_empty(),
        "no engine may see any of them"
    );
    Ok(())
}

// Path hygiene (400) comes before the allowlist (404).
#[tokio::test]
async fn path_hygiene_is_checked_before_the_allowlist() -> TestResult {
    let (mock, proxy) = path_proxy(ConfigBuilder::new()).await;

    // Not allowed, and unclean: the 400 wins.
    run_table(
        &mock,
        &proxy,
        &[
            "//etc",
            "/metrics/..",
            "/health/./x",
            "/slots%2fx",
            "/%2e%2e/etc",
        ],
        Err(reply::Error::InvalidPath),
    )
    .await?;
    // Not allowed, and clean: the 404.
    run_table(
        &mock,
        &proxy,
        &["/etc", "/metrics", "/health"],
        Err(reply::Error::PathNotAllowed),
    )
    .await
}

// The path rules are applied before a byte of the body is read, and before the declared length is
// compared with `max_body_bytes`. The client announces a body and sends none: an answer at all
// proves the proxy did not wait for it.
#[tokio::test]
async fn path_rules_are_applied_before_the_body_is_read() -> TestResult {
    let (mock, proxy) = path_proxy(ConfigBuilder::new().max_body_bytes(1024)).await;
    let cases = [
        ("/metrics", "100", reply::Error::PathNotAllowed),
        ("/v1/../x", "100", reply::Error::InvalidPath),
        ("//x", "100", reply::Error::InvalidPath),
        // Over `max_body_bytes`: the path decides, not the 413.
        ("/metrics", "5000", reply::Error::PathNotAllowed),
        ("//x", "5000", reply::Error::InvalidPath),
    ];

    for (target, declared, error) in cases {
        let request = RawClient::request(
            "POST",
            target,
            &[("host", "p"), ("content-length", declared)],
            None,
        );
        let (head, body) = exchange(&proxy, &request).await?;
        assert_eq!(head.status, error.status().as_u16(), "{target} {declared}");
        assert_eq!(body, error_body(error), "{target} {declared}");
    }
    assert!(mock.connections().is_empty());
    Ok(())
}
