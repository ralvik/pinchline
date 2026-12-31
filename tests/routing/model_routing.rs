//! Routing by model to a pool, and the default pool.

use crate::common::{ConfigBuilder, TestResult, error_body, exchange, start_proxy};
use crate::{BODY_ALPHA, Fleet, json_post, named, post};
use pinchline::reply;

// A request is routed to the pool of its model, and the body is forwarded intact.
#[tokio::test]
async fn routes_to_the_pool_of_the_model() -> TestResult {
    let fleet = Fleet::start(true).await;
    // Whitespace, key order, escapes, non-ASCII and unknown fields must all survive untouched.
    let beta_body = "{ \"messages\" : [{\"role\":\"user\",\"content\":\"caffè \\\"x\\\" \\n\"}],\n \
                     \"model\"\t:\t\"beta\" , \"stream\":false, \"n\":1 }";
    let cases: [(&[u8], &str); 4] = [
        (BODY_ALPHA, "alpha"),
        (beta_body.as_bytes(), "beta"),
        (br#"{"model":"org/beta:7b"}"#, "beta"),
        (br#"{"model":"alpha","stream":true}"#, "alpha"),
    ];

    for (body, expected) in cases {
        fleet
            .assert_routed(&["application/json"], body, expected, expected)
            .await?;
    }
    Ok(())
}

// The model is the unescaped JSON string, so an escaped spelling routes like the plain one (the
// engine decodes the same value).
#[tokio::test]
async fn an_escaped_model_name_routes_by_its_decoded_value() -> TestResult {
    let fleet = Fleet::start(true).await;

    fleet
        .assert_routed(
            &["application/json"],
            br#"{"model":"\u0062eta"}"#,
            "beta",
            "\\u0062eta",
        )
        .await?;
    fleet
        .assert_routed(
            &["application/json"],
            br#"{"model":"org\/beta:7b"}"#,
            "beta",
            "org\\/beta:7b",
        )
        .await
}

// A model that is missing, unknown or null, and a body that is not probed, go to the default pool,
// byte for byte.
#[tokio::test]
async fn missing_unknown_or_unprobed_model_goes_to_default_pool() -> TestResult {
    let fleet = Fleet::start(true).await;
    let json = ["application/json"];
    // Control: a served model is not sent to the default pool, or the cases below prove nothing.
    fleet
        .assert_routed(&json, BODY_ALPHA, "alpha", "control: a served model")
        .await?;
    let probed: [(&str, &[u8]); 6] = [
        ("model absent", br#"{"messages":[]}"#),
        ("empty object", b"{}"),
        ("model unknown", br#"{"model":"nobody"}"#),
        ("model with another case", br#"{"model":"ALPHA"}"#),
        ("model null", br#"{"model":null,"stream":true}"#),
        ("model empty string", br#"{"model":""}"#),
    ];
    for (what, body) in probed {
        fleet.assert_routed(&json, body, "rest", what).await?;
    }

    // Not probed: `multipart/*` is never read, even when its bytes look like a routable body.
    let multipart_body = b"--x\r\ncontent-disposition: form-data; name=\"model\"\r\n\r\n\
                           alpha\r\n--x\r\n\xff\xfe\x00 binary \x80\r\n--x--\r\n";
    let multipart_json = br#"{"model":"alpha"}"#;
    for content_type in [
        "multipart/form-data; boundary=x",
        "Multipart/Mixed; boundary=x",
    ] {
        fleet
            .assert_routed(&[content_type], multipart_body, "rest", content_type)
            .await?;
        fleet
            .assert_routed(&[content_type], multipart_json, "rest", content_type)
            .await?;
    }

    // Not probed: the probe fails and the media type is not JSON.
    let invalid = br#"{"model":"alpha""#;
    for content_type in [
        &["text/plain"][..],
        &["application/x-www-form-urlencoded"],
        &["application/octet-stream"],
        &["application/jsonl"],
        &[],
    ] {
        fleet
            .assert_routed(content_type, invalid, "rest", &format!("{content_type:?}"))
            .await?;
    }
    fleet
        .assert_routed(
            &["text/plain"],
            b"\xff\xfe not json at all",
            "rest",
            "bytes",
        )
        .await?;
    // A body of zero bytes is never probed, whatever its media type.
    fleet
        .assert_routed(&[], b"", "rest", "empty body, no media type")
        .await
}

// The probe runs on every body but `multipart/*`, so a valid body is routed by its model whatever
// the declared media type; only a probe failure depends on it.
#[tokio::test]
async fn valid_json_is_routed_by_its_model_whatever_the_media_type() -> TestResult {
    let fleet = Fleet::start(true).await;
    let content_types: [&[&str]; 4] = [
        &[],
        &["text/plain"],
        &["application/x-www-form-urlencoded"],
        &["application/jsonl"],
    ];

    for content_type in content_types {
        fleet
            .assert_routed(
                content_type,
                BODY_ALPHA,
                "alpha",
                &format!("{content_type:?}"),
            )
            .await?;
    }
    Ok(())
}

// Without a default pool, an unknown model is `404 model_not_found`.
#[tokio::test]
async fn unknown_model_without_default_pool_is_model_not_found() -> TestResult {
    let fleet = Fleet::start(false).await;

    for (what, body) in [
        ("unknown", &br#"{"model":"nobody"}"#[..]),
        ("another case", br#"{"model":"Alpha"}"#),
        ("empty string", br#"{"model":""}"#),
        ("a prefix of a served model", br#"{"model":"alph"}"#),
    ] {
        fleet
            .assert_refused(&json_post(body), reply::Error::ModelNotFound, what)
            .await?;
    }
    Ok(())
}

// Without a default pool, a request with no model to look up is `404 no_route`: the model is absent
// or null, or the body was not probed.
#[tokio::test]
async fn no_model_without_default_pool_is_no_route() -> TestResult {
    let fleet = Fleet::start(false).await;

    let cases: [(&str, Vec<u8>); 8] = [
        ("absent", json_post(br#"{"messages":[]}"#)),
        ("null", json_post(br#"{"model":null}"#)),
        ("empty object", json_post(b"{}")),
        (
            "multipart",
            post(&["multipart/form-data; boundary=x"], b"--x\r\n\xff--x--"),
        ),
        ("invalid body, text/plain", post(&["text/plain"], b"{")),
        ("invalid body, no media type", post(&[], b"not json")),
        ("empty body, no media type", post(&[], b"")),
        ("empty body, json media type", json_post(b"")),
    ];
    for (what, request) in cases {
        fleet
            .assert_refused(&request, reply::Error::NoRoute, what)
            .await?;
    }
    Ok(())
}

// `default_pool` decides, even when another pool comes first by name.
#[tokio::test]
async fn default_pool_wins_over_the_first_pool_by_name() -> TestResult {
    // Both answer, so a request sent to the wrong pool fails on the body, not on a timeout.
    let alpha = named("alpha");
    let zeta = named("zeta");
    // `zeta` is the default and is last by name, so neither file order (alpha first) nor name
    // order (alpha first) can be what picks it.
    let toml = ConfigBuilder::new()
        .max_in_flight(4)
        .default_pool("zeta")
        .pool("alpha", &["ma"], &[alpha.addr()])
        .pool("zeta", &["mz"], &[zeta.addr()])
        .build();
    let proxy = start_proxy(&toml).await;

    let (head, body) = exchange(&proxy, &json_post(b"{}")).await?;

    assert_eq!(head.status, 200);
    assert_eq!(body, b"zeta");
    assert_eq!(zeta.connections().len(), 1);
    assert!(
        alpha.connections().is_empty(),
        "the first pool by name must see nothing"
    );
    Ok(())
}

// With no `default_pool`, a request without a model gets `404 no_route`: no pool is picked by name
// or by file order, even after a routed request reached one of them.
#[tokio::test]
async fn no_model_without_default_pool_picks_no_pool_by_name_or_file_order() -> TestResult {
    let alpha = named("alpha");
    let beta = named("beta");
    // `beta` is written first and `alpha` comes first by name, so neither order can decide.
    let toml = ConfigBuilder::new()
        .max_in_flight(4)
        .pool("beta", &["mb"], &[beta.addr()])
        .pool("alpha", &["ma"], &[alpha.addr()])
        .build();
    let proxy = start_proxy(&toml).await;

    // Control: a routed request is served, so the refusal below is about routing alone.
    let (head, body) = exchange(&proxy, &json_post(br#"{"model":"ma"}"#)).await?;
    assert_eq!(head.status, 200);
    assert_eq!(body, b"alpha");

    let (head, body) = exchange(&proxy, &json_post(b"{}")).await?;
    assert_eq!(head.status, 404);
    assert_eq!(body, error_body(reply::Error::NoRoute));
    assert_eq!(alpha.connections().len(), 1, "only the routed request");
    assert!(
        beta.connections().is_empty(),
        "the pool first in the file sees nothing"
    );
    Ok(())
}
