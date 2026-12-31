//! The body probe as a client sees it: media types, invalid JSON, empty bodies.

use crate::common::{RawClient, TestResult};
use crate::{BODY_ALPHA, Fleet, json_post, post};
use pinchline::reply;

// A probe failure is `400 invalid_json` when the declared media type is JSON (`application/json`,
// or any subtype ending in `+json`, compared case-insensitively with the parameters ignored), and
// the engine sees nothing.
#[tokio::test]
async fn invalid_json_is_400_for_json_media_types() -> TestResult {
    let fleet = Fleet::start(true).await;
    let invalid = br#"{"model":"alpha""#;

    for content_type in [
        "application/json",
        "Application/JSON; charset=utf-8",
        "APPLICATION/JSON",
        "application/json;charset=utf-8",
        "application/vnd.x+json",
        "application/vnd.api+json; charset=utf-8",
        "application/vnd.x+JSON",
        "text/x+json",
    ] {
        fleet
            .assert_refused(
                &post(&[content_type], invalid),
                reply::Error::InvalidJson,
                content_type,
            )
            .await?;
    }
    Ok(())
}

// The same body with another media type, or none, is not probed and goes to the default pool; the
// same failing media types accept a valid body.
#[tokio::test]
async fn invalid_json_is_not_an_error_for_other_media_types() -> TestResult {
    let fleet = Fleet::start(true).await;
    let invalid = br#"{"model":"alpha""#;

    for content_type in [&["text/plain"][..], &["text/html"], &["image/png"], &[]] {
        fleet
            .assert_routed(content_type, invalid, "rest", &format!("{content_type:?}"))
            .await?;
    }
    for content_type in [
        "Application/JSON; charset=utf-8",
        "application/vnd.x+json",
        "text/x+json",
    ] {
        fleet
            .assert_routed(&[content_type], BODY_ALPHA, "alpha", content_type)
            .await?;
    }
    Ok(())
}

/// A `POST` whose `Content-Type` value is raw bytes, so it may hold what a `&str` cannot.
fn post_with_raw_content_type(content_type: &[u8], body: &[u8]) -> Vec<u8> {
    let mut request = b"POST /v1/chat/completions HTTP/1.1\r\nhost: p\r\ncontent-type: ".to_vec();
    request.extend_from_slice(content_type);
    request.extend_from_slice(format!("\r\ncontent-length: {}\r\n\r\n", body.len()).as_bytes());
    request.extend_from_slice(body);
    request
}

// Parameters are ignored, so a byte outside ASCII in a parameter (legal in a header value,
// obs-text) must not turn a JSON media type into "not JSON": that would let an invalid body past
// the 400 and into the default pool.
#[tokio::test]
async fn a_content_type_parameter_with_non_ascii_bytes_still_counts_as_json() -> TestResult {
    let fleet = Fleet::start(true).await;
    let invalid = br#"{"model":"alpha""#;
    let json = b"application/json; charset=utf-8; x=\xe9";

    // The JSON media type decides: an invalid body is a 400 and no engine sees it.
    fleet
        .assert_refused(
            &post_with_raw_content_type(json, invalid),
            reply::Error::InvalidJson,
            "json with a non-ASCII parameter, invalid body",
        )
        .await?;

    // A valid body is routed by its model.
    fleet
        .assert_request_routed(
            &post_with_raw_content_type(json, BODY_ALPHA),
            BODY_ALPHA,
            "alpha",
            "valid body",
        )
        .await?;

    // The same bytes under a media type that is not JSON are not probed: default pool.
    fleet
        .assert_request_routed(
            &post_with_raw_content_type(b"text/plain; x=\xe9", invalid),
            invalid,
            "rest",
            "text/plain",
        )
        .await
}

// With several `Content-Type` lines the first decides.
#[tokio::test]
async fn the_first_content_type_line_decides_the_media_type() -> TestResult {
    let fleet = Fleet::start(true).await;
    let invalid = br#"{"model":"alpha""#;

    // JSON first: the failure is a 400.
    fleet
        .assert_refused(
            &post(&["application/json", "text/plain"], invalid),
            reply::Error::InvalidJson,
            "json then text",
        )
        .await?;
    // Text first: not probed, whatever follows.
    fleet
        .assert_routed(
            &["text/plain", "application/json"],
            invalid,
            "rest",
            "text then json",
        )
        .await
}

// A body that is not an object the probe accepts is `400 invalid_json` under a JSON media type:
// wrong top level, blank, wrong field type, duplicate key, bad UTF-8.
#[tokio::test]
async fn a_body_the_probe_rejects_is_400_under_a_json_media_type() -> TestResult {
    let fleet = Fleet::start(true).await;
    let cases: [(&str, &[u8]); 24] = [
        ("whitespace only", b"  \n"),
        ("only spaces", b"   "),
        ("top level array", b"[]"),
        ("array that looks like a model", br#"["alpha",true]"#),
        ("top level string", br#""alpha""#),
        ("top level null", b"null"),
        ("top level number", b"5"),
        ("top level boolean", b"true"),
        ("truncated", b"{"),
        ("truncated string", br#"{"model":"alp"#),
        ("trailing garbage", br#"{"model":"alpha"} x"#),
        ("two documents", br#"{"model":"alpha"}{}"#),
        ("trailing comma", br#"{"model":"alpha",}"#),
        ("single quotes", b"{'model':'alpha'}"),
        ("model is a number", br#"{"model":5}"#),
        ("model is an array", br#"{"model":["alpha"]}"#),
        ("model is an object", br#"{"model":{"a":1}}"#),
        ("stream is a number", br#"{"stream":5}"#),
        ("stream is a string", br#"{"stream":"true"}"#),
        ("stream is 1", br#"{"model":"alpha","stream":1}"#),
        ("duplicate model", br#"{"model":"alpha","model":"beta"}"#),
        ("duplicate stream", br#"{"stream":true,"stream":false}"#),
        ("invalid UTF-8 in the model", b"{\"model\":\"\xff\"}"),
        ("invalid UTF-8 in an unknown field", b"{\"x\":\"\xc3\"}"),
    ];

    for (what, body) in cases {
        fleet
            .assert_refused(&json_post(body), reply::Error::InvalidJson, what)
            .await?;
    }
    Ok(())
}

/// A `DELETE` with `Content-Type: application/json`, no `Content-Length` and no body: what the
/// official clients send for `DELETE /v1/models/{model}`.
fn json_delete_without_body() -> Vec<u8> {
    RawClient::request(
        "DELETE",
        "/v1/models/alpha",
        &[("host", "p"), ("content-type", "application/json")],
        None,
    )
}

/// `POST` with `Content-Type: application/json` and `Content-Length: 0`: the shape the Python
/// client sends for `POST /v1/batches/{id}/cancel`.
fn json_post_with_zero_length() -> Vec<u8> {
    RawClient::request(
        "POST",
        "/v1/batches/b1/cancel",
        &[("host", "p"), ("content-type", "application/json")],
        Some(b""),
    )
}

// A body of zero bytes is never probed, whatever its media type; the request goes to the default
// pool with its empty body and the answer is relayed.
#[tokio::test]
async fn an_empty_post_with_a_json_media_type_is_forwarded_to_the_default_pool() -> TestResult {
    let fleet = Fleet::start(true).await;

    fleet
        .assert_routed(&["application/json"], b"", "rest", "content-length: 0")
        .await?;
    fleet
        .assert_request_routed(
            &json_post_with_zero_length(),
            b"",
            "rest",
            "cancel-shaped post",
        )
        .await
}

#[tokio::test]
async fn a_bodyless_delete_with_a_json_media_type_is_forwarded_to_the_default_pool() -> TestResult {
    let fleet = Fleet::start(true).await;

    fleet
        .assert_request_routed(&json_delete_without_body(), b"", "rest", "delete")
        .await
}

#[tokio::test]
async fn an_empty_body_with_a_json_media_type_and_no_default_pool_is_no_route() -> TestResult {
    let fleet = Fleet::start(false).await;

    fleet
        .assert_refused(
            &json_post(b""),
            reply::Error::NoRoute,
            "post, content-length: 0",
        )
        .await?;
    fleet
        .assert_refused(
            &json_post_with_zero_length(),
            reply::Error::NoRoute,
            "post, cancel-shaped",
        )
        .await?;
    fleet
        .assert_refused(
            &json_delete_without_body(),
            reply::Error::NoRoute,
            "delete without body",
        )
        .await
}

// Only a body of zero bytes escapes the probe; spaces are a body, and under a JSON media type they
// are `400 invalid_json`.
#[tokio::test]
async fn a_body_of_only_spaces_with_a_json_media_type_is_still_invalid_json() -> TestResult {
    let fleet = Fleet::start(true).await;

    fleet
        .assert_refused(
            &json_post(b"   "),
            reply::Error::InvalidJson,
            "three spaces",
        )
        .await
}

// `null` is the same as an absent field for `model` and `stream`.
#[tokio::test]
async fn null_model_and_null_stream_are_routed() -> TestResult {
    let fleet = Fleet::start(true).await;
    let json = ["application/json"];

    fleet
        .assert_routed(
            &json,
            br#"{"model":"alpha","stream":null}"#,
            "alpha",
            "stream null",
        )
        .await?;
    fleet
        .assert_routed(
            &json,
            br#"{"model":null,"stream":null}"#,
            "rest",
            "both null",
        )
        .await?;
    fleet
        .assert_routed(&json, br#"{"stream":false}"#, "rest", "stream only")
        .await?;
    fleet
        .assert_routed(
            &json,
            b"{\"model\":\"beta\"}  \r\n\t ",
            "beta",
            "trailing whitespace",
        )
        .await
}
