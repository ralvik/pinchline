//! Which responses are SSE and which `Content-Encoding` values count as identity.

use super::*;
use crate::stream::LineTracker;
use crate::stream::sse::classify_prime;

#[test]
fn is_sse_matches_status_200_and_media_type_essence() {
    let matching: &[&[&[u8]]] = &[
        &[b"text/event-stream"],
        &[b"text/event-stream; charset=utf-8"],
        &[b"TEXT/EVENT-STREAM; CHARSET=UTF-8"],
        &[b" \t text/event-stream \t ; charset=utf-8"],
        &[b"text/event-stream; foo=\xff"],
        &[b"text/event-stream", b"application/json"],
    ];
    for headers in matching {
        let parts = parts_with(StatusCode::OK, headers);
        assert!(is_sse(&parts), "expected SSE match for {headers:?}");
    }

    let non_matching_200: &[&[&[u8]]] = &[
        &[],
        &[b"text/event-stream-extra"],
        &[b"text/event-stream\xff"],
        &[b"application/json"],
        &[b"application/json", b"text/event-stream"],
    ];
    for headers in non_matching_200 {
        let parts = parts_with(StatusCode::OK, headers);
        assert!(!is_sse(&parts), "expected non-SSE for {headers:?}");
    }

    for status in [
        StatusCode::CREATED,
        StatusCode::BAD_REQUEST,
        StatusCode::INTERNAL_SERVER_ERROR,
    ] {
        let parts = parts_with(status, &[b"text/event-stream; charset=utf-8"]);
        assert!(!is_sse(&parts), "status {status} must not be SSE");
    }
}

#[test]
fn content_encoding_classifies_identity_and_multi_token_lists() {
    let mut headers = HeaderMap::new();
    assert_eq!(Encoding::of(&headers), Encoding::Plain);

    headers.insert(CONTENT_ENCODING, HeaderValue::from_static("identity"));
    assert_eq!(Encoding::of(&headers), Encoding::Plain);

    headers.append(CONTENT_ENCODING, HeaderValue::from_static("Identity, "));
    assert_eq!(Encoding::of(&headers), Encoding::Plain);

    headers.append(CONTENT_ENCODING, HeaderValue::from_static("identity, gzip"));
    assert_eq!(Encoding::of(&headers), Encoding::Encoded);
}

// An empty chunk is a keep-alive whatever the coding, so it never ends the header hold: not even on
// an encoded body, where any other chunk ends it unread.
#[test]
fn an_empty_chunk_never_ends_the_hold() {
    for encoding in [Encoding::Plain, Encoding::Encoded] {
        let mut tracker = LineTracker::new();
        assert_eq!(
            classify_prime(b"", encoding, &mut tracker),
            None,
            "{encoding:?}"
        );
        assert_eq!(
            classify_prime(b"x", encoding, &mut tracker),
            Some(0),
            "{encoding:?}"
        );
    }
}
