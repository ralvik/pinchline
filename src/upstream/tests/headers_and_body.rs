// Pure header and framing rules: transfer codings (RFC 9110 §5.6.1), hop-by-hop stripping,
// and single-chunk request-body framing.

use std::borrow::Cow;
use std::pin::Pin;
use std::task::{Context, Poll};

use bytes::{Buf as _, Bytes};
use http::header::{CONNECTION, CONTENT_LENGTH, HeaderMap, HeaderValue, TRANSFER_ENCODING};
use http::{Method, Request};
use http_body::Body as _;

use crate::test_support::bounded_io;
use crate::upstream::{
    Error, RequestBody, dispatch, is_chunked_alone, normalize_content_length, strip_hop_by_hop,
    to_upstream,
};

/// The field lines as text, for an assertion message.
fn shown<'a>(lines: &[&'a [u8]]) -> Vec<Cow<'a, str>> {
    lines.iter().map(|l| String::from_utf8_lossy(l)).collect()
}

/// Builds a header map with one `Transfer-Encoding` field line per value.
fn headers(lines: &[&[u8]]) -> HeaderMap {
    let mut map = HeaderMap::new();
    for line in lines {
        let value = HeaderValue::from_bytes(line).expect("a valid header value in the table");
        map.append(TRANSFER_ENCODING, value);
    }
    map
}

#[test]
fn only_a_single_chunked_coding_is_relayed() {
    let relayed: &[&[&[u8]]] = &[
        &[b"chunked"],
        &[b"Chunked"],
        &[b"CHUNKED"],
        &[b" chunked "],
        &[b"chunked,"],
        &[b", chunked"],
    ];
    for lines in relayed {
        assert!(
            is_chunked_alone(&headers(lines)),
            "{:?} must be relayed",
            shown(lines)
        );
    }
}

#[test]
fn any_other_transfer_coding_is_refused() {
    let refused: &[&[&[u8]]] = &[
        &[b"gzip"],
        &[b"gzip, chunked"],
        &[b"chunked, gzip"],
        &[b"chunked, chunked"],
        // The first field line is chunked alone; the second adds a coding (a `get` of the
        // first line only would relay this).
        &[b"chunked", b"gzip"],
        &[b"gzip", b"chunked"],
        &[b"chunked", b"chunked"],
        &[b""],
        &[b","],
        &[b" , "],
        &[b"\xff"],
        &[b"chunked\xff"],
    ];
    for lines in refused {
        assert!(
            !is_chunked_alone(&headers(lines)),
            "{:?} must be refused",
            shown(lines)
        );
    }
}

#[test]
fn a_missing_header_is_not_a_chunked_message() {
    assert!(!is_chunked_alone(&HeaderMap::new()));
}

#[test]
fn connection_names_next_to_a_malformed_member_are_still_removed() {
    let mut map = HeaderMap::new();
    map.insert(
        CONNECTION,
        HeaderValue::from_bytes(b"x-custom, \xff").expect("a valid header value"),
    );
    map.insert("x-custom", HeaderValue::from_static("1"));
    map.insert("x-kept", HeaderValue::from_static("2"));
    strip_hop_by_hop(&mut map);
    assert!(!map.contains_key("x-custom"));
    assert!(!map.contains_key(CONNECTION));
    assert!(map.contains_key("x-kept"));

    let mut map = HeaderMap::new();
    map.append(CONNECTION, HeaderValue::from_static("close"));
    map.append(
        CONNECTION,
        HeaderValue::from_bytes(b"\xff, x-other").expect("a valid header value"),
    );
    map.insert("x-other", HeaderValue::from_static("1"));
    map.insert("x-kept", HeaderValue::from_static("2"));
    strip_hop_by_hop(&mut map);
    assert!(!map.contains_key("x-other"));
    assert!(!map.contains_key(CONNECTION));
    assert!(map.contains_key("x-kept"));
}

// `Connection` tokens are matched without case, and one that names a header of the fixed list
// changes nothing; `close` and a custom name still remove the header they name.
#[test]
fn connection_tokens_are_matched_without_case() {
    let names = ["close", "keep-alive", "te", "upgrade", "x-custom", "x-kept"];
    let remaining = |connection: &[&'static str]| {
        let mut map = HeaderMap::new();
        for value in connection {
            map.append(CONNECTION, HeaderValue::from_static(value));
        }
        for name in names {
            map.insert(name, HeaderValue::from_static("1"));
        }
        strip_hop_by_hop(&mut map);
        assert!(!map.contains_key(CONNECTION), "{connection:?}");
        names
            .into_iter()
            .filter(|name| map.contains_key(*name))
            .collect::<Vec<_>>()
    };

    // The fixed list goes whatever `Connection` says; `close` only when named.
    assert_eq!(remaining(&[]), ["close", "x-custom", "x-kept"]);
    assert_eq!(
        remaining(&["Keep-Alive, TE", "uPgRaDe"]),
        ["close", "x-custom", "x-kept"]
    );
    assert_eq!(remaining(&["CLOSE"]), ["x-custom", "x-kept"]);
    assert_eq!(remaining(&["Keep-Alive, X-Custom ,Close"]), ["x-kept"]);
    assert_eq!(remaining(&["keep-alive", "X-CUSTOM"]), ["close", "x-kept"]);
}

/// hyper ends the message on the frame after which `is_end_stream` is true, and never
/// polls an empty body: both are what makes the single chunk the whole message.
#[test]
fn the_body_is_one_frame_or_none() {
    let mut cx = Context::from_waker(std::task::Waker::noop());
    let mut body = RequestBody::new(Bytes::from_static(b"abc"), None);
    assert!(!body.is_end_stream());
    assert_eq!(body.size_hint().exact(), Some(3));
    let Poll::Ready(Some(Ok(frame))) = Pin::new(&mut body).poll_frame(&mut cx) else {
        panic!("a non-empty body yields its data at once");
    };
    let chunk = frame.into_data().expect("the frame is data");
    assert_eq!(chunk.chunk(), b"abc");
    assert!(body.is_end_stream(), "the end is known with the last frame");
    assert_eq!(body.size_hint().exact(), Some(0));

    let mut empty = RequestBody::new(Bytes::new(), None);
    assert!(empty.is_end_stream());
    assert_eq!(empty.size_hint().exact(), Some(0));
    assert!(matches!(
        Pin::new(&mut empty).poll_frame(&mut cx),
        Poll::Ready(None)
    ));
}

#[test]
fn content_length_follows_the_body() {
    let length = |method: Method, body: &'static [u8]| {
        let request = Request::builder()
            .method(method)
            .uri("/v1/x")
            .body(RequestBody::new(Bytes::from_static(body), None))
            .expect("a valid request");
        to_upstream(request, &HeaderValue::from_static("up"))
            .headers()
            .get(CONTENT_LENGTH)
            .map(|value| value.as_bytes().to_vec())
    };
    assert_eq!(length(Method::POST, b"abc"), Some(b"3".to_vec()));
    assert_eq!(length(Method::POST, b""), Some(b"0".to_vec()));
    assert_eq!(length(Method::GET, b""), None);
}

// Every repeated `X-Conversation-Id` is removed from forwarded requests while unrelated headers are
// kept. `HeaderName` already folds case on construction; the casing on the wire is covered by
// `tests/proxy/headers.rs`.
#[test]
fn x_conversation_id_is_stripped_across_repeated_headers() {
    let request = Request::builder()
        .method(Method::POST)
        .uri("/v1/chat/completions")
        .header("X-Conversation-Id", "conv-1")
        .header("x-conversation-id", "conv-2")
        .header("X-CONVERSATION-ID", "conv-3")
        .header("x-kept", "ok")
        .body(RequestBody::new(Bytes::from_static(b"{}"), None))
        .expect("a valid request");

    let forwarded = to_upstream(request, &HeaderValue::from_static("up"));
    assert_eq!(
        forwarded
            .headers()
            .get_all("x-conversation-id")
            .iter()
            .count(),
        0
    );
    assert_eq!(
        forwarded.headers().get("x-kept").map(HeaderValue::as_bytes),
        Some(b"ok".as_slice())
    );
}

#[test]
fn content_length_is_normalized_or_rejected() {
    let cl_map = |lines: &[&[u8]]| {
        let mut map = HeaderMap::new();
        for line in lines {
            let value = HeaderValue::from_bytes(line).expect("a valid header value in the table");
            map.append(CONTENT_LENGTH, value);
        }
        map
    };

    let mut absent = HeaderMap::new();
    normalize_content_length(&mut absent).unwrap();
    assert!(absent.get(CONTENT_LENGTH).is_none());

    let accepted: &[(&[&[u8]], &[u8])] = &[
        (&[b"0"], b"0"),
        (&[b"00"], b"0"),
        (&[b"5"], b"5"),
        (&[b"05"], b"5"),
        (&[b"5, 5"], b"5"),
        (&[b" 05 , 5 "], b"5"),
        (&[b"5", b"5"], b"5"),
        (&[b"05", b"5, 5"], b"5"),
    ];
    for &(lines, expected) in accepted {
        let mut map = cl_map(lines);
        normalize_content_length(&mut map).unwrap();
        let values: Vec<&[u8]> = map
            .get_all(CONTENT_LENGTH)
            .iter()
            .map(HeaderValue::as_bytes)
            .collect();
        assert_eq!(values, vec![expected], "{:?}", shown(lines));
    }

    let rejected: &[&[&[u8]]] = &[
        &[b""],
        &[b","],
        &[b"5,"],
        &[b", 5"],
        &[b"5,,5"],
        &[b"5", b""],
        &[b"", b"5"],
        &[b"5, 7"],
        &[b"5", b"7"],
        &[b"+5"],
        &[b"abc"],
        &[b"999999999999999999999999999"],
    ];
    for lines in rejected {
        let mut map = cl_map(lines);
        assert!(
            matches!(normalize_content_length(&mut map), Err(Error::Protocol)),
            "{:?} must be rejected as Protocol",
            shown(lines)
        );
    }
}

// Formatting `RequestBody` or its `Chunk` must never expose prompt bytes.
#[test]
fn request_body_and_chunk_debug_omit_payload_bytes() {
    let secret = b"TOP-SECRET-UPSTREAM-PROMPT";
    let mut body = RequestBody::new(Bytes::from_static(secret), None);

    let body_debug = format!("{body:?}");
    assert!(
        !body_debug.contains("TOP-SECRET-UPSTREAM-PROMPT"),
        "RequestBody Debug leaked payload: {body_debug}"
    );
    assert!(
        body_debug.contains(&format!("len: {}", secret.len())),
        "{body_debug}"
    );

    let mut cx = Context::from_waker(std::task::Waker::noop());
    let Poll::Ready(Some(Ok(frame))) = Pin::new(&mut body).poll_frame(&mut cx) else {
        panic!("non-empty RequestBody yields one data frame");
    };
    let chunk = frame.into_data().expect("yielded frame is data");
    let chunk_debug = format!("{chunk:?}");
    assert!(
        !chunk_debug.contains("TOP-SECRET-UPSTREAM-PROMPT"),
        "Chunk Debug leaked payload: {chunk_debug}"
    );
}

// Formatting `Exchange` must never expose response headers (cookies, tokens).
#[test]
fn exchange_debug_omits_response_headers() -> Result<(), Box<dyn std::error::Error>> {
    bounded_io(|| async {
        use std::net::Ipv4Addr;
        use std::time::Duration;
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
        use tokio::net::{TcpListener, TcpStream};

        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let addr = listener.local_addr()?;
        let server = tokio::spawn(async move {
            let Ok((mut stream, _)) = listener.accept().await else {
                return;
            };
            let mut buf = [0_u8; 1024];
            let _ = stream.read(&mut buf).await;
            let response = b"HTTP/1.1 200 OK\r\nset-cookie: session=TOP-SECRET-COOKIE\r\n\
                             x-upstream-secret: TOP-SECRET-HEADER\r\ncontent-length: 0\r\n\r\n";
            let _ = stream.write_all(response).await;
            let _ = stream.shutdown().await;
        });

        let stream = TcpStream::connect(addr).await?;
        let request = Request::get("/v1/models").body(RequestBody::new(Bytes::new(), None))?;
        let host = HeaderValue::from_static("up");
        let exchange =
            tokio::time::timeout(Duration::from_secs(5), dispatch(stream, request, &host))
                .await
                .map_err(|_elapsed| "dispatch timed out")??;
        let debug = format!("{exchange:?}");
        assert!(
            !debug.contains("TOP-SECRET-COOKIE") && !debug.contains("TOP-SECRET-HEADER"),
            "Exchange Debug leaked response headers: {debug}"
        );
        assert!(debug.contains("200"), "{debug}");
        drop(exchange);
        server.await?;
        Ok(())
    })
}
