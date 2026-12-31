//! The proxy's own answers to clients, as opposed to what upstreams say.
//!
//! These are the responses the proxy generates itself when it cannot or will
//! not forward a request, and the error frame it writes into an SSE stream
//! that fails after the response head is already sent. They are grouped here
//! because they share one contract: bodies are fixed, generic OpenAI-format
//! messages that never carry request data, so no prompt, header or key can
//! leak into a response.
//!
//! Process-level failures (configuration, startup) are not request errors and
//! live in [`crate::RunError`]; they never become HTTP responses.
//!
//! # Examples
//!
//! ```
//! use pinchline::reply::{self, RetryAfter};
//!
//! let response = reply::Error::ServerOverloaded.into_response(&RetryAfter::new());
//! assert_eq!(response.status(), http::StatusCode::SERVICE_UNAVAILABLE);
//! assert!(response.headers().contains_key(http::header::RETRY_AFTER));
//! ```

use std::sync::atomic::{AtomicU32, Ordering};

use bytes::Bytes;
use http::{HeaderValue, StatusCode, header};

/// Request-path error rendered as a fixed OpenAI-format JSON response.
///
/// Each variant maps to a fixed HTTP status, `application/json` body, and
/// optional `Retry-After` or `Connection: close` headers. Variants carry no
/// request data, so no prompt or header content can leak into a response.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, thiserror::Error)]
pub enum Error {
    /// The request body is not valid JSON.
    #[error("invalid JSON request body")]
    InvalidJson,
    /// The request uses an unsupported method, target form, or transfer coding.
    ///
    /// Covers `CONNECT`, non-origin-form targets, and any `Transfer-Encoding`
    /// other than `chunked` alone.
    #[error("unsupported request")]
    UnsupportedRequest,
    /// The request path is malformed.
    #[error("invalid request path")]
    InvalidPath,
    /// The request body ended before its declared length or is not valid chunked framing.
    #[error("request body ended early or is malformed")]
    InvalidBody,
    /// The path matches no allowed prefix.
    #[error("path not allowed")]
    PathNotAllowed,
    /// The requested model is not served by any pool.
    #[error("model not found")]
    ModelNotFound,
    /// No pool can take the request.
    #[error("no route for this request")]
    NoRoute,
    /// The client was too slow to send the request body.
    #[error("request body read timed out")]
    RequestTimeout,
    /// The request body exceeds the configured limit.
    #[error("request body too large")]
    RequestTooLarge,
    /// The proxy shed the request due to local capacity limits.
    ///
    /// Covers a full or timed-out pool queue, the light-request cap, and an
    /// expired wait for a DNS lookup permit.
    #[error("server overloaded, retry later")]
    ServerOverloaded,
    /// The global request-body memory budget is used up.
    #[error("server overloaded, retry later")]
    BodyBudgetExhausted,
    /// The upstream was ejected as unhealthy while waiting for its first byte.
    #[error("upstream became unavailable, retry later")]
    UpstreamEjected,
    /// The request was cut by proxy shutdown before any response bytes were sent.
    ///
    /// Occurs when the drain deadline forces a stop or when the runtime stops
    /// while a blocking body probe is running.
    #[error("server is shutting down")]
    ServerShutdown,
    /// The upstream could not be reached.
    #[error("upstream unavailable")]
    UpstreamUnavailable,
    /// The upstream failed before sending a response head.
    #[error("upstream error")]
    UpstreamError,
    /// The upstream missed a deadline before responding.
    #[error("upstream timed out")]
    UpstreamTimeout,
}

/// Maps connect failures to `502`, except lookup shedding which maps to `503`.
///
/// A lookup shed reflects local proxy overload (`server_overloaded`), whereas
/// remote and local connect failures both map to `upstream_unavailable`.
impl From<crate::upstream::ConnectError> for Error {
    fn from(error: crate::upstream::ConnectError) -> Self {
        match error {
            crate::upstream::ConnectError::Connect
            | crate::upstream::ConnectError::ConnectLocal => Self::UpstreamUnavailable,
            crate::upstream::ConnectError::LookupShed => Self::ServerOverloaded,
        }
    }
}

/// Maps a broken upstream exchange before the response head to `502` `upstream_error`.
impl From<crate::upstream::Error> for Error {
    fn from(error: crate::upstream::Error) -> Self {
        match error {
            crate::upstream::Error::Protocol => Self::UpstreamError,
        }
    }
}

impl Error {
    /// HTTP status code of the response for this error.
    #[must_use]
    pub fn status(self) -> StatusCode {
        match self {
            Self::InvalidJson
            | Self::UnsupportedRequest
            | Self::InvalidPath
            | Self::InvalidBody => StatusCode::BAD_REQUEST,
            Self::PathNotAllowed | Self::ModelNotFound | Self::NoRoute => StatusCode::NOT_FOUND,
            Self::RequestTimeout => StatusCode::REQUEST_TIMEOUT,
            Self::RequestTooLarge => StatusCode::PAYLOAD_TOO_LARGE,
            Self::ServerOverloaded
            | Self::BodyBudgetExhausted
            | Self::UpstreamEjected
            | Self::ServerShutdown => StatusCode::SERVICE_UNAVAILABLE,
            Self::UpstreamUnavailable | Self::UpstreamError => StatusCode::BAD_GATEWAY,
            Self::UpstreamTimeout => StatusCode::GATEWAY_TIMEOUT,
        }
    }

    /// `OpenAI` `error.type` value: `invalid_request_error` or `server_error`.
    #[must_use]
    pub fn openai_type(self) -> &'static str {
        match self {
            Self::InvalidJson
            | Self::UnsupportedRequest
            | Self::InvalidPath
            | Self::InvalidBody
            | Self::PathNotAllowed
            | Self::ModelNotFound
            | Self::NoRoute
            | Self::RequestTimeout
            | Self::RequestTooLarge => "invalid_request_error",
            Self::ServerOverloaded
            | Self::BodyBudgetExhausted
            | Self::UpstreamEjected
            | Self::ServerShutdown
            | Self::UpstreamUnavailable
            | Self::UpstreamError
            | Self::UpstreamTimeout => "server_error",
        }
    }

    /// `OpenAI` `error.code` value, stable across releases.
    #[must_use]
    pub fn code(self) -> &'static str {
        match self {
            Self::InvalidJson => "invalid_json",
            Self::UnsupportedRequest => "unsupported_request",
            Self::InvalidPath => "invalid_path",
            Self::InvalidBody => "invalid_body",
            Self::PathNotAllowed => "path_not_allowed",
            Self::ModelNotFound => "model_not_found",
            Self::NoRoute => "no_route",
            Self::RequestTimeout => "request_timeout",
            Self::RequestTooLarge => "request_too_large",
            Self::ServerOverloaded | Self::BodyBudgetExhausted => "server_overloaded",
            Self::UpstreamEjected => "upstream_ejected",
            Self::ServerShutdown => "server_shutdown",
            Self::UpstreamUnavailable => "upstream_unavailable",
            Self::UpstreamError => "upstream_error",
            Self::UpstreamTimeout => "upstream_timeout",
        }
    }

    fn carries_retry_after(self) -> bool {
        match self {
            Self::ServerOverloaded
            | Self::BodyBudgetExhausted
            | Self::UpstreamEjected
            | Self::ServerShutdown => true,
            Self::InvalidJson
            | Self::UnsupportedRequest
            | Self::InvalidPath
            | Self::InvalidBody
            | Self::PathNotAllowed
            | Self::ModelNotFound
            | Self::NoRoute
            | Self::RequestTimeout
            | Self::RequestTooLarge
            | Self::UpstreamUnavailable
            | Self::UpstreamError
            | Self::UpstreamTimeout => false,
        }
    }

    /// Returns `true` when the proxy stopped mid-body or is shutting down.
    ///
    /// The four body-read failures may leave unread request bytes on the wire,
    /// so the connection cannot be reused; `ServerShutdown` tells the peer not
    /// to reuse a draining socket. Pre-body rejections omit `Connection: close`
    /// because hyper either skips an already-buffered body or closes the
    /// connection itself.
    fn closes_connection(self) -> bool {
        match self {
            Self::InvalidBody
            | Self::RequestTimeout
            | Self::RequestTooLarge
            | Self::BodyBudgetExhausted
            | Self::ServerShutdown => true,
            Self::InvalidJson
            | Self::UnsupportedRequest
            | Self::InvalidPath
            | Self::PathNotAllowed
            | Self::ModelNotFound
            | Self::NoRoute
            | Self::ServerOverloaded
            | Self::UpstreamEjected
            | Self::UpstreamUnavailable
            | Self::UpstreamError
            | Self::UpstreamTimeout => false,
        }
    }

    /// Returns the static OpenAI-format JSON body for this variant.
    fn body(self) -> &'static [u8] {
        // One static literal per variant; `body_is_an_openai_error_object` in tests/reply.rs
        // keeps them in sync with `Display`, `code()` and `openai_type()`.
        match self {
            Self::InvalidJson => {
                br#"{"error":{"message":"invalid JSON request body","type":"invalid_request_error","param":null,"code":"invalid_json"}}"#
            }
            Self::UnsupportedRequest => {
                br#"{"error":{"message":"unsupported request","type":"invalid_request_error","param":null,"code":"unsupported_request"}}"#
            }
            Self::InvalidPath => {
                br#"{"error":{"message":"invalid request path","type":"invalid_request_error","param":null,"code":"invalid_path"}}"#
            }
            Self::InvalidBody => {
                br#"{"error":{"message":"request body ended early or is malformed","type":"invalid_request_error","param":null,"code":"invalid_body"}}"#
            }
            Self::PathNotAllowed => {
                br#"{"error":{"message":"path not allowed","type":"invalid_request_error","param":null,"code":"path_not_allowed"}}"#
            }
            Self::ModelNotFound => {
                br#"{"error":{"message":"model not found","type":"invalid_request_error","param":null,"code":"model_not_found"}}"#
            }
            Self::NoRoute => {
                br#"{"error":{"message":"no route for this request","type":"invalid_request_error","param":null,"code":"no_route"}}"#
            }
            Self::RequestTimeout => {
                br#"{"error":{"message":"request body read timed out","type":"invalid_request_error","param":null,"code":"request_timeout"}}"#
            }
            Self::RequestTooLarge => {
                br#"{"error":{"message":"request body too large","type":"invalid_request_error","param":null,"code":"request_too_large"}}"#
            }
            Self::ServerOverloaded | Self::BodyBudgetExhausted => {
                br#"{"error":{"message":"server overloaded, retry later","type":"server_error","param":null,"code":"server_overloaded"}}"#
            }
            Self::UpstreamEjected => {
                br#"{"error":{"message":"upstream became unavailable, retry later","type":"server_error","param":null,"code":"upstream_ejected"}}"#
            }
            Self::ServerShutdown => {
                br#"{"error":{"message":"server is shutting down","type":"server_error","param":null,"code":"server_shutdown"}}"#
            }
            Self::UpstreamUnavailable => {
                br#"{"error":{"message":"upstream unavailable","type":"server_error","param":null,"code":"upstream_unavailable"}}"#
            }
            Self::UpstreamError => {
                br#"{"error":{"message":"upstream error","type":"server_error","param":null,"code":"upstream_error"}}"#
            }
            Self::UpstreamTimeout => {
                br#"{"error":{"message":"upstream timed out","type":"server_error","param":null,"code":"upstream_timeout"}}"#
            }
        }
    }

    /// Builds the HTTP response with status, headers, and static OpenAI-format JSON body.
    ///
    /// Always sets `Content-Type: application/json`, adds `Connection: close`
    /// when the connection cannot be reused, and consumes one `Retry-After`
    /// step from `retry_after` only for the variants that carry the header.
    #[must_use]
    pub fn into_response(self, retry_after: &RetryAfter) -> http::Response<Bytes> {
        let mut resp = http::Response::new(Bytes::from_static(self.body()));
        *resp.status_mut() = self.status();
        let headers = resp.headers_mut();
        headers.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        );
        if self.carries_retry_after() {
            let value = match retry_after.next() {
                1 => HeaderValue::from_static("1"),
                2 => HeaderValue::from_static("2"),
                _ => HeaderValue::from_static("3"),
            };
            headers.insert(header::RETRY_AFTER, value);
        }
        if self.closes_connection() {
            headers.insert(header::CONNECTION, HeaderValue::from_static("close"));
        }
        resp
    }
}

/// Rotating 1, 2, 3 second counter for the `Retry-After` header.
///
/// Rotation spreads shed clients over several seconds instead of sending them
/// all back at once. The state is owned, never global.
#[derive(Debug)]
pub struct RetryAfter {
    counter: AtomicU32,
}

impl RetryAfter {
    /// Creates a counter whose first value is 1.
    #[must_use]
    pub fn new() -> Self {
        Self {
            counter: AtomicU32::new(0),
        }
    }

    /// Returns the next `Retry-After` value in seconds, cycling through 1, 2, 3.
    pub fn next(&self) -> u8 {
        // The u32 counter wraps and 2^32 is not a multiple of 3, so at the
        // wrap one value is repeated once (MAX and the next call both yield
        // 1), which is harmless.
        match self.counter.fetch_add(1, Ordering::Relaxed) % 3 {
            0 => 1,
            1 => 2,
            _ => 3,
        }
    }
}

impl Default for RetryAfter {
    fn default() -> Self {
        Self::new()
    }
}

/// Cause of an error frame written into an SSE stream already under way.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum SseError {
    /// The upstream stalled past a streaming deadline.
    UpstreamTimeout,
    /// The upstream failed or closed the stream abnormally.
    UpstreamError,
    /// The proxy shut down before the stream finished.
    ServerShutdown,
}

impl SseError {
    /// Pre-serialized error frame for this cause.
    ///
    /// It starts with a blank line so it stays a well-formed event even after
    /// a half-written one.
    #[must_use]
    pub fn frame(self) -> &'static [u8] {
        match self {
            Self::UpstreamTimeout => {
                b"\n\ndata: {\"error\":{\"message\":\"upstream timed out\",\"type\":\"server_error\",\"param\":null,\"code\":\"upstream_timeout\"}}\n\n"
            }
            Self::UpstreamError => {
                b"\n\ndata: {\"error\":{\"message\":\"upstream error\",\"type\":\"server_error\",\"param\":null,\"code\":\"upstream_error\"}}\n\n"
            }
            Self::ServerShutdown => {
                b"\n\ndata: {\"error\":{\"message\":\"server is shutting down\",\"type\":\"server_error\",\"param\":null,\"code\":\"server_shutdown\"}}\n\n"
            }
        }
    }
}
