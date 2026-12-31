//! Extraction of `model` and `stream` from a request body.

use std::borrow::Cow;

use serde::Deserialize;

/// What the proxy reads from a request body; every other field is skipped.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Probe<'a> {
    /// The `model` string; borrowed from the body when it has no escapes. `null` is `None`.
    pub model: Option<Cow<'a, str>>,
    /// The `stream` flag. `null` is `None`.
    pub stream: Option<bool>,
}

/// The body is not a JSON object the probe accepts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("request body is not acceptable JSON")]
pub struct Error;

/// Extracts `model` and `stream` from `body`.
///
/// # Errors
///
/// Returns [`Error`] for invalid UTF-8 or JSON, a top level that is not an object, an empty
/// body, a duplicate `model` or `stream`, or a value of the wrong type (`null` is not one).
pub fn probe(body: &[u8]) -> Result<Probe<'_>, Error> {
    let text = std::str::from_utf8(body).map_err(|_invalid| Error)?;
    // The derived `Deserialize` also accepts a positional array such as `["m", true]`, which no
    // engine reads as a request, so the top level is pinned to an object here.
    let first = text
        .trim_start_matches([' ', '\t', '\n', '\r'])
        .as_bytes()
        .first();
    if first != Some(&b'{') {
        return Err(Error);
    }
    // Keep `from_utf8` + `from_str` rather than `from_slice`: `serde_json`'s iterative skipper
    // avoids stack recursion on deep unknown fields, but skips UTF-8 validation on raw bytes.
    let fields: Fields<'_> = serde_json::from_str(text).map_err(|_invalid| Error)?;
    Ok(Probe {
        model: fields.model.map(|name| name.0),
        stream: fields.stream,
    })
}

/// A wrapper because `#[serde(borrow)]` only borrows a field typed exactly `Cow<str>`; on
/// `Option<Cow<str>>` it would silently copy.
#[derive(Deserialize)]
struct ModelName<'a>(#[serde(borrow)] Cow<'a, str>);

/// The two fields read; the derive rejects a duplicate of either and skips the rest.
#[derive(Deserialize)]
struct Fields<'a> {
    #[serde(borrow)]
    model: Option<ModelName<'a>>,
    stream: Option<bool>,
}
