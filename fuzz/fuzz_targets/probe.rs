//! The body probe against arbitrary bytes.
//!
//! The first input is judged against two readings of the same body that do not use the derive the
//! probe relies on; then edits of an accepted body are checked to change the answer only as they
//! should.

#![no_main]

use std::borrow::Cow;
use std::fmt;

use libfuzzer_sys::fuzz_target;
use pinchline::probe::{Error, probe};
use serde::de::{Deserialize, Deserializer, Error as _, IgnoredAny, MapAccess, Visitor};
use serde_json::Value;

/// `(model, stream)` of an accepted body.
type Fields = (Option<String>, Option<bool>);

/// The longest body of which every prefix is probed; the cost grows with the square.
const EVERY_PREFIX: usize = 256;

fn probed(body: &[u8]) -> Result<Fields, Error> {
    probe(body).map(|p| (p.model.map(Cow::into_owned), p.stream))
}

/// The rules of the probe, written as a walk over the members of the top-level object.
///
/// Members that are not read are skipped without being built, so that deep nesting, numbers no
/// `f64` holds and lone surrogates in them are accepted here as they are by the probe.
struct Walk(Fields);

impl<'de> Deserialize<'de> for Walk {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_map(Members)
    }
}

struct Members;

impl<'de> Visitor<'de> for Members {
    type Value = Walk;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("an object")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Walk, A::Error> {
        let mut model = None;
        let mut stream = None;
        while let Some(key) = map.next_key::<String>()? {
            let read = match key.as_str() {
                "model" => &mut model,
                "stream" => &mut stream,
                _ => {
                    map.next_value::<IgnoredAny>()?;
                    continue;
                }
            };
            // Written twice, even as `null`: the engine and the proxy could pick different values.
            if read.replace(map.next_value::<Value>()?).is_some() {
                return Err(A::Error::custom("duplicate key"));
            }
        }
        let model = match model {
            None | Some(Value::Null) => None,
            Some(Value::String(name)) => Some(name),
            Some(_) => return Err(A::Error::custom("model is not a string")),
        };
        let stream = match stream {
            None | Some(Value::Null) => None,
            Some(Value::Bool(flag)) => Some(flag),
            Some(_) => return Err(A::Error::custom("stream is not a boolean")),
        };
        Ok(Walk((model, stream)))
    }
}

/// An accepted body must also be an object to a parser that builds the whole tree, with the same
/// fields, unless it holds something only such a parser refuses.
fn check_against_tree(text: &str, (model, stream): &Fields) {
    match serde_json::from_str::<Value>(text) {
        Ok(Value::Object(map)) => {
            let null = Value::Null;
            let expected_model = model.clone().map_or(Value::Null, Value::String);
            let expected_stream = stream.map_or(Value::Null, Value::Bool);
            assert_eq!(
                map.get("model").unwrap_or(&null),
                &expected_model,
                "{text:?}"
            );
            assert_eq!(
                map.get("stream").unwrap_or(&null),
                &expected_stream,
                "{text:?}"
            );
        }
        Ok(_) => panic!("accepted a top level that is not an object: {text:?}"),
        Err(error) => {
            let error = error.to_string();
            let only_a_tree_refuses = [
                "number out of range",
                "recursion limit exceeded",
                "lone leading surrogate",
                "unexpected end of hex escape",
            ];
            assert!(
                only_a_tree_refuses
                    .iter()
                    .any(|known| error.starts_with(known)),
                "accepted {text:?}, which is refused with: {error}"
            );
        }
    }
}

/// The model, if it is written without escapes: a `&str` is never a decoded copy.
#[derive(serde::Deserialize)]
struct Unescaped<'a> {
    model: Option<&'a str>,
}

/// A model written without escapes is a slice of the body, so that probing copies nothing.
fn check_borrow(body: &[u8]) {
    let Ok(accepted) = probe(body) else { return };
    match accepted.model {
        Some(Cow::Borrowed(model)) => {
            let start = (model.as_ptr() as usize).wrapping_sub(body.as_ptr() as usize);
            let quoted = start
                .checked_sub(1)
                .and_then(|open| body.get(open..=start + model.len()));
            assert!(
                quoted.is_some_and(|quoted| quoted.starts_with(b"\"") && quoted.ends_with(b"\"")),
                "the model {model:?} is not the text of a string of the body"
            );
        }
        Some(Cow::Owned(_)) => {
            let unescaped = serde_json::from_slice::<Unescaped<'_>>(body)
                .ok()
                .and_then(|fields| fields.model);
            assert_eq!(unescaped, None, "copied without an escape");
        }
        None => {}
    }
}

/// How edits of an accepted body must and must not change the answer.
fn check_edits(body: &[u8], fields: &Fields) {
    // Cut short: the closing brace is the last byte that is not whitespace.
    let end = body
        .iter()
        .rposition(|byte| !b" \t\r\n".contains(byte))
        .map_or(0, |last| last + 1);
    let cuts = if end <= EVERY_PREFIX {
        0..end
    } else {
        end - 1..end
    };
    for cut in cuts {
        assert!(
            probe(&body[..cut]).is_err(),
            "a prefix of {cut} bytes was accepted"
        );
    }

    // The same values by position, which a derived `Deserialize` also reads as the two fields.
    let positional = serde_json::to_vec(fields).expect("strings and booleans always serialise");
    assert!(
        probe(&positional).is_err(),
        "an array was accepted: {positional:?}"
    );

    // Nested: a field below the top level is not a field of the request.
    let nested = [b"{\"x\":", body, b"}"].concat();
    assert_eq!(probed(&nested), Ok((None, None)), "nested: {body:?}");

    // Written a second time.
    let open = body
        .iter()
        .position(|&byte| byte == b'{')
        .expect("an accepted body is an object");
    let members: [(bool, &[u8]); 2] = [
        (fields.0.is_some(), b"\"model\":null,"),
        (fields.1.is_some(), b"\"stream\":null,"),
    ];
    for (present, member) in members {
        if present {
            let twice = [&body[..=open], member, &body[open + 1..]].concat();
            assert!(
                probe(&twice).is_err(),
                "a duplicate was accepted: {twice:?}"
            );
        }
    }
}

fuzz_target!(|body: &[u8]| {
    let fields = probed(body);

    // JSON whitespace around the body never changes the answer.
    let padded = [b" \t\r\n", body, b"\n\r\t "].concat();
    assert_eq!(probed(&padded), fields, "padded: {body:?}");

    let Ok(text) = std::str::from_utf8(body) else {
        assert!(fields.is_err(), "accepted invalid UTF-8: {body:?}");
        return;
    };
    let walked = serde_json::from_str::<Walk>(text);
    assert_eq!(
        fields,
        walked.map(|walk| walk.0).map_err(|_invalid| Error),
        "{text:?}"
    );

    if let Ok(fields) = fields {
        check_against_tree(text, &fields);
        check_borrow(body);
        check_edits(body, &fields);
    }
});
